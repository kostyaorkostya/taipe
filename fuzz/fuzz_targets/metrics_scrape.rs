#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_metrics::{Asked, Scrape};

/// Checks that `response` is one whole HTTP response that closes the
/// connection, with as many body bytes as it says.
fn check_response(response: &[u8]) {
    let mut headers = [httparse::EMPTY_HEADER; 8];
    let mut parsed = httparse::Response::new(&mut headers);
    let httparse::Status::Complete(head) = parsed.parse(response).expect("a response parses")
    else {
        panic!("a response is whole");
    };
    let header = |name: &str| {
        parsed
            .headers
            .iter()
            .find(|header| header.name == name)
            .map(|header| header.value)
    };
    assert_eq!(header("Connection"), Some(&b"close"[..]));
    let length = header("Content-Length").expect("a response has a length");
    assert_eq!(
        std::str::from_utf8(length)
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        response.len() - head
    );
}

// The first byte gives the size of the pieces the request arrives in; the
// rest is the request, which also serves as the metrics text.
fuzz_target!(|data: &[u8]| {
    let Some((&piece, stream)) = data.split_first() else {
        return;
    };
    let whole = Scrape::default().push(stream);
    let mut scrape = Scrape::default();
    let mut asked = None;
    for chunk in stream.chunks(usize::from(piece) + 1) {
        let now = scrape.push(chunk);
        assert!(asked.is_none() || now == asked, "an answer does not change");
        asked = now;
    }
    assert_eq!(
        asked, whole,
        "how the bytes arrive does not change the answer"
    );
    match asked {
        None => assert!(stream.len() < Scrape::MAX_HEAD),
        Some(asked) => {
            let mut rendered = false;
            check_response(&asked.response(|out| {
                rendered = true;
                out.extend_from_slice(stream);
            }));
            assert_eq!(
                rendered,
                asked == Asked::Metrics,
                "only the metrics are rendered"
            );
        }
    }
});
