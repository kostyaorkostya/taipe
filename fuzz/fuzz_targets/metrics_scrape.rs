#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_metrics::{Asked, Scrape};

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

// The first byte gives the size of the pieces the request arrives in. A
// second byte other than zero leads the request with a request line and a
// field of 20 filler bytes per unit of it, so that heads past the bound are
// reached whatever `-max_len` is. The rest is the request, and the request
// also serves as the metrics text.
fuzz_target!(|data: &[u8]| {
    let [piece, fill, rest @ ..] = data else {
        return;
    };
    let mut stream = Vec::new();
    if *fill != 0 {
        stream.extend_from_slice(b"GET /metrics HTTP/1.1\r\nX: ");
        stream.resize(stream.len() + 20 * usize::from(*fill), b'a');
        stream.extend_from_slice(b"\r\n");
    }
    stream.extend_from_slice(rest);
    let stream = &stream[..];
    let whole = Scrape::default().push(stream);
    let mut scrape = Scrape::default();
    let mut asked = None;
    for chunk in stream.chunks(usize::from(*piece) + 1) {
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
