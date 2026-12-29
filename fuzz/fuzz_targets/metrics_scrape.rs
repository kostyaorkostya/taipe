#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_metrics::table::TABLE;
use taipe_metrics::{
    Asked, BuildInfo, HttpVersion, MemoryMetrics, MetricsPages, MetricsRead, ResponseDecoder,
    ResponseError, Scrape, ScrapeServer,
};

fn check_response(asked: Asked, response: &[u8]) -> u16 {
    let mut headers = [httparse::EMPTY_HEADER; 8];
    let mut parsed = httparse::Response::new(&mut headers);
    let httparse::Status::Complete(head) = parsed.parse(response).expect("a response parses")
    else {
        panic!("a response is whole");
    };
    let status = parsed.code.expect("a response has a status code");
    let header = |name: &str| {
        parsed
            .headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value)
    };
    assert_eq!(header("Connection"), Some(&b"close"[..]));
    match asked {
        Asked::Metrics(HttpVersion::Http11) => {
            assert_eq!(status, 200);
            assert_eq!(header("Transfer-Encoding"), Some(&b"chunked"[..]));
            assert_eq!(header("Content-Length"), None);
            assert!(response.ends_with(b"0\r\n\r\n"));
        }
        Asked::Metrics(HttpVersion::Http10) => {
            assert_eq!(status, 200);
            assert_eq!(header("Transfer-Encoding"), None);
            assert_eq!(header("Content-Length"), None);
        }
        error => {
            assert_eq!(header("Content-Length"), Some(&b"0"[..]));
            assert_eq!(response.len(), head);
            assert_eq!(Some(response), error.fixed_response());
        }
    }
    status
}

fn decode_pieces(
    bytes: &[u8],
    max_bytes: usize,
    piece: usize,
) -> Result<(u16, Vec<u8>), ResponseError> {
    let mut decoder = ResponseDecoder::new(max_bytes);
    let mut seen_status = None;
    for chunk in bytes.chunks(piece) {
        decoder.push(chunk)?;
        if let Some(status) = decoder.status() {
            if let Some(prev) = seen_status {
                assert_eq!(status, prev, "status code must remain monotonic");
            }
            seen_status = Some(status);
        }
    }
    let was_complete = decoder.is_complete();
    let result = decoder.finish();
    if was_complete {
        assert!(result.is_ok(), "complete decoder must finish Ok");
    }
    let decoded = result?;
    if let Some(prev) = seen_status {
        assert_eq!(decoded.status, prev);
    }
    Ok((decoded.status, decoded.body))
}

// The first byte gives the size of the pieces the request and untrusted
// response arrive in. A second byte other than zero leads the request with a
// request line and a field of 20 filler bytes per unit of it, so that heads
// past the bound are reached whatever `-max_len` is. The rest feeds both the
// request stream (and build label) and the untrusted ResponseDecoder.
fuzz_target!(|data: &[u8]| {
    let [piece, fill, rest @ ..] = data else {
        return;
    };
    let step = usize::from(*piece) + 1;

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
    let mut server = ScrapeServer::new();
    let mut asked = None;
    for chunk in stream.chunks(step) {
        let now = scrape.push(chunk);
        assert!(asked.is_none() || now == asked, "an answer does not change");
        asked = now;
        server.push(chunk);
    }
    assert_eq!(
        asked, whole,
        "how the bytes arrive does not change the answer"
    );

    let label = String::from_utf8_lossy(&rest[..rest.len().min(256)]);
    let build = BuildInfo {
        sha256: [0xab; 32],
        version: "v1",
        label: &label,
    };
    let starter = MemoryMetrics::new();
    let page_list: [(&str, &dyn MetricsRead); 1] = [("starter", &starter)];
    let pages = MetricsPages {
        build: &build,
        table: &TABLE,
        pages: &page_list,
        topics: None,
    };

    match asked {
        None => {
            assert!(stream.len() < Scrape::MAX_HEAD);
            assert!(server.wants_input());
            assert!(!server.is_finished());
            assert!(server.poll_output(&pages).is_empty());
        }
        Some(asked) => {
            assert!(!server.wants_input());
            let drain_step = (usize::from(*piece) % 64) + 1;
            let mut wire = Vec::new();
            loop {
                let chunk = server.poll_output(&pages);
                if chunk.is_empty() {
                    break;
                }
                let take = chunk.len().min(drain_step);
                wire.extend_from_slice(&chunk[..take]);
                server.consume_output(take);
            }
            assert!(server.is_finished());
            let status = check_response(asked, &wire);

            let max_wire = 4 << 20;
            let decoded_whole = ResponseDecoder::decode_all(&wire, max_wire).unwrap();
            let decoded_pieces = decode_pieces(&wire, max_wire, step).unwrap();
            assert_eq!(decoded_whole.status, status);
            assert_eq!(
                decoded_pieces,
                (decoded_whole.status, decoded_whole.body.clone())
            );

            if matches!(asked, Asked::Metrics(_)) {
                let mut expected = Vec::new();
                build.render(&mut expected);
                TABLE.render(&page_list, &mut expected);
                assert_eq!(decoded_whole.body, expected);
            } else {
                assert!(decoded_whole.body.is_empty());
            }
        }
    }

    let max_bytes = 64 << 10;
    let whole_result =
        ResponseDecoder::decode_all(rest, max_bytes).map(|decoded| (decoded.status, decoded.body));
    let piece_result = decode_pieces(rest, max_bytes, step);
    if rest.len() <= max_bytes {
        assert_eq!(
            piece_result, whole_result,
            "response decoding must be invariant to read boundaries"
        );
        if let Ok((_, body)) = &whole_result {
            assert!(body.len() <= max_bytes);
        }
    } else {
        assert_eq!(whole_result, Err(ResponseError::TooLarge { max_bytes }));
        assert!(piece_result.is_err());
    }
});
