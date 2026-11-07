#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_core::log::{Appended, Head, Line};
use taipe_wire::ingest::{Hello, IngestServer, Request};

const HELLO: Hello = Hello {
    line_ceiling: 4096,
    max_in_flight: 3,
};

fuzz_target!(|data: &[u8]| {
    let Some((&control, stream)) = data.split_first() else {
        return;
    };
    let piece = usize::from(control) + 1;
    let mut server = IngestServer::new(HELLO);
    let mut out = Vec::new();
    for chunk in stream.chunks(piece) {
        server.push(chunk);
        loop {
            match server.next_request() {
                Ok(Some(Request::Head { reply, .. })) => server.answer_head(reply, Ok(None)),
                Ok(Some(Request::Append { append, reply, .. })) => {
                    let kept: u64 = append
                        .lines
                        .iter()
                        .map(|line| match line {
                            Line::Whole(bytes) => bytes.len() as u64,
                            Line::Stub {
                                prefix,
                                suffix,
                                len,
                                ..
                            } => {
                                let kept = (prefix.len() + suffix.len()) as u64;
                                assert!(kept < *len);
                                kept
                            }
                        })
                        .sum();
                    assert!(kept <= HELLO.line_ceiling);
                    server.answer_append(reply, Ok(Appended::Committed(Head::empty(0))));
                }
                Ok(None) | Err(_) => break,
            }
        }
        server.drain_output(&mut out);
        if server.is_finished() {
            return;
        }
    }
    let _ = server.eof();
});
