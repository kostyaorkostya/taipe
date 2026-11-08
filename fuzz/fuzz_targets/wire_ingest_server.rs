#![no_main]

use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use taipe_core::log::{Appended, Head, Line};
use taipe_proto::ingest::v1::{IngestServerMessage, ingest_server_message};
use taipe_wire::ingest::{AppendReply, Budget, HeadReply, Hello, IngestServer, Reason, Request};
use taipe_wire::message::MessageReader;

const HELLO: Hello = Hello {
    line_ceiling: 4096,
    max_in_flight: 3,
};

enum Reply {
    Head(HeadReply),
    Append(AppendReply),
}

impl Reply {
    fn answer(self, server: &mut IngestServer) {
        match self {
            Self::Head(reply) => server.answer_head(reply, Ok(None)),
            Self::Append(reply) => {
                server.answer_append(reply, Ok(Appended::Committed(Head::empty(0))));
            }
        }
    }
}

/// The requests read and not yet answered, and the input's choices of when
/// and in what order to answer them.
struct Answering<'a> {
    pending: Vec<Reply>,
    choices: std::slice::Iter<'a, u8>,
    closed: bool,
}

impl Answering<'_> {
    /// Takes every request the server has read, then answers, holds or
    /// closes as the next choices say, as the front would between reads.
    fn step(&mut self, server: &mut IngestServer) {
        loop {
            match server.next_request(Instant::now()) {
                Ok(Some(Request::Head { reply, .. })) => self.pending.push(Reply::Head(reply)),
                Ok(Some(Request::Append { append, reply, .. })) => {
                    check(&append.lines);
                    self.pending.push(Reply::Append(reply));
                }
                Ok(None) | Err(_) => break,
            }
            match self.choices.next().map(|choice| choice % 4) {
                Some(0) => {}
                Some(2) if !self.pending.is_empty() => {
                    self.pending.pop().unwrap().answer(server);
                }
                Some(3) if !self.closed => {
                    self.closed = true;
                    server.close(Reason::Shutdown);
                }
                _ if !self.pending.is_empty() => self.pending.remove(0).answer(server),
                _ => {}
            }
        }
    }

    /// Answers everything still pending, taking what that lets the server
    /// read, until nothing is left.
    fn finish(&mut self, server: &mut IngestServer) {
        loop {
            self.step(server);
            if self.pending.is_empty() {
                return;
            }
            while let Some(reply) = self.pending.pop() {
                reply.answer(server);
            }
        }
    }
}

/// Checks what the server lets through of an append: stubs shorter than their
/// lines, and the kept bytes within the ceiling.
fn check(lines: &[Line]) {
    let kept: u64 = lines
        .iter()
        .map(|line| match line {
            Line::Whole(bytes) => {
                assert!(!bytes.is_empty());
                bytes.len() as u64
            }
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
}

/// Checks the server's output: its hello first, responses with increasing
/// ids, and nothing after an `End`.
fn check_output(out: &[u8]) {
    let mut reader = MessageReader::new();
    reader.push(out);
    let mut messages = Vec::new();
    while let Some(message) = reader
        .next_message::<IngestServerMessage>()
        .expect("the server writes what it can read")
    {
        messages.push(message.body.expect("every message has a body"));
    }
    reader.end().expect("the server writes whole messages");
    assert!(matches!(
        messages.first(),
        Some(ingest_server_message::Body::Hello(_))
    ));
    let mut last_id = None;
    for (i, body) in messages.iter().enumerate().skip(1) {
        match body {
            ingest_server_message::Body::Hello(_) => panic!("a second hello"),
            ingest_server_message::Body::Response(response) => {
                assert!(last_id.is_none_or(|last| response.id > last));
                last_id = Some(response.id);
            }
            ingest_server_message::Body::End(_) => {
                assert_eq!(i, messages.len() - 1, "nothing follows an end");
            }
        }
    }
}

// The first byte gives the size of the pieces the stream arrives in, the
// second how many of the bytes after it are choices of when to answer; the
// rest is the stream.
fuzz_target!(|data: &[u8]| {
    let [piece, choices, rest @ ..] = data else {
        return;
    };
    let (choices, stream) = rest.split_at(usize::from(*choices).min(rest.len()));
    let mut server = IngestServer::new(HELLO, Budget::new(1 << 14, Duration::from_secs(1)));
    let mut answering = Answering {
        pending: Vec::new(),
        choices: choices.iter(),
        closed: false,
    };
    let mut out = Vec::new();
    for chunk in stream.chunks(usize::from(*piece) + 1) {
        server.push(chunk);
        answering.step(&mut server);
        server.drain_output(&mut out);
    }
    answering.finish(&mut server);
    server.drain_output(&mut out);
    check_output(&out);
    if answering.closed {
        assert!(
            server.is_finished(),
            "a closed server ends once all is answered"
        );
    }
    let _ = server.eof();
});
