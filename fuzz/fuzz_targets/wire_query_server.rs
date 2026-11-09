#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_core::log::{IdentityId, Lsn, StreamId};
use taipe_core::search::{Page, Shown};
use taipe_proto::query::v1::{QueryServerMessage, query_server_message};
use taipe_wire::message::MessageReader;
use taipe_wire::query::{Failure, Hello, QueryServer, Reason, Request, SearchReply, ShowReply};

const HELLO: Hello = Hello { max_in_flight: 3 };

enum Reply {
    Search(SearchReply),
    Show(ShowReply),
}

impl Reply {
    fn answer(self, server: &mut QueryServer) {
        match self {
            Self::Search(reply) => server.answer_search(
                reply,
                Ok(Page {
                    hits: Vec::new(),
                    at: Lsn(1),
                    next: None,
                    ignored: Vec::new(),
                }),
            ),
            Self::Show(reply) => server.answer_show(
                reply,
                Ok(Shown {
                    stream: StreamId::new(IdentityId([1; 16]), "/a"),
                    generation: 0,
                    entries: Vec::new(),
                    more_before: false,
                    more_after: false,
                }),
            ),
        }
    }

    fn fail(self, server: &mut QueryServer) {
        match self {
            Self::Search(reply) => server.answer_search(reply, Err(Failure::Deadline)),
            Self::Show(reply) => server.answer_show(reply, Err(Failure::Stale)),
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
    /// Takes every request the server has read, then answers, fails, holds
    /// or closes as the next choices say, as the front would between reads.
    fn step(&mut self, server: &mut QueryServer) {
        loop {
            match server.next_request() {
                Ok(Some(Request::Search { search, reply })) => {
                    if let Some(time) = &search.query.filter.time {
                        assert!(time.start <= time.end, "an inverted time range is refused");
                    }
                    self.pending.push(Reply::Search(reply));
                }
                Ok(Some(Request::Show { reply, .. })) => self.pending.push(Reply::Show(reply)),
                Ok(None) | Err(_) => break,
            }
            match self.choices.next().map(|choice| choice % 5) {
                Some(0) => {}
                Some(2) if !self.pending.is_empty() => {
                    self.pending.pop().unwrap().answer(server);
                }
                Some(3) if !self.pending.is_empty() => self.pending.remove(0).fail(server),
                Some(4) if !self.closed => {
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
    fn finish(&mut self, server: &mut QueryServer) {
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

/// Checks the server's output: its hello first, responses with increasing
/// ids, and nothing after an `End`.
fn check_output(out: &[u8]) {
    let mut reader = MessageReader::new();
    reader.push(out);
    let mut messages = Vec::new();
    while let Some(message) = reader
        .next_message::<QueryServerMessage>()
        .expect("the server writes what it can read")
    {
        messages.push(message.body.expect("every message has a body"));
    }
    reader.end().expect("the server writes whole messages");
    assert!(matches!(
        messages.first(),
        Some(query_server_message::Body::Hello(_))
    ));
    let mut last_id = None;
    for (i, body) in messages.iter().enumerate().skip(1) {
        match body {
            query_server_message::Body::Hello(_) => panic!("a second hello"),
            query_server_message::Body::Response(response) => {
                assert!(last_id.is_none_or(|last| response.id > last));
                last_id = Some(response.id);
            }
            query_server_message::Body::End(_) => {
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
    let mut server = QueryServer::new(HELLO);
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
