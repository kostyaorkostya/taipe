#![no_main]

use std::rc::Rc;
use std::sync::LazyLock;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use taipe_core::clock::Instant;
use taipe_core::log::{Appended, Head, IdentityId, Line, TopicId};
use taipe_fuzz::Repeating;
use taipe_proto::ingest::v1::{IngestServerMessage, end, ingest_server_message};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Method, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{
    Answer, Budget, IngestServer, LINE_COST, Limits, MIN_LINE_CEILING, Reason, Request, fenced,
    open_append, open_head,
};
use taipe_wire::message::MessageReader;
use taipe_wire::noise::HASH_LEN;
use zeroize::Zeroizing;

const LIMITS: Limits = Limits {
    line_ceiling: MIN_LINE_CEILING,
    max_in_flight: 3,
};

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([2; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([3; VoucherKey::LEN]))
}

static KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

/// A request read and not yet answered: what answers it, and what its
/// answer's MAC covers.
struct Reply {
    reply: taipe_wire::ingest::Reply,
    method: Method,
    id: u64,
    hash: [u8; HASH_LEN],
}

impl Reply {
    fn answer(self, server: &mut IngestServer) {
        let answer = match self.method {
            Method::Head => Answer::Head(None),
            _ => Answer::Appended(Appended::Committed(Head::empty(0))),
        };
        let key = root().response_key(CONNECTION);
        server.answer(self.reply, answer.authenticate(&key, self.id, &self.hash));
    }

    fn deny(self, server: &mut IngestServer) {
        let key = root().response_key(CONNECTION);
        server.deny(
            self.reply,
            Answer::Denied.authenticate(&key, self.id, &self.hash),
        );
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
            match server.next_request(Instant::from_nanos(0)) {
                Ok(Some(request)) => {
                    check(&request);
                    let (Request::Head { sent, reply, .. } | Request::Append { sent, reply, .. }) =
                        request;
                    self.pending.push(Reply {
                        reply,
                        method: sent.method,
                        id: sent.id,
                        hash: sent.hash,
                    });
                }
                Ok(None) | Err(_) => break,
            }
            match self.choices.next().map(|choice| choice % 7) {
                Some(0) => {}
                Some(2) if !self.pending.is_empty() => {
                    self.pending.pop().unwrap().answer(server);
                }
                Some(3) if !self.closed => {
                    self.closed = true;
                    server.close(Reason::Shutdown);
                }
                Some(4) if !self.pending.is_empty() => {
                    self.closed = true;
                    self.pending.pop().unwrap().deny(server);
                }
                Some(5) if !self.pending.is_empty() => {
                    server.unavailable(self.pending.remove(0).reply);
                }
                Some(6) if !self.closed => {
                    self.closed = true;
                    server.fence();
                    server.fenced(Some(fenced(&root().response_key(CONNECTION), 7)));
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

/// Checks that the worker reads a request the server hands out as the
/// server read it, once its MAC is genuine and its voucher issued for it.
fn check(request: &Request) {
    let sent = request.sent();
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([4; 16]),
        topic: TopicId([5; 16]),
        named: false,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    let forwarded = Forwarded {
        voucher,
        bytes: sent.bytes.clone(),
        mac: root()
            .request_key(CONNECTION)
            .mac(sent.method, sent.id, &sent.hash),
    };
    match request {
        Request::Head { path, .. } => {
            let read = open_head(&KEYS, &forwarded, 0).expect("the worker reads a head handed out");
            assert_eq!(read, *path);
        }
        Request::Append { path, .. } => {
            let (read, append) = open_append(&KEYS, &forwarded, 0, LIMITS.line_ceiling)
                .expect("the worker reads an append handed out");
            assert_eq!(read, *path);
            check_lines(&append.lines);
        }
    }
}

/// Checks what the worker reads of an append: stubs of lines too long to
/// carry whole, cut on chunk boundaries, carrying as many chaining values
/// as their cuts count and less data than their lines, and the data within
/// the ceiling.
fn check_lines(lines: &[Line]) {
    let data: u64 = lines
        .iter()
        .map(|line| match line {
            Line::Whole(bytes) => {
                assert!(!bytes.is_empty());
                bytes.len() as u64
            }
            Line::Stub(stub) => {
                let cuts = stub.cuts();
                let len = cuts.line_len();
                assert!(len + LINE_COST > LIMITS.line_ceiling);
                assert_eq!(stub.prefix().len() as u64, cuts.prefix());
                assert_eq!(stub.suffix().len() as u64, cuts.suffix());
                assert!(cuts.prefix() > 0 && cuts.prefix() % 1024 == 0);
                assert!(cuts.suffix() > 0 && (len - cuts.suffix()) % 1024 == 0);
                assert!(cuts.prefix() < len - cuts.suffix());
                assert_eq!(
                    stub.chaining_values().len(),
                    32 * cuts.chaining_value_count()
                );
                assert!(cuts.data_len() < len);
                cuts.data_len()
            }
        })
        .sum();
    assert!(data <= LIMITS.line_ceiling);
}

/// Checks the server's output: responses with increasing ids, a `Mac` only
/// after another message, and nothing after an `End` but the `Mac` of one
/// with `FENCED`.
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
    let mut last_id = None;
    for (i, body) in messages.iter().enumerate() {
        match body {
            ingest_server_message::Body::Response(response) => {
                assert!(last_id.is_none_or(|last| response.id > last));
                last_id = Some(response.id);
            }
            ingest_server_message::Body::End(ended) => {
                let after = &messages[i + 1..];
                let fenced = ended.reason == end::Reason::Fenced as i32;
                assert!(
                    after.is_empty()
                        || fenced && matches!(after, [ingest_server_message::Body::Mac(_)]),
                    "nothing but its MAC follows an end"
                );
            }
            ingest_server_message::Body::Mac(_) => {
                assert!(
                    i > 0 && !matches!(messages[i - 1], ingest_server_message::Body::Mac(_)),
                    "a MAC follows a message"
                );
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
    let mut server = IngestServer::new(
        LIMITS,
        Budget::new(
            1 << 14,
            Duration::from_secs(1),
            Rc::new(Repeating::default()),
        ),
    );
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
