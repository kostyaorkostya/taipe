#![no_main]

use std::os::unix::ffi::OsStrExt;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use taipe_core::log::{Appended, Head, IdentityId, Line, TopicId};
use taipe_proto::ingest::v1::{IngestServerMessage, ingest_server_message};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{
    AppendReply, Budget, HeadReply, IngestServer, Limits, Reason, Request, open_append, open_head,
};
use taipe_wire::message::MessageReader;
use zeroize::Zeroizing;

const LIMITS: Limits = Limits {
    line_ceiling: 4096,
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
                Ok(Some(request)) => {
                    check(&request);
                    self.pending.push(match request {
                        Request::Head { reply, .. } => Reply::Head(reply),
                        Request::Append { reply, .. } => Reply::Append(reply),
                    });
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

/// Checks that the worker reads a request the server hands out as the
/// server read it, once its MAC is genuine and its voucher issued for it.
fn check(request: &Request) {
    let sent = request.sent();
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([4; 16]),
        topic: TopicId([5; 16]),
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
            assert_eq!(read.as_os_str().as_bytes(), path);
        }
        Request::Append { path, .. } => {
            let (read, append) = open_append(&KEYS, &forwarded, 0, LIMITS.line_ceiling)
                .expect("the worker reads an append handed out");
            assert_eq!(read.as_os_str().as_bytes(), path);
            check_lines(&append.lines);
        }
    }
}

/// Checks what the worker reads of an append: stubs shorter than their
/// lines, and the kept bytes within the ceiling.
fn check_lines(lines: &[Line]) {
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
    assert!(kept <= LIMITS.line_ceiling);
}

/// Checks the server's output: responses with increasing ids, and nothing
/// after an `End`.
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
    let mut server = IngestServer::new(LIMITS, Budget::new(1 << 14, Duration::from_secs(1)));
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
