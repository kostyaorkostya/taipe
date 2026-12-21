#![no_main]

use std::sync::LazyLock;

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::TopicPage;
use taipe_core::search::{Page, Shown};
use taipe_proto::query::v1::{
    QueryClientMessage, QueryServerMessage, query_client_message, query_server_message,
};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Method, Sent, VoucherKey, WorkerKeys,
};
use taipe_wire::message::MessageReader;
use taipe_wire::noise::HASH_LEN;
use taipe_wire::query::{
    Answer, Limits, QueryServer, Reason, Request, Unauthenticated, open_denied, open_list,
    open_search, open_show,
};
use zeroize::Zeroizing;

const LIMITS: Limits = Limits { max_in_flight: 3 };

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([2; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([3; VoucherKey::LEN]))
}

static KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

/// Returns the topic field of the request `sent` holds.
fn topic_field(sent: &Sent) -> Bytes {
    let mut reader = MessageReader::new();
    reader.push(&sent.bytes);
    let Ok(Some(QueryClientMessage {
        body: Some(query_client_message::Body::Request(request)),
    })) = reader.next_message::<QueryClientMessage>()
    else {
        panic!("the server hands out only requests");
    };
    request.topic
}

/// Checks that the worker reads a request the server hands out, once its
/// MAC is genuine and its ACL server answered it, as the request it is,
/// refusing none: a search or a show under a voucher for the topic it names;
/// one naming none, under a denial voucher naming none, as denied if its
/// topic field is empty and as invalid otherwise, and under a voucher
/// saying its front named none, as what it asks if its topic field is empty
/// and as invalid otherwise; and a list as the page of its list voucher.
/// Checks too that the worker accepts a search's time range only if it does
/// not run backwards.
fn check(request: &Request) {
    let sent = request.sent();
    let mac = root()
        .request_key(CONNECTION)
        .mac(sent.method, sent.id, &sent.hash);
    let forwarded = |topic| Forwarded {
        voucher: voucher_key().issue(Authorized {
            connection: CONNECTION,
            identity: IdentityId([4; 16]),
            topic,
            named: true,
            method: sent.method,
            id: sent.id,
            hash: sent.hash,
            expiry: u64::MAX,
        }),
        bytes: sent.bytes.clone(),
        mac,
    };
    let refused = match (request, request.topic()) {
        (Request::Search { .. }, Some(topic)) => match open_search(&KEYS, &forwarded(topic), 0) {
            Ok(Ok(search)) => {
                if let Some(time) = &search.query.filter.time {
                    assert!(time.start <= time.end, "an inverted time range is refused");
                }
                None
            }
            Ok(Err(_)) => None,
            Err(error) => Some(format!("{error:?}")),
        },
        (Request::Show { .. }, Some(topic)) => open_show(&KEYS, &forwarded(topic), 0)
            .err()
            .map(|error| format!("{error:?}")),
        (Request::Search { .. } | Request::Show { .. }, None) => {
            let empty = topic_field(sent).is_empty();
            let denied = Forwarded {
                voucher: voucher_key().deny(CONNECTION, None, sent.method, sent.id, sent.hash),
                bytes: sent.bytes.clone(),
                mac,
            };
            let unnamed = Forwarded {
                voucher: voucher_key().issue(Authorized {
                    named: false,
                    ..forwarded(TopicId([5; 16])).voucher.authorized
                }),
                ..forwarded(TopicId([5; 16]))
            };
            let vouched = match request {
                Request::Search { .. } => {
                    open_search(&KEYS, &unnamed, 0).map(|opened| opened.map(drop))
                }
                _ => open_show(&KEYS, &unnamed, 0).map(|opened| opened.map(drop)),
            };
            match (open_denied(&KEYS, &denied), vouched) {
                (Ok(Answer::Denied), Ok(_)) if empty => None,
                (Ok(Answer::Invalid(_)), Ok(Err(_))) if !empty => None,
                answered => Some(format!("{answered:?}")),
            }
        }
        (Request::List { .. }, _) => {
            let page = TopicPage::default();
            let listed = Forwarded {
                voucher: voucher_key().list(CONNECTION, sent.id, sent.hash, u64::MAX, page.clone()),
                bytes: sent.bytes.clone(),
                mac,
            };
            match open_list(&KEYS, &listed, 0) {
                Ok(read) => {
                    assert_eq!(read, page);
                    None
                }
                Err(error) => Some(format!("{error:?}")),
            }
        }
    };
    assert!(refused.is_none(), "{refused:?}");
}

/// A request read and not yet answered: what answers it, and what its
/// answer's MAC covers.
struct Reply {
    reply: taipe_wire::query::Reply,
    method: Method,
    id: u64,
    hash: [u8; HASH_LEN],
}

impl Reply {
    fn answer(self, server: &mut QueryServer) {
        let answer = match self.method {
            Method::Search => Answer::Search(Page {
                hits: Vec::new(),
                next: None,
            }),
            Method::List => Answer::List(TopicPage::default()),
            _ => Answer::Show(Shown {
                entries: Vec::new(),
                more_before: false,
                more_after: false,
            }),
        };
        self.authenticated(server, answer);
    }

    fn fail(self, server: &mut QueryServer) {
        match self.method {
            Method::Search => server.fail(self.reply, Unauthenticated::Deadline),
            _ => self.authenticated(server, Answer::Stale(None)),
        }
    }

    fn authenticated(self, server: &mut QueryServer, answer: Answer) {
        let key = root().response_key(CONNECTION);
        let answer = answer
            .authenticate(&key, self.id, &self.hash)
            .expect("an empty answer fits a message");
        server.answer(self.reply, answer);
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
                Ok(Some(request)) => {
                    check(&request);
                    let (Request::Search { sent, reply, .. }
                    | Request::Show { sent, reply, .. }
                    | Request::List { sent, reply }) = request;
                    self.pending.push(Reply {
                        reply,
                        method: sent.method,
                        id: sent.id,
                        hash: sent.hash,
                    });
                }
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

/// Checks the server's output: responses with increasing ids, a `Mac` only
/// after a response, and nothing after an `End`.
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
    let mut last_id = None;
    for (i, body) in messages.iter().enumerate() {
        match body {
            query_server_message::Body::Response(response) => {
                assert!(last_id.is_none_or(|last| response.id > last));
                last_id = Some(response.id);
            }
            query_server_message::Body::End(_) => {
                assert_eq!(i, messages.len() - 1, "nothing follows an end");
            }
            query_server_message::Body::Mac(_) => {
                assert!(
                    i > 0 && matches!(messages[i - 1], query_server_message::Body::Response(_)),
                    "a MAC follows a response"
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
    let mut server = QueryServer::new(LIMITS);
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
