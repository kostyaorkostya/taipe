#![no_main]

use std::rc::Rc;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use taipe_core::clock::Instant;
use taipe_core::log::TopicId;
use taipe_core::search::Query;
use taipe_fuzz::Repeating;
use taipe_wire::auth::{ConnectionId, ConnectionKeyRoot, ResponseKey, Sent};
use taipe_wire::ingest::{self, AppendFailure, IngestClient, IngestServer};
use taipe_wire::query::{self, ListArgs, QueryClient, QueryServer, SearchArgs, Unauthenticated};
use zeroize::Zeroizing;

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
const TOPIC: TopicId = TopicId([3; 16]);
const IN_FLIGHT: u32 = 4;

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([2; ConnectionKeyRoot::LEN]))
}

fn response_key() -> ResponseKey {
    root().response_key(CONNECTION)
}

/// What the server end sends next, as the input picks it: bytes as they
/// are, or an answer its worker or its front would make, with its `Mac`
/// when it needs one.
enum Step<'a> {
    Raw(&'a [u8]),
    /// An answer its worker MACs.
    Answer,
    /// `DENIED`, which its worker MACs.
    Deny,
    /// A failure sent without a `Mac`.
    Plain,
    End,
}

/// Splits `data` into steps: a byte picks one, and a raw step's next byte
/// is how many bytes after it it sends.
fn steps(mut data: &[u8]) -> Vec<Step<'_>> {
    let mut steps = Vec::new();
    while let Some((&op, rest)) = data.split_first() {
        data = rest;
        steps.push(match op % 5 {
            0 => {
                let Some((&len, rest)) = data.split_first() else {
                    break;
                };
                let (raw, rest) = rest.split_at(usize::from(len).min(rest.len()));
                data = rest;
                Step::Raw(raw)
            }
            1 => Step::Answer,
            2 => Step::Deny,
            3 => Step::Plain,
            _ => Step::End,
        });
    }
    steps
}

/// Returns whether the collector takes `event` only from a message whose
/// `Mac` verified.
fn ingest_authenticated(event: &ingest::Event) -> bool {
    let plain = |failure: &ingest::Failure| {
        matches!(
            failure,
            ingest::Failure::Busy { .. }
                | ingest::Failure::Unavailable
                | ingest::Failure::Unsupported
        )
    };
    match event {
        ingest::Event::Head {
            answer: Err(failure),
            ..
        }
        | ingest::Event::Append {
            answer: Err(AppendFailure::Failure(failure)),
            ..
        } => !plain(failure),
        ingest::Event::Head { .. }
        | ingest::Event::Append { .. }
        | ingest::Event::Fenced { .. } => true,
        ingest::Event::End(_) => false,
    }
}

/// Returns whether the CLI takes `event` only from a message whose `Mac`
/// verified.
fn query_authenticated(event: &query::Event) -> bool {
    let plain = |failure: &query::Failure| {
        matches!(
            failure,
            query::Failure::Busy { .. }
                | query::Failure::Unavailable
                | query::Failure::Deadline
                | query::Failure::Unsupported
        )
    };
    match event {
        query::Event::Search {
            answer: Err(failure),
            ..
        }
        | query::Event::Show {
            answer: Err(failure),
            ..
        }
        | query::Event::List {
            answer: Err(failure),
            ..
        } => !plain(failure),
        query::Event::Search { .. } | query::Event::Show { .. } | query::Event::List { .. } => true,
        query::Event::End(_) => false,
    }
}

/// Sends `requests` heads from a collector, then gives it what `steps`
/// say, checking that it never takes an answer after the server's last
/// message, nor more answers needing a `Mac` than its server MAC'd.
fn ingest(requests: u8, steps: &[Step<'_>]) {
    let limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: IN_FLIGHT,
    };
    let mut client = IngestClient::new(limits, root().keys(CONNECTION));
    for _ in 0..requests {
        client.head(b"/a").unwrap();
    }
    let mut sent = Vec::new();
    client.drain_output(&mut sent);
    let mut server = IngestServer::new(
        limits,
        ingest::Budget::new(
            u64::MAX,
            Duration::from_secs(1),
            Rc::new(Repeating::default()),
        ),
    );
    server.push(&sent);
    let mut pending = Vec::new();
    while let Ok(Some(request)) = server.next_request(Instant::from_nanos(0)) {
        let (ingest::Request::Head { sent, reply, .. }
        | ingest::Request::Append { sent, reply, .. }) = request;
        pending.push((sent, reply));
    }
    pending.reverse();
    let mut ended = false;
    let (mut macd, mut taken) = (0, 0);
    for step in steps {
        let mut bytes = Vec::new();
        match step {
            Step::Raw(raw) => bytes.extend_from_slice(raw),
            Step::Answer | Step::Deny | Step::Plain => {
                let Some((sent, reply)) = pending.pop() else {
                    continue;
                };
                let Sent { id, hash, .. } = sent;
                match step {
                    Step::Deny => {
                        macd += 1;
                        let denied =
                            ingest::Answer::Denied.authenticate(&response_key(), id, &hash);
                        server.deny(reply, denied);
                    }
                    Step::Plain => server.unavailable(reply),
                    _ => {
                        macd += 1;
                        let head =
                            ingest::Answer::Head(None).authenticate(&response_key(), id, &hash);
                        server.answer(reply, head);
                    }
                }
            }
            Step::End => {
                macd += 1;
                server.fence();
                server.fenced(Some(ingest::fenced(&response_key(), 1)));
            }
        }
        server.drain_output(&mut bytes);
        client.push(&bytes);
        while let Ok(Some(event)) = client.next_event() {
            assert!(!ended, "nothing is taken after the server's last message");
            ended = matches!(event, ingest::Event::End(_) | ingest::Event::Fenced { .. });
            taken += usize::from(ingest_authenticated(&event));
        }
        assert!(
            taken <= macd,
            "no answer needing a MAC is taken without one"
        );
    }
    let _ = client.eof();
}

/// Sends `requests` requests from a query CLI, each a list if its bit of
/// `lists` is set and a search otherwise, then gives it what `steps` say,
/// as [`ingest`] does.
fn query(requests: u8, lists: u8, steps: &[Step<'_>]) {
    let limits = query::Limits {
        max_in_flight: IN_FLIGHT,
    };
    let mut client = QueryClient::new(limits, root().keys(CONNECTION));
    let search = SearchArgs {
        query: Query {
            terms: vec!["term".to_owned()],
            ..Query::default()
        },
    };
    for request in 0..requests {
        if lists >> request & 1 == 0 {
            client.search(Some(TOPIC), &search).unwrap();
        } else {
            client.list(ListArgs { after: None }).unwrap();
        }
    }
    let mut sent = Vec::new();
    client.drain_output(&mut sent);
    let mut server = QueryServer::new(limits);
    server.push(&sent);
    let mut pending = Vec::new();
    while let Ok(Some(request)) = server.next_request() {
        let (query::Request::Search { sent, reply, .. }
        | query::Request::Show { sent, reply, .. }
        | query::Request::List { sent, reply }) = request;
        pending.push((sent, reply));
    }
    pending.reverse();
    let mut ended = false;
    let (mut macd, mut taken) = (0, 0);
    for step in steps {
        let mut bytes = Vec::new();
        match step {
            Step::Raw(raw) => bytes.extend_from_slice(raw),
            Step::Answer | Step::Deny | Step::Plain => {
                let Some((sent, reply)) = pending.pop() else {
                    continue;
                };
                let Sent { id, hash, .. } = sent;
                let answer = match step {
                    Step::Deny => Some(query::Answer::Denied),
                    Step::Plain => None,
                    _ => Some(query::Answer::Stale(None)),
                };
                match answer {
                    Some(answer) => {
                        macd += 1;
                        let answer = answer.authenticate(&response_key(), id, &hash).unwrap();
                        server.answer(reply, answer);
                    }
                    None => server.fail(reply, Unauthenticated::Deadline),
                }
            }
            Step::End => server.close(query::Reason::Done),
        }
        server.drain_output(&mut bytes);
        client.push(&bytes);
        while let Ok(Some(event)) = client.next_event() {
            assert!(!ended, "nothing is taken after the server's last message");
            ended = matches!(event, query::Event::End(_));
            taken += usize::from(query_authenticated(&event));
        }
        assert!(
            taken <= macd,
            "no answer needing a MAC is taken without one"
        );
    }
    let _ = client.eof();
}

// The first byte picks the protocol in its low bit and how many requests
// are in flight in the next two, and says in a bit for each above them
// whether a query CLI's is a list; the rest are the steps.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let requests = (control >> 1) % 4;
    let steps = steps(rest);
    if control & 1 == 0 {
        ingest(requests, &steps);
    } else {
        query(requests, control >> 3, &steps);
    }
});
