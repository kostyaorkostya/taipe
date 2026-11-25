use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use taipe_core::index::{
    Checkpoint, DocId, Kind, MAX_ID_BYTES, SessionId, Timestamp, VariantArray,
};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId, TopicId};
use taipe_core::search::{
    After, Collapse, Cursor, EntryRef, Filter, Hit, MAX_EXCLUDED, MAX_LIMIT, MAX_LISTED,
    MAX_TERM_BYTES, MAX_TERMS, Order, Page, Query, SNIPPET_BYTES, Shown, ShownDoc, ShownEntry,
    Snippet, TextPosition, TimeKey,
};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_wire::auth::{
    Authorized, CheckError, ConnectionId, ConnectionKeyRoot, Forwarded, Method, Rejection,
    RequestKey, Sent, VoucherKey, WorkerKeys,
};
use taipe_wire::message::{MAX_MESSAGE, MessageReader, write_message};
use taipe_wire::query::{
    self as wire, CursorBytes, Error, Event, Failure, Limits, MAX_CURSOR, QueryClient, QueryServer,
    Reason, Request, SearchArgs, SendError, ShowArgs, Violation,
};
use zeroize::Zeroizing;

const LIMITS: Limits = Limits { max_in_flight: 4 };
const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([9; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]))
}

fn request_key() -> RequestKey {
    root().request_key(CONNECTION)
}

fn worker_keys() -> WorkerKeys {
    WorkerKeys::new(voucher_key(), root())
}

/// Returns `sent` as its front forwards it, under a voucher for it as the
/// ACL server issues one.
fn forwarded(sent: &Sent) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TopicId([6; 16]),
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    Forwarded::new(voucher, sent.clone())
}

/// Returns what the search `request` asks, as its worker reads it.
fn search_of(request: &Request) -> SearchArgs {
    wire::open_search(&worker_keys(), &forwarded(request.sent()), 0)
        .unwrap()
        .unwrap()
}

/// Returns what the show `request` asks, as its worker reads it.
fn show_of(request: &Request) -> ShowArgs {
    wire::open_show(&worker_keys(), &forwarded(request.sent()), 0).unwrap()
}

/// Returns the `Mac` a client sends after `request`, framed as `framed`.
fn mac_of(request: &v1::QueryRequest, framed: &[u8]) -> QueryClientMessage {
    let method = match request.body {
        Some(query_request::Body::Show(_)) => Method::Show,
        _ => Method::Search,
    };
    let mac = request_key().mac(method, request.id, blake3::hash(framed).as_bytes());
    QueryClientMessage {
        body: Some(query_client_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(&mac),
        })),
    }
}

/// Writes `messages` as a client does, each request followed by its `Mac`.
fn with_macs(messages: &[QueryClientMessage]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for message in messages {
        let start = bytes.len();
        write_message(&mut bytes, message).unwrap();
        if let Some(query_client_message::Body::Request(request)) = &message.body {
            let mac = mac_of(request, &bytes[start..]);
            write_message(&mut bytes, &mac).unwrap();
        }
    }
    bytes
}

/// Moves every byte either side has to send to the other, until neither has
/// more, and returns what the server read and what the client received.
fn pump(client: &mut QueryClient, server: &mut QueryServer) -> (Vec<Request>, Vec<Event>) {
    let (mut requests, mut events) = (Vec::new(), Vec::new());
    loop {
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        server.push(&bytes);
        while let Some(request) = server.next_request().unwrap() {
            requests.push(request);
        }
        let mut back = Vec::new();
        server.drain_output(&mut back);
        client.push(&back);
        while let Some(event) = client.next_event().unwrap() {
            events.push(event);
        }
        if bytes.is_empty() && back.is_empty() {
            return (requests, events);
        }
    }
}

fn connected() -> (QueryClient, QueryServer) {
    (
        QueryClient::new(LIMITS, request_key()),
        QueryServer::new(LIMITS),
    )
}

fn entry(lsn: u64) -> EntryRef {
    EntryRef {
        lsn: Lsn(lsn),
        topic_chain: Digest::of(&lsn.to_le_bytes()),
    }
}

/// Returns `query` as a client sends it, its cursor as the server made it.
fn as_sent(query: Query) -> Query<CursorBytes> {
    Query {
        terms: query.terms,
        exclude: query.exclude,
        filter: query.filter,
        order: query.order,
        collapse: query.collapse,
        limit: query.limit,
        after: query.after.map(CursorBytes::from),
        exclude_entries: query.exclude_entries,
        exclude_texts: query.exclude_texts,
    }
}

/// Returns `page` as a client receives it, its cursor as the server made it.
fn as_received(page: Page) -> Page<CursorBytes> {
    Page {
        hits: page.hits,
        at: page.at,
        next: page.next.map(CursorBytes::from),
        ignored: page.ignored,
    }
}

fn unbudgeted(query: Query) -> SearchArgs<CursorBytes> {
    SearchArgs {
        query: as_sent(query),
        budget: None,
    }
}

fn full_query() -> Query {
    Query {
        terms: vec!["error: ENOENT".to_owned(), "--no-verify".to_owned()],
        exclude: vec!["panic".to_owned()],
        filter: Filter {
            time: Some(Timestamp(-5)..Timestamp(1_000)),
            sessions: vec![SessionId::from("s-1")],
            exclude_sessions: vec![SessionId::from("s-2")],
            kinds: vec![Kind::ToolOutput, Kind::Prompt],
            tools: vec!["Bash".to_owned()],
        },
        order: Order::Newest,
        collapse: Some(Collapse::Session),
        limit: 7,
        after: Some(Cursor {
            at: Checkpoint {
                lsn: Lsn(12),
                topic_chain: Digest::of(b"twelve"),
            },
            after: After::Newest(TimeKey {
                ts: Timestamp(-1),
                doc: DocId { lsn: Lsn(3), n: 2 },
            }),
        }),
        exclude_entries: vec![entry(3), entry(4)],
        exclude_texts: vec![Digest::of(b"text")],
    }
}

fn hit(lsn: u64, name: &str, snippet: &str, matches: usize) -> Hit {
    Hit {
        doc: DocId {
            lsn: Lsn(lsn),
            n: 1,
        },
        entry: entry(lsn),
        text: Digest::of(snippet.as_bytes()),
        len: 1 << 20,
        truncated: true,
        ts: Some(Timestamp(i64::MIN)),
        session: Some(SessionId(name.to_owned())),
        agent: Some(name.to_owned()),
        kind: Kind::ToolCall,
        tool: Some(name.to_owned()),
        call: Some(name.to_owned()),
        score: Some(0.5),
        snippet: Snippet {
            text: snippet.to_owned(),
            start: usize::MAX >> 1,
            matches: Vec::from_fn(matches, |i| 128 + i..129 + i),
        },
    }
}

fn page(hits: Vec<Hit>, ignored: usize) -> Page {
    Page {
        hits,
        at: Lsn(u64::MAX),
        next: Some(Cursor {
            at: Checkpoint {
                lsn: Lsn(u64::MAX),
                topic_chain: Digest::of(b"at"),
            },
            after: After::Rank(usize::MAX),
        }),
        ignored: (0..ignored).collect(),
    }
}

fn shown(docs: Vec<ShownDoc>) -> Shown {
    Shown {
        stream: StreamId::new(IdentityId([5; 16]), PathBuf::from("/logs/a.jsonl")),
        generation: 2,
        entries: vec![ShownEntry {
            entry: entry(9),
            seq: 4,
            harness: Harness::from("claude-code"),
            stub: true,
            redacted: true,
            doc_count: 3,
            docs,
            more: Some(TextPosition { doc: 1, offset: 6 }),
        }],
        more_before: true,
        more_after: false,
    }
}

fn shown_doc(n: u32, text: &str) -> ShownDoc {
    ShownDoc {
        n,
        kind: Kind::ToolOutput,
        digest: Digest::of(text.as_bytes()),
        ts: Some(Timestamp(7)),
        session: Some(SessionId::from("s-1")),
        agent: None,
        tool: Some("Bash".to_owned()),
        call: Some("toolu_01".to_owned()),
        text: text.to_owned(),
        start: 3,
        len: 99,
    }
}

#[test]
fn a_search_arrives_as_sent_and_its_page_comes_back() {
    let (mut client, mut server) = connected();
    let budget = Some(Duration::from_millis(1500));
    let id = client
        .search(&SearchArgs {
            query: as_sent(full_query()),
            budget,
        })
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(
        search_of(&request),
        SearchArgs {
            query: full_query(),
            budget
        }
    );
    let Request::Search {
        budget: read,
        reply,
        ..
    } = request
    else {
        panic!("no search");
    };
    assert_eq!(read, budget);

    let answered = page(vec![hit(3, "s-1", "a connection refused", 2)], 1);
    server.answer_search(reply, Ok(answered.clone()));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::Search {
            id,
            answer: Ok(as_received(answered))
        }]
    );
}

#[test]
fn a_cursor_passes_back_as_the_server_made_it() {
    let (mut client, mut server) = connected();
    client.search(&unbudgeted(Query::default())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Search { reply, .. }) = requests.pop() else {
        panic!("no search");
    };
    let answered = page(Vec::new(), 0);
    server.answer_search(reply, Ok(answered.clone()));
    let Some(Event::Search {
        answer: Ok(Page { next, .. }),
        ..
    }) = pump(&mut client, &mut server).1.pop()
    else {
        panic!("no page");
    };

    client
        .search(&SearchArgs {
            query: Query {
                after: next,
                ..Query::default()
            },
            budget: None,
        })
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    assert_eq!(
        search_of(&requests.pop().unwrap()).query.after,
        answered.next
    );
}

#[test]
fn an_unset_budget_and_time_ends_read_as_unset() {
    let (mut client, mut server) = connected();
    let query = Query {
        terms: vec!["abc".to_owned()],
        filter: Filter {
            time: Some(Timestamp(i64::MIN)..Timestamp(i64::MAX)),
            ..Filter::default()
        },
        ..Query::default()
    };
    client.search(&unbudgeted(query.clone())).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [request @ Request::Search { budget: None, .. }] = &requests[..] else {
        panic!("no search");
    };
    assert_eq!(
        search_of(request),
        SearchArgs {
            query,
            budget: None
        }
    );
}

#[test]
fn a_show_arrives_as_sent_and_what_it_shows_comes_back() {
    let (mut client, mut server) = connected();
    let args = ShowArgs {
        entry: entry(9),
        before: 2,
        after: 3,
        from: Some(TextPosition { doc: 1, offset: 6 }),
    };
    let id = client.show(&args).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(show_of(&request), args);
    let Request::Show { reply, .. } = request else {
        panic!("no show");
    };

    let sent = shown(vec![shown_doc(0, "ls -la"), shown_doc(1, "file")]);
    server.answer_show(reply, Ok(sent.clone()));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::Show {
            id,
            answer: Ok(sent)
        }]
    );
}

#[test]
fn answers_leave_in_the_order_of_their_requests() {
    let (mut client, mut server) = connected();
    let first = client.search(&unbudgeted(full_query())).unwrap();
    let second = client
        .show(&ShowArgs {
            entry: entry(1),
            before: 0,
            after: 0,
            from: None,
        })
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Show { reply: show, .. }) = requests.pop() else {
        panic!("no show");
    };
    let Some(Request::Search { reply: search, .. }) = requests.pop() else {
        panic!("no search");
    };
    server.answer_show(show, Err(Failure::Stale));
    assert_eq!(pump(&mut client, &mut server).1, []);
    server.answer_search(search, Err(Failure::Busy { retry_after_ms: 9 }));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Search {
                id: first,
                answer: Err(Failure::Busy { retry_after_ms: 9 })
            },
            Event::Show {
                id: second,
                answer: Err(Failure::Stale)
            },
        ]
    );
}

fn raw_search(id: u64, edit: impl FnOnce(&mut v1::SearchRequest)) -> QueryClientMessage {
    let mut client = QueryClient::new(LIMITS, request_key());
    let mut search = {
        client.search(&unbudgeted(full_query())).unwrap();
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        let mut reader = MessageReader::new();
        reader.push(&bytes);
        let message: QueryClientMessage = reader.next_message().unwrap().unwrap();
        let Some(query_client_message::Body::Request(v1::QueryRequest {
            body: Some(query_request::Body::Search(search)),
            ..
        })) = message.body
        else {
            panic!("no search");
        };
        search
    };
    edit(&mut search);
    QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id,
            body: Some(query_request::Body::Search(search)),
        })),
    }
}

/// Returns the server after it read `messages`, each request followed by
/// its `Mac`, with what it read.
fn server_after(messages: &[QueryClientMessage]) -> (QueryServer, Result<Vec<Request>, Error>) {
    server_after_bytes(&with_macs(messages))
}

/// Returns the server after it read `bytes`, with what it read.
fn server_after_bytes(bytes: &[u8]) -> (QueryServer, Result<Vec<Request>, Error>) {
    let mut server = QueryServer::new(LIMITS);
    server.push(bytes);
    let mut requests = Vec::new();
    loop {
        match server.next_request() {
            Ok(Some(request)) => requests.push(request),
            Ok(None) => return (server, Ok(requests)),
            Err(error) => return (server, Err(error)),
        }
    }
}

fn sent(server: &mut QueryServer) -> Vec<v1::QueryServerMessage> {
    let mut bytes = Vec::new();
    server.drain_output(&mut bytes);
    let mut reader = MessageReader::new();
    reader.push(&bytes);
    let mut messages = Vec::new();
    while let Some(message) = reader.next_message().unwrap() {
        messages.push(message);
    }
    messages
}

fn failure(message: &v1::QueryServerMessage) -> Option<(u64, v1::failure::Reason)> {
    match &message.body {
        Some(v1::query_server_message::Body::Response(v1::QueryResponse {
            id,
            body: Some(v1::query_response::Body::Failure(failure)),
        })) => Some((*id, failure.reason())),
        _ => None,
    }
}

fn end_reason(message: &v1::QueryServerMessage) -> Option<v1::end::Reason> {
    match &message.body {
        Some(v1::query_server_message::Body::End(end)) => Some(end.reason()),
        _ => None,
    }
}

/// Changes a search request the client sent.
type Edit = dyn FnOnce(&mut v1::SearchRequest);

#[test]
fn the_front_hands_out_a_search_its_worker_reads_back_as_invalid_with_its_reason() {
    let cases: Vec<(Box<Edit>, &str)> = vec![
        (
            Box::new(|search| search.order = v1::Order::Unspecified.into()),
            "the order is unset",
        ),
        (
            Box::new(|search| search.order = 99),
            "order 99 is not one this server knows",
        ),
        (
            Box::new(|search| search.collapse = 99),
            "collapse 99 is not one this server knows",
        ),
        (
            Box::new(|search| search.kinds = vec![v1::Kind::Unspecified.into()]),
            "kind 0 is not one this server knows",
        ),
        (
            Box::new(|search| search.kinds = vec![99]),
            "kind 99 is not one this server knows",
        ),
        (
            Box::new(|search| search.after = Bytes::from_static(b"not a cursor")),
            "the cursor is not one this server made",
        ),
        (
            Box::new(|search| search.limit = u32::from(u16::MAX) + 1),
            "limit 65536 is not in 1..=40",
        ),
        (
            Box::new(|search| {
                search.time = Some(v1::TimeRange {
                    from_ms: Some(2),
                    until_ms: Some(1),
                });
            }),
            "the time range starts after it ends",
        ),
    ];
    for (edit, detail) in cases {
        let (mut server, read) = server_after(&[raw_search(0, edit), raw_search(1, |_| {})]);
        let read = read.unwrap();
        assert_eq!(read.len(), 2);
        assert_eq!(sent(&mut server), []);
        let invalid = wire::open_search(&worker_keys(), &forwarded(read[0].sent()), 0).unwrap();
        assert_eq!(invalid, Err(detail.to_owned()));
        assert_eq!(search_of(&read[1]).query, full_query());
    }
}

#[test]
fn a_request_of_an_unknown_kind_is_unsupported_in_its_turn_after_its_mac() {
    let unknown = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: None,
        })),
    };
    let (mut server, read) = server_after(&[unknown, raw_search(1, |_| {})]);
    assert!(matches!(&read.unwrap()[..], [Request::Search { .. }]));
    assert_eq!(
        sent(&mut server)
            .iter()
            .filter_map(failure)
            .collect::<Vec<_>>(),
        [(0, v1::failure::Reason::Unsupported)]
    );
}

/// Returns the violation a server reading `bytes` ends the connection
/// with, checking that it ends it with `PROTOCOL`.
fn ended_by(bytes: &[u8]) -> Violation {
    let (mut server, read) = server_after_bytes(bytes);
    assert_eq!(
        sent(&mut server).last().and_then(end_reason),
        Some(v1::end::Reason::Protocol)
    );
    assert!(server.is_finished());
    match read {
        Err(Error::Violation(violation)) => violation,
        read => panic!("{read:?}"),
    }
}

#[test]
fn a_repeated_id_ends_the_connection() {
    let bytes = with_macs(&[raw_search(3, |_| {}), raw_search(3, |_| {})]);
    assert!(matches!(
        ended_by(&bytes),
        Violation::IdNotIncreasing { id: 3, last: 3 }
    ));
}

#[test]
fn a_request_not_followed_by_its_mac_ends_the_connection() {
    let mut bytes = Vec::new();
    write_message(&mut bytes, &raw_search(0, |_| {})).unwrap();
    bytes.extend(with_macs(&[raw_search(1, |_| {})]));
    assert!(matches!(ended_by(&bytes), Violation::MacExpected));
}

#[test]
fn a_mac_after_no_request_ends_the_connection() {
    let Some(query_client_message::Body::Request(request)) = raw_search(0, |_| {}).body else {
        panic!("no request");
    };
    let mut bytes = with_macs(&[raw_search(0, |_| {})]);
    write_message(&mut bytes, &mac_of(&request, &[])).unwrap();
    assert!(matches!(ended_by(&bytes), Violation::UnexpectedMac));
}

#[test]
fn a_mac_of_another_length_ends_the_connection() {
    let mut bytes = Vec::new();
    write_message(&mut bytes, &raw_search(0, |_| {})).unwrap();
    let short = QueryClientMessage {
        body: Some(query_client_message::Body::Mac(v1::Mac {
            tag: Bytes::from_static(&[0; 31]),
        })),
    };
    write_message(&mut bytes, &short).unwrap();
    assert!(matches!(ended_by(&bytes), Violation::MacLength));
}

#[test]
fn a_malformed_request_is_handed_out_and_its_worker_rejects_it() {
    let short_digest = raw_search(0, |search| {
        search.exclude_texts = vec![Bytes::from_static(b"x")];
    });
    let (_, read) = server_after(&[short_digest]);
    let read = read.unwrap();
    assert!(matches!(
        wire::open_search(&worker_keys(), &forwarded(read[0].sent()), 0),
        Err(CheckError::Rejected(Rejection::QueryViolation(_)))
    ));

    let no_entry = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: Some(query_request::Body::Show(v1::ShowRequest::default())),
        })),
    };
    let (_, read) = server_after(&[no_entry]);
    let read = read.unwrap();
    assert!(matches!(
        wire::open_show(&worker_keys(), &forwarded(read[0].sent()), 0),
        Err(CheckError::Rejected(Rejection::QueryViolation(_)))
    ));
}

#[test]
fn the_server_reads_no_request_past_the_cap_until_it_answers_one() {
    let messages: Vec<_> = (0..5).map(|id| raw_search(id, |_| {})).collect();
    let (mut server, read) = server_after(&messages);
    let mut read = read.unwrap();
    assert_eq!(read.len(), 4);
    assert!(!server.wants_input());
    let Request::Search { reply, .. } = read.remove(0) else {
        panic!("no search");
    };
    server.answer_search(reply, Err(Failure::Deadline));
    assert!(server.wants_input());
    assert!(matches!(
        server.next_request().unwrap(),
        Some(Request::Search { .. })
    ));
}

#[test]
fn a_finished_client_gets_its_answers_then_the_end() {
    let (mut client, mut server) = connected();
    let id = client.search(&unbudgeted(full_query())).unwrap();
    client.finish();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Search { reply, .. }) = requests.pop() else {
        panic!("no search");
    };
    server.answer_search(reply, Err(Failure::NotIndexed));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [
            Event::Search {
                id,
                answer: Err(Failure::NotIndexed)
            },
            Event::End(Reason::Done)
        ]
    );
    assert!(server.is_finished());
}

#[test]
fn the_server_sends_nothing_before_the_first_request() {
    let mut server = QueryServer::new(LIMITS);
    assert!(server.next_request().unwrap().is_none());
    let mut out = Vec::new();
    server.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn the_client_sends_no_more_requests_at_once_than_its_limits_allow() {
    let mut client = QueryClient::new(Limits { max_in_flight: 2 }, request_key());
    for _ in 0..2 {
        client.search(&unbudgeted(full_query())).unwrap();
    }
    assert!(!client.can_send());
    assert!(matches!(
        client.search(&unbudgeted(full_query())),
        Err(SendError::NotReady)
    ));
}

#[test]
fn an_answer_past_the_message_cap_is_sent_as_unavailable() {
    let (mut client, mut server) = connected();
    let id = client.search(&unbudgeted(full_query())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Search { reply, .. }) = requests.pop() else {
        panic!("no search");
    };
    let huge = "x".repeat(MAX_MESSAGE);
    server.answer_search(reply, Ok(page(vec![hit(1, &huge, "s", 0)], 0)));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::Search {
            id,
            answer: Err(Failure::Unavailable)
        }]
    );
}

fn page_with_next(next: &'static [u8]) -> Vec<u8> {
    let mut out = Vec::new();
    write_message(
        &mut out,
        &v1::QueryServerMessage {
            body: Some(v1::query_server_message::Body::Response(
                v1::QueryResponse {
                    id: 0,
                    body: Some(v1::query_response::Body::Search(v1::SearchResponse {
                        next: Bytes::from_static(next),
                        ..v1::SearchResponse::default()
                    })),
                },
            )),
        },
    )
    .unwrap();
    out
}

#[test]
fn the_client_keeps_a_cursor_it_cannot_read() {
    let (mut client, _) = connected();
    client.search(&unbudgeted(full_query())).unwrap();
    client.push(&page_with_next(b"junk"));
    let Some(Event::Search {
        answer: Ok(page), ..
    }) = client.next_event().unwrap()
    else {
        panic!("no page");
    };
    assert_eq!(page.next.unwrap().as_bytes(), b"junk");
}

#[test]
fn the_client_refuses_a_cursor_past_its_cap() {
    let (mut client, _) = connected();
    client.search(&unbudgeted(full_query())).unwrap();
    client.push(&page_with_next(&[0; MAX_CURSOR + 1]));
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::Cursor))
    ));
}

/// Returns the length of the one message `server` has to send.
fn sent_len(server: &mut QueryServer) -> usize {
    let mut bytes = Vec::new();
    server.drain_output(&mut bytes);
    let mut reader = MessageReader::new();
    reader.push(&bytes);
    let message: v1::QueryServerMessage = reader.next_message().unwrap().unwrap();
    assert!(
        failure(&message).is_none(),
        "the answer was replaced by a failure"
    );
    bytes.len()
}

#[test]
fn the_largest_query_and_page_each_fit_one_message() {
    let id = "i".repeat(MAX_ID_BYTES);
    let largest = Query {
        terms: vec!["t".repeat(MAX_TERM_BYTES); MAX_TERMS / 2],
        exclude: vec!["x".repeat(MAX_TERM_BYTES); MAX_TERMS / 2],
        filter: Filter {
            time: Some(Timestamp(i64::MIN + 1)..Timestamp(i64::MAX - 1)),
            sessions: vec![SessionId(id.clone()); MAX_LISTED],
            exclude_sessions: vec![SessionId(id.clone()); MAX_LISTED],
            kinds: Kind::VARIANTS.to_vec(),
            tools: vec![id.clone(); MAX_LISTED],
        },
        limit: MAX_LIMIT,
        exclude_entries: vec![entry(u64::MAX); MAX_EXCLUDED],
        exclude_texts: vec![Digest::of(b"t"); MAX_EXCLUDED],
        ..full_query()
    };
    let (mut client, mut server) = connected();
    client
        .search(&SearchArgs {
            query: as_sent(largest.clone()),
            budget: Some(Duration::MAX),
        })
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(search_of(&request).query, largest);
    let Request::Search { reply, .. } = request else {
        panic!("no search");
    };

    let snippet = "é".repeat(SNIPPET_BYTES / 2);
    let hits = Vec::from_fn(usize::from(MAX_LIMIT), |_| {
        hit(u64::MAX, &id, &snippet, SNIPPET_BYTES / 2)
    });
    server.answer_search(reply, Ok(page(hits, MAX_EXCLUDED)));
    let len = sent_len(&mut server);
    assert!(len <= MAX_MESSAGE, "{len}");
}

#[test]
fn the_server_reads_no_more_while_its_answers_wait_to_be_sent() {
    let messages: Vec<_> = (0..12).map(|id| raw_search(id, |_| {})).collect();
    let mut server = QueryServer::new(LIMITS);
    let mut out = Vec::new();
    server.push(&with_macs(&messages));
    let big = "x".repeat(MAX_MESSAGE / 2);
    let mut read = 0;
    while let Some(Request::Search { reply, .. }) = server.next_request().unwrap() {
        read += 1;
        server.answer_search(reply, Ok(page(vec![hit(1, "s", &big, 0)], 0)));
    }
    assert!(read < messages.len(), "read all {read} with nothing sent");
    assert!(!server.wants_input());
    out.clear();
    server.drain_output(&mut out);
    assert!(server.wants_input());
    assert!(server.next_request().unwrap().is_some());
}

#[test]
fn a_message_without_a_body_ends_the_connection() {
    let mut bytes = Vec::new();
    write_message(&mut bytes, &QueryClientMessage { body: None }).unwrap();
    assert!(matches!(ended_by(&bytes), Violation::UnknownBody));
}

/// Returns `messages`, written as they are, as a client on `CONNECTION`
/// sends them as request 0 of `method`, as its front forwards them.
fn forwarded_as(messages: &[QueryClientMessage], method: Method) -> Forwarded {
    let mut bytes = Vec::new();
    for message in messages {
        write_message(&mut bytes, message).unwrap();
    }
    let hash = *blake3::hash(&bytes).as_bytes();
    forwarded(&Sent {
        method,
        id: 0,
        hash,
        mac: request_key().mac(method, 0, &hash),
        bytes: Bytes::from(bytes),
    })
}

fn show_message() -> QueryClientMessage {
    QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: Some(query_request::Body::Show(v1::ShowRequest::default())),
        })),
    }
}

#[test]
fn a_worker_rejects_bytes_that_are_not_one_request_it_knows() {
    let no_body = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: None,
        })),
    };
    let end = QueryClientMessage {
        body: Some(query_client_message::Body::End(v1::End::default())),
    };
    for (messages, messages_rule) in [
        (vec![no_body], false),
        (vec![end], false),
        (vec![], false),
        (vec![QueryClientMessage::default()], true),
        (vec![show_message(), show_message()], true),
    ] {
        let forwarded = forwarded_as(&messages, Method::Show);
        let rejected = wire::open_show(&worker_keys(), &forwarded, 0);
        match rejected {
            Err(CheckError::Rejected(Rejection::Messages)) => assert!(messages_rule),
            Err(CheckError::Rejected(Rejection::Request)) => assert!(!messages_rule),
            rejected => panic!("{rejected:?}"),
        }
    }
}

#[test]
fn a_request_left_unanswered_ends_the_connection_after_those_before_it_unanswered_with_those_after()
{
    let (mut client, mut server) = connected();
    let first = client.search(&unbudgeted(full_query())).unwrap();
    client.show(&show_args_of(1)).unwrap();
    client.search(&unbudgeted(full_query())).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [
        Request::Search { reply: r1, .. },
        Request::Show { reply: r2, .. },
        Request::Search { reply: r3, .. },
    ] = <[Request; 3]>::try_from(requests).unwrap()
    else {
        panic!("not search, show, search");
    };
    server.answer_search(r3, Err(Failure::Stale));
    server.abandon_show(r2);
    assert_eq!(pump(&mut client, &mut server).1, []);
    server.answer_search(r1, Err(Failure::Stale));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Search {
                id: first,
                answer: Err(Failure::Stale)
            },
            Event::End(Reason::Protocol)
        ]
    );
    let (mut client, mut server) = connected();
    client.search(&unbudgeted(full_query())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Search { reply, .. }) = requests.pop() else {
        panic!("no search");
    };
    server.close(Reason::Shutdown);
    server.abandon_search(reply);
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::End(Reason::Shutdown)]
    );
}

fn show_args_of(lsn: u64) -> ShowArgs {
    ShowArgs {
        entry: entry(lsn),
        before: 0,
        after: 0,
        from: None,
    }
}
