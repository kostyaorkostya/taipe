use bytes::Bytes;
use taipe_core::index::{HandlePrefix, Kind, Parsers, Printed, RefPrefix, Timestamp, VariantArray};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Capabilities, ListedTopic, MAX_NAME_BYTES, TopicPage};
use taipe_core::search::{
    Ambiguous, Candidate, Collapse, Filter, Hit, Input, MAX_CANDIDATES, MAX_LIMIT, MAX_LISTED,
    MAX_TERM_BYTES, MAX_TERMS, Order, Page, Query, SNIPPET_BYTES, Shown, ShownDoc, ShownEntry,
    Snippet, TextPosition,
};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_wire::auth::{
    Authenticated, Authorized, CheckError, ConnectionId, Forwarded, Method, Rejection, Sent,
};
use taipe_wire::message::{self, MAX_MESSAGE, MessageReader, write_message};
use taipe_wire::noise::HASH_LEN;
use taipe_wire::query::{
    self as wire, Answer, Error, Event, Failure, Limits, ListArgs, MAX_CURSOR, QueryClient,
    QueryServer, Reason, Reply, Request, SealedCursor, SearchArgs, SendError, ShowArgs,
    Unauthenticated, Violation,
};

mod support;

use support::{
    CONNECTION, connection_keys, request_key, response_key, root, voucher_key, worker_keys,
};

const TOPIC: TopicId = TopicId([6; 16]);

const LIMITS: Limits = Limits { max_in_flight: 4 };

/// What answers one request as its worker does: its reply, and the id and
/// hash its answer's MAC covers.
struct Answering {
    reply: Reply,
    id: u64,
    hash: [u8; HASH_LEN],
}

fn answering(request: Request) -> Answering {
    let (id, hash) = (request.sent().id, request.sent().hash);
    let (Request::Search { reply, .. } | Request::Show { reply, .. } | Request::List { reply, .. }) =
        request;
    Answering { reply, id, hash }
}

impl Answering {
    /// Returns `answer` as the worker MACs it for this request.
    fn authenticated(&self, answer: Answer) -> Result<Authenticated, message::Error> {
        answer.authenticate(&response_key(), self.id, &self.hash)
    }

    /// Answers the request on `server` with `answer`, as the worker MACs it.
    fn give(self, server: &mut QueryServer, answer: Answer) {
        let answer = self.authenticated(answer).unwrap();
        server.answer(self.reply, answer);
    }
}

/// Returns `sent` as its front forwards it, under a voucher for it as the
/// ACL server issues one.
fn forwarded(sent: &Sent) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TOPIC,
        named: true,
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
    wire::open_show(&worker_keys(), &forwarded(request.sent()), 0)
        .unwrap()
        .unwrap()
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
        QueryClient::new(LIMITS, connection_keys()),
        QueryServer::new(LIMITS),
    )
}

fn args(query: Query) -> SearchArgs {
    SearchArgs { query }
}

fn full_query() -> Query {
    Query {
        terms: vec!["error: ENOENT".to_owned(), "--no-verify".to_owned()],
        exclude: vec!["panic".to_owned()],
        filter: Filter {
            time: Some(Timestamp(-5)..Timestamp(1_000)),
            sessions: vec![prefix("0d54")],
            exclude_sessions: vec![prefix("f")],
            kinds: vec![Kind::ToolOutput, Kind::Prompt],
            tools: vec!["Bash".to_owned()],
        },
        order: Order::Newest,
        collapse: Some(Collapse::Session),
        limit: 7,
        after: SealedCursor::new(Bytes::from_static(&[12; 94])),
    }
}

fn hit(name: &str, snippet: &str, matches: usize) -> Hit {
    Hit {
        reference: Printed("k".repeat(RefPrefix::MAX_LETTERS)),
        len: 1 << 20,
        truncated: true,
        ts: Some(Timestamp(i64::MIN)),
        session: Some(Printed(name.to_owned())),
        kind: Kind::ToolCall,
        tool: Some(name.to_owned()),
        snippet: Snippet {
            text: snippet.to_owned(),
            start: usize::MAX >> 1,
            matches: Vec::from_fn(matches, |i| 128 + i..129 + i),
        },
    }
}

fn page(hits: Vec<Hit>) -> Page {
    Page {
        hits,
        next: SealedCursor::new(Bytes::from_static(&[u8::MAX; MAX_CURSOR])),
    }
}

fn shown(docs: Vec<ShownDoc>) -> Shown {
    Shown {
        entries: vec![ShownEntry {
            reference: Printed("zyxwvutsr".to_owned()),
            named: true,
            redacted: true,
            docs,
            more: Some(TextPosition { doc: 1, offset: 6 }),
        }],
        more_before: true,
        more_after: false,
    }
}

fn shown_doc(text: &str) -> ShownDoc {
    ShownDoc {
        kind: Kind::ToolOutput,
        ts: Some(Timestamp(7)),
        session: Some(Printed("0d54d8fc".to_owned())),
        tool: Some("Bash".to_owned()),
        text: text.to_owned(),
        start: 3,
        len: 99,
        truncated: true,
    }
}

#[test]
fn a_search_arrives_as_sent_and_its_page_comes_back() {
    let (mut client, mut server) = connected();
    let id = client.search(Some(TOPIC), &args(full_query())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(
        search_of(&request),
        SearchArgs {
            query: full_query(),
        }
    );

    let answered = page(vec![hit("s-1", "a connection refused", 2)]);
    answering(request).give(&mut server, Answer::Search(answered.clone()));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::Search {
            id,
            answer: Ok(answered)
        }]
    );
}

#[test]
fn a_cursor_passes_back_as_the_server_made_it() {
    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(Query::default())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    let answered = page(Vec::new());
    answering(request).give(&mut server, Answer::Search(answered.clone()));
    let Some(Event::Search {
        answer: Ok(Page { next, .. }),
        ..
    }) = pump(&mut client, &mut server).1.pop()
    else {
        panic!("no page");
    };

    client
        .search(
            Some(TOPIC),
            &SearchArgs {
                query: Query {
                    after: next,
                    ..Query::default()
                },
            },
        )
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    assert_eq!(
        search_of(&requests.pop().unwrap()).query.after,
        answered.next
    );
}

#[test]
fn unset_time_ends_read_as_unset() {
    let (mut client, mut server) = connected();
    let query = Query {
        terms: vec!["abc".to_owned()],
        filter: Filter {
            time: Some(Timestamp(i64::MIN)..Timestamp(i64::MAX)),
            ..Filter::default()
        },
        ..Query::default()
    };
    client.search(Some(TOPIC), &args(query.clone())).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [request @ Request::Search { .. }] = &requests[..] else {
        panic!("no search");
    };
    assert_eq!(search_of(request), SearchArgs { query });
}

#[test]
fn a_show_arrives_as_sent_and_what_it_shows_comes_back() {
    let (mut client, mut server) = connected();
    let args = ShowArgs {
        entry: "ZYXwvutsrq".to_owned(),
        before: 2,
        after: 3,
        from: Some(TextPosition { doc: 1, offset: 6 }),
    };
    let id = client.show(Some(TOPIC), &args).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(show_of(&request), args);

    let sent = shown(vec![shown_doc("ls -la"), shown_doc("file")]);
    answering(request).give(&mut server, Answer::Show(sent.clone()));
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
fn a_refusal_comes_back_with_the_input_it_names_and_its_candidates() {
    let candidate = |handle: &str, ts| Candidate {
        handle: Printed(handle.to_owned()),
        ts,
        kind: Kind::ToolOutput,
        text: "naïve\ntext".to_owned(),
        len: 99,
        tool: ts.map(|_| "Bash".to_owned()),
        session: ts.map(|_| Printed("0d54d8fc".to_owned())),
        opens_cursor: ts.is_none(),
    };
    for answer in [
        Answer::Stale(None),
        Answer::Stale(Some(Input::After)),
        Answer::Stale(Some(Input::Session(3))),
        Answer::Stale(Some(Input::ExcludedSession(31))),
        Answer::Ambiguous(Ambiguous {
            input: Input::ExcludedSession(2),
            candidates: vec![
                candidate("0d54d8fc", Some(Timestamp(-7))),
                candidate("0d54d8fd01", None),
            ],
            more: true,
        }),
        Answer::Ambiguous(Ambiguous {
            input: Input::Session(0),
            candidates: Vec::new(),
            more: false,
        }),
    ] {
        let (mut client, mut server) = connected();
        let id = client.search(Some(TOPIC), &args(full_query())).unwrap();
        let (mut requests, _) = pump(&mut client, &mut server);
        answering(requests.pop().unwrap()).give(&mut server, answer.clone());
        let failure = match answer {
            Answer::Stale(input) => Failure::Stale(input),
            Answer::Ambiguous(ambiguous) => ambiguous.into(),
            _ => unreachable!(),
        };
        assert_eq!(
            pump(&mut client, &mut server).1,
            [Event::Search {
                id,
                answer: Err(failure)
            }]
        );
    }
}

#[test]
fn answers_leave_in_the_order_of_their_requests() {
    let (mut client, mut server) = connected();
    let first = client.search(Some(TOPIC), &args(full_query())).unwrap();
    let second = client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: "zyx".to_owned(),
                before: 0,
                after: 0,
                from: None,
            },
        )
        .unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(show @ Request::Show { .. }) = requests.pop() else {
        panic!("no show");
    };
    let Some(Request::Search { reply: search, .. }) = requests.pop() else {
        panic!("no search");
    };
    answering(show).give(&mut server, Answer::Stale(None));
    assert_eq!(pump(&mut client, &mut server).1, []);
    server.fail(search, Unauthenticated::Busy { retry_after_ms: 9 });
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Search {
                id: first,
                answer: Err(Failure::Busy { retry_after_ms: 9 })
            },
            Event::Show {
                id: second,
                answer: Err(Failure::Stale(None))
            },
        ]
    );
}

fn raw_search(id: u64, edit: impl FnOnce(&mut v1::SearchRequest)) -> QueryClientMessage {
    let mut client = QueryClient::new(LIMITS, connection_keys());
    let mut search = {
        client.search(Some(TOPIC), &args(full_query())).unwrap();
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
            topic: Bytes::copy_from_slice(&TOPIC.0),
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
            Box::new(|search| search.after = Bytes::from_static(&[0; MAX_CURSOR + 1])),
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
        (
            Box::new(|search| search.sessions = vec!["0d54".to_owned(), String::new()]),
            "session prefix 2 is not 1 to 32 hex digits",
        ),
        (
            Box::new(|search| {
                search.exclude_sessions = vec!["5f0e1c2a-8b3d-4e5f-9a6b-7c8d9e0f1a2b".to_owned()];
            }),
            "excluded session prefix 1 is not 1 to 32 hex digits",
        ),
        (
            Box::new(|search| search.sessions = vec!["0".repeat(33)]),
            "session prefix 1 is not 1 to 32 hex digits",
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
fn the_server_passes_a_cursor_on_unread() {
    for (bytes, after) in [
        (&b""[..], None),
        (
            b"not a cursor",
            SealedCursor::new(Bytes::from_static(b"not a cursor")),
        ),
        (
            &[7; MAX_CURSOR],
            SealedCursor::new(Bytes::from_static(&[7; MAX_CURSOR])),
        ),
    ] {
        let (_, read) = server_after(&[raw_search(0, |search| {
            search.after = Bytes::copy_from_slice(bytes);
        })]);
        let read = read.unwrap();
        let opened = wire::open_search(&worker_keys(), &forwarded(read[0].sent()), 0).unwrap();
        assert_eq!(opened.unwrap().query.after, after);
    }
}

#[test]
fn a_time_range_that_starts_where_it_ends_is_an_empty_filter() {
    let empty = raw_search(0, |search| {
        search.time = Some(v1::TimeRange {
            from_ms: Some(5),
            until_ms: Some(5),
        });
    });
    let (_, read) = server_after(&[empty]);
    let read = read.unwrap();
    let opened = wire::open_search(&worker_keys(), &forwarded(read[0].sent()), 0).unwrap();
    assert_eq!(
        opened.unwrap().query.filter.time,
        Some(Timestamp(5)..Timestamp(5))
    );
}

#[test]
fn a_request_of_an_unknown_kind_is_unsupported_in_its_turn_after_its_mac() {
    let unknown = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            topic: Bytes::copy_from_slice(&TOPIC.0),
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
fn a_show_without_an_entry_reaches_its_worker_with_an_empty_reference() {
    let no_entry = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            topic: Bytes::copy_from_slice(&TOPIC.0),
            body: Some(query_request::Body::Show(v1::ShowRequest::default())),
        })),
    };
    let (_, read) = server_after(&[no_entry]);
    let read = read.unwrap();
    assert_eq!(
        wire::open_show(&worker_keys(), &forwarded(read[0].sent()), 0).unwrap(),
        Ok(ShowArgs {
            entry: String::new(),
            before: 0,
            after: 0,
            from: None,
        })
    );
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
    server.fail(reply, Unauthenticated::Deadline);
    assert!(server.wants_input());
    assert!(matches!(
        server.next_request().unwrap(),
        Some(Request::Search { .. })
    ));
}

#[test]
fn a_finished_client_gets_its_answers_then_the_end() {
    let (mut client, mut server) = connected();
    let id = client.search(Some(TOPIC), &args(full_query())).unwrap();
    client.finish();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    answering(request).give(&mut server, Answer::NotIndexed);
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
    let mut client = QueryClient::new(Limits { max_in_flight: 2 }, connection_keys());
    for _ in 0..2 {
        client.search(Some(TOPIC), &args(full_query())).unwrap();
    }
    assert!(!client.can_send());
    assert!(matches!(
        client.search(Some(TOPIC), &args(full_query())),
        Err(SendError::NotReady)
    ));
}

#[test]
fn an_answer_past_the_message_cap_is_not_authenticated() {
    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let huge = "x".repeat(MAX_MESSAGE);
    let answer = Answer::Search(page(vec![hit(&huge, "s", 0)]));
    assert!(matches!(
        answering(requests.pop().unwrap()).authenticated(answer),
        Err(message::Error::TooLarge)
    ));
}

/// Returns a page whose cursor is `next`, with its `Mac` as the answer to
/// the one search `client` sent.
fn page_with_next(client: &mut QueryClient, next: &'static [u8]) -> Vec<u8> {
    let mut server = QueryServer::new(LIMITS);
    let (mut requests, _) = pump(client, &mut server);
    let of = answering(requests.pop().unwrap());
    let message = v1::QueryServerMessage {
        body: Some(v1::query_server_message::Body::Response(
            v1::QueryResponse {
                id: 0,
                body: Some(v1::query_response::Body::Search(v1::SearchResponse {
                    next: Bytes::from_static(next),
                    ..v1::SearchResponse::default()
                })),
            },
        )),
    };
    let answer = response_key().response(of.id, &of.hash, prost::Message::encode_to_vec(&message));
    written(&answer, true)
}

#[test]
fn the_client_keeps_a_cursor_it_cannot_read() {
    let (mut client, _) = connected();
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    let page = page_with_next(&mut client, b"junk");
    client.push(&page);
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
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    let page = page_with_next(&mut client, &[0; MAX_CURSOR + 1]);
    client.push(&page);
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::Cursor))
    ));
}

#[test]
fn the_largest_query_and_page_each_fit_one_message() {
    let id = "i".repeat(Parsers::MAX_TOOL_AND_CALL_BYTES);
    let largest = Query {
        terms: vec!["t".repeat(MAX_TERM_BYTES); MAX_TERMS / 2],
        exclude: vec!["x".repeat(MAX_TERM_BYTES); MAX_TERMS / 2],
        filter: Filter {
            time: Some(Timestamp(i64::MIN + 1)..Timestamp(i64::MAX - 1)),
            sessions: vec![prefix(&"f".repeat(HandlePrefix::MAX_DIGITS)); MAX_LISTED],
            exclude_sessions: vec![prefix(&"f".repeat(HandlePrefix::MAX_DIGITS)); MAX_LISTED],
            kinds: Kind::VARIANTS.to_vec(),
            tools: vec![id.clone(); MAX_LISTED],
        },
        limit: MAX_LIMIT,
        ..full_query()
    };
    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(largest.clone())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(search_of(&request).query, largest);

    let snippet = "é".repeat(SNIPPET_BYTES / 2);
    let hits = Vec::from_fn(usize::from(MAX_LIMIT), |_| {
        hit(&id, &snippet, SNIPPET_BYTES / 2)
    });
    let answer = answering(request)
        .authenticated(Answer::Search(page(hits)))
        .unwrap();
    let len = answer.message().len();
    assert!(len <= MAX_MESSAGE, "{len}");

    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(largest)).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let candidate = Candidate {
        handle: Printed("k".repeat(RefPrefix::MAX_LETTERS)),
        ts: Some(Timestamp(i64::MIN)),
        kind: Kind::ToolOutput,
        text: snippet,
        len: u64::MAX,
        tool: Some(id),
        session: Some(Printed("f".repeat(HandlePrefix::MAX_DIGITS))),
        opens_cursor: false,
    };
    let ambiguous = Answer::Ambiguous(Ambiguous {
        input: Input::ExcludedSession(MAX_LISTED - 1),
        candidates: vec![candidate; MAX_CANDIDATES],
        more: true,
    });
    let answer = answering(requests.pop().unwrap())
        .authenticated(ambiguous)
        .unwrap();
    let len = answer.message().len();
    assert!(len <= MAX_MESSAGE, "{len}");
}

fn prefix(value: &str) -> HandlePrefix {
    value.parse().unwrap()
}

#[test]
fn the_server_reads_no_more_while_its_answers_wait_to_be_sent() {
    let messages: Vec<_> = (0..12).map(|id| raw_search(id, |_| {})).collect();
    let mut server = QueryServer::new(LIMITS);
    let mut out = Vec::new();
    server.push(&with_macs(&messages));
    let big = "x".repeat(MAX_MESSAGE / 2);
    let mut read = 0;
    while let Some(request) = server.next_request().unwrap() {
        read += 1;
        answering(request).give(&mut server, Answer::Search(page(vec![hit("s", &big, 0)])));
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
            topic: Bytes::copy_from_slice(&TOPIC.0),
            body: Some(query_request::Body::Show(v1::ShowRequest::default())),
        })),
    }
}

#[test]
fn a_worker_rejects_bytes_that_are_not_one_request_it_knows() {
    let no_body = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            topic: Bytes::copy_from_slice(&TOPIC.0),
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
    let first = client.search(Some(TOPIC), &args(full_query())).unwrap();
    client.show(Some(TOPIC), &show_args_of(1)).unwrap();
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [
        r1 @ Request::Search { .. },
        Request::Show { reply: r2, .. },
        r3 @ Request::Search { .. },
    ] = <[Request; 3]>::try_from(requests).unwrap()
    else {
        panic!("not search, show, search");
    };
    answering(r3).give(&mut server, Answer::Stale(None));
    server.abandon(r2);
    assert_eq!(pump(&mut client, &mut server).1, []);
    answering(r1).give(&mut server, Answer::Stale(None));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Search {
                id: first,
                answer: Err(Failure::Stale(None))
            },
            Event::End(Reason::Protocol)
        ]
    );
    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Search { reply, .. }) = requests.pop() else {
        panic!("no search");
    };
    server.close(Reason::Shutdown);
    server.abandon(reply);
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::End(Reason::Shutdown)]
    );
}

fn show_args_of(lsn: u64) -> ShowArgs {
    ShowArgs {
        entry: format!("zyx{}", "k".repeat(usize::try_from(lsn).unwrap())),
        before: 0,
        after: 0,
        from: None,
    }
}

/// Returns a client with a search and a show in flight, and what its front
/// reads of each, the search first.
fn search_and_show_in_flight() -> (QueryClient, Vec<Answering>) {
    let (mut client, mut server) = connected();
    client.search(Some(TOPIC), &args(full_query())).unwrap();
    client.show(Some(TOPIC), &show_args_of(1)).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    (client, requests.into_iter().map(answering).collect())
}

fn mac_message(tag: &[u8]) -> v1::QueryServerMessage {
    v1::QueryServerMessage {
        body: Some(v1::query_server_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(tag),
        })),
    }
}

/// Returns the bytes `answer` is sent as, followed by its `Mac` if `macd`.
fn written(answer: &Authenticated, macd: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    message::write_encoded(&mut bytes, answer.message()).unwrap();
    if macd {
        write_message(&mut bytes, &mac_message(answer.tag())).unwrap();
    }
    bytes
}

/// Pushes `bytes` into `client` and returns its events until it has none
/// or fails.
fn events_of(client: &mut QueryClient, bytes: &[u8]) -> (Vec<Event>, Option<Error>) {
    client.push(bytes);
    let mut events = Vec::new();
    loop {
        match client.next_event() {
            Ok(Some(event)) => events.push(event),
            Ok(None) => return (events, None),
            Err(error) => return (events, Some(error)),
        }
    }
}

fn violated(error: Option<Error>) -> Violation {
    match error {
        Some(Error::Violation(violation)) => violation,
        other => panic!("not a violation: {other:?}"),
    }
}

fn plain_failure(id: u64, reason: v1::failure::Reason) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_message(
        &mut bytes,
        &v1::QueryServerMessage {
            body: Some(v1::query_server_message::Body::Response(
                v1::QueryResponse {
                    id,
                    body: Some(v1::query_response::Body::Failure(v1::Failure {
                        reason: reason.into(),
                        retry_after_ms: 7,
                        ..v1::Failure::default()
                    })),
                },
            )),
        },
    )
    .unwrap();
    bytes
}

#[test]
fn a_forged_answer_without_its_mac_is_never_acted_on() {
    for forged in [
        Answer::Search(page(vec![hit("s-1", "a connection refused", 2)])),
        Answer::Denied,
        Answer::Invalid("forged".to_owned()),
        Answer::NotIndexed,
        Answer::Stale(None),
    ] {
        let (mut client, requests) = search_and_show_in_flight();
        let answer = requests[0].authenticated(forged.clone()).unwrap();
        let (events, error) = events_of(&mut client, &written(&answer, false));
        assert_eq!((events, error.is_none()), (vec![], true), "{forged:?}");
        let (events, error) = events_of(&mut client, &written(&answer, false));
        assert_eq!(events, [], "{forged:?}");
        assert!(
            matches!(violated(error), Violation::MacExpected),
            "{forged:?}"
        );

        let (mut client, requests) = search_and_show_in_flight();
        let answer = requests[0].authenticated(forged.clone()).unwrap();
        events_of(&mut client, &written(&answer, false));
        assert!(matches!(client.eof(), Err(Error::Truncated)), "{forged:?}");
    }
    let (mut client, requests) = search_and_show_in_flight();
    let shown = shown(vec![shown_doc("ls")]);
    let first = requests[0].authenticated(Answer::Stale(None)).unwrap();
    let show = requests[1].authenticated(Answer::Show(shown)).unwrap();
    let (events, _) = events_of(&mut client, &written(&first, true));
    assert_eq!(events.len(), 1);
    let (events, error) = events_of(&mut client, &written(&show, false));
    assert_eq!((events, error.is_none()), (vec![], true));
    assert!(matches!(client.eof(), Err(Error::Truncated)));
}

#[test]
fn an_answer_sent_without_a_mac_is_acted_on_and_a_mac_after_it_fails_the_connection() {
    for (reason, failure) in [
        (
            v1::failure::Reason::Busy,
            Failure::Busy { retry_after_ms: 7 },
        ),
        (v1::failure::Reason::Unavailable, Failure::Unavailable),
        (v1::failure::Reason::Deadline, Failure::Deadline),
        (v1::failure::Reason::Unsupported, Failure::Unsupported),
    ] {
        let (mut client, _) = search_and_show_in_flight();
        let mut bytes = plain_failure(0, reason);
        write_message(&mut bytes, &mac_message(&[0; 32])).unwrap();
        let (events, error) = events_of(&mut client, &bytes);
        assert_eq!(
            events,
            [Event::Search {
                id: 0,
                answer: Err(failure)
            }]
        );
        assert!(matches!(violated(error), Violation::UnexpectedMac));
    }
}

#[test]
fn a_server_message_without_a_body_this_build_knows_fails_the_connection() {
    let (mut client, _) = search_and_show_in_flight();
    let mut bytes = Vec::new();
    write_message(&mut bytes, &v1::QueryServerMessage { body: None }).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::UnknownBody));
}

#[test]
fn a_server_message_the_client_cannot_decode_fails_the_connection() {
    for bytes in [vec![0x02, 0xff, 0xff], vec![0xff, 0xff, 0xff]] {
        let (mut client, _) = search_and_show_in_flight();
        let (events, error) = events_of(&mut client, &bytes);
        assert_eq!(events, []);
        assert!(matches!(error, Some(Error::Message(_))), "{bytes:?}");
        assert!(client.is_ended());
    }
}

#[test]
fn a_macd_response_with_no_request_in_flight_fails_the_connection() {
    let mut client = QueryClient::new(LIMITS, connection_keys());
    let answer = Answer::Stale(None)
        .authenticate(&response_key(), 0, &[0; 32])
        .unwrap();
    let (events, error) = events_of(&mut client, &written(&answer, true));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Unsolicited { id: 0 }));
}

#[test]
fn a_mac_at_the_start_fails_the_connection() {
    let (mut client, _) = search_and_show_in_flight();
    let mut bytes = Vec::new();
    write_message(&mut bytes, &mac_message(&[0; 32])).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::UnexpectedMac));
}

#[test]
fn a_mac_under_another_connections_response_key_fails_the_connection() {
    let (mut client, requests) = search_and_show_in_flight();
    let other = root().response_key(ConnectionId([2; ConnectionId::LEN]));
    let answer = Answer::Stale(None)
        .authenticate(&other, requests[0].id, &requests[0].hash)
        .unwrap();
    let (events, error) = events_of(&mut client, &written(&answer, true));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_binds_an_answer_to_the_oldest_request_in_flight_not_to_the_id_it_names() {
    let (mut client, requests) = search_and_show_in_flight();
    let answer = requests[1].authenticated(Answer::Stale(None)).unwrap();
    let (events, error) = events_of(&mut client, &written(&answer, true));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));

    let (mut client, requests) = search_and_show_in_flight();
    let answer = Answer::Stale(None)
        .authenticate(&response_key(), requests[0].id, &requests[1].hash)
        .unwrap();
    let (_, error) = events_of(&mut client, &written(&answer, true));
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_covers_a_message_as_sent_and_not_as_reencoded() {
    let (mut client, requests) = search_and_show_in_flight();
    let stale = requests[0].authenticated(Answer::Stale(None)).unwrap();
    let mut as_sent = stale.message().to_vec();
    as_sent.extend_from_slice(&[0x78, 0x01]);
    let tag = *response_key()
        .response(requests[0].id, &requests[0].hash, as_sent.clone())
        .tag();
    let mut bytes = vec![u8::try_from(as_sent.len()).unwrap() | 0x80, 0x00];
    bytes.extend_from_slice(&as_sent);
    write_message(&mut bytes, &mac_message(&tag)).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(
        events,
        [Event::Search {
            id: 0,
            answer: Err(Failure::Stale(None))
        }]
    );
    assert!(error.is_none());

    let (mut client, _) = search_and_show_in_flight();
    let decoded: v1::QueryServerMessage = prost::Message::decode(&as_sent[..]).unwrap();
    let reencoded = prost::Message::encode_to_vec(&decoded);
    assert_ne!(reencoded, as_sent);
    let mut bytes = Vec::new();
    message::write_encoded(&mut bytes, &reencoded).unwrap();
    write_message(&mut bytes, &mac_message(&tag)).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_whose_tag_is_not_32_bytes_fails_the_connection() {
    let (mut client, requests) = search_and_show_in_flight();
    let answer = requests[0].authenticated(Answer::Stale(None)).unwrap();
    let mut bytes = written(&answer, false);
    write_message(&mut bytes, &mac_message(&answer.tag()[..31])).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::MacLength));
}

#[test]
fn a_verified_denial_and_invalid_reach_the_client_with_its_text() {
    let (mut client, requests) = search_and_show_in_flight();
    let denied = requests[0].authenticated(Answer::Denied).unwrap();
    let invalid = requests[1]
        .authenticated(Answer::Invalid("why".to_owned()))
        .unwrap();
    let mut bytes = written(&denied, true);
    bytes.extend(written(&invalid, true));
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(
        events,
        [
            Event::Search {
                id: 0,
                answer: Err(Failure::Denied)
            },
            Event::Show {
                id: 1,
                answer: Err(Failure::Invalid("why".to_owned()))
            },
        ]
    );
    assert!(error.is_none());
}

#[test]
fn a_failure_sent_without_a_mac_carries_none() {
    let messages: Vec<_> = (0..2).map(|id| raw_search(id, |_| {})).collect();
    let (mut server, read) = server_after(&messages);
    let mut read = read.unwrap().into_iter().map(answering);
    let (first, second) = (read.next().unwrap(), read.next().unwrap());
    server.fail(first.reply, Unauthenticated::Deadline);
    server.fail(second.reply, Unauthenticated::Unavailable);
    let reasons: Vec<_> = sent(&mut server).iter().map(failure).collect();
    assert_eq!(
        reasons,
        [
            Some((0, v1::failure::Reason::Deadline)),
            Some((1, v1::failure::Reason::Unavailable))
        ]
    );
}

/// Returns a page of `count` topics, each with a name of the longest a
/// registry gives and both capabilities.
fn longest_page(count: usize) -> TopicPage {
    TopicPage {
        topics: (0..count)
            .map(|n| ListedTopic {
                id: TopicId([u8::try_from(n % 256).unwrap(); 16]),
                name: "n".repeat(MAX_NAME_BYTES),
                capabilities: Capabilities::ALL,
            })
            .collect(),
        more: true,
    }
}

#[test]
fn a_list_arrives_with_the_after_it_was_sent_with_and_no_topic_and_its_page_comes_back() {
    let (mut client, mut server) = connected();
    let after = TopicId([3; 16]);
    let id = client.list(ListArgs { after: Some(after) }).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let request = requests.pop().unwrap();
    assert_eq!(request.topic(), None);
    let sent = request.sent().clone();
    assert_eq!(sent.method, Method::List);
    let (read_id, hash, list) = ListArgs::read(&sent.bytes).unwrap();
    assert_eq!(
        (read_id, hash, list),
        (id, sent.hash, Ok(ListArgs { after: Some(after) }))
    );
    let page = TopicPage {
        topics: vec![ListedTopic {
            id: TopicId([4; 16]),
            name: "four".into(),
            capabilities: Capabilities::SEARCH,
        }],
        more: true,
    };
    answering(request).give(&mut server, Answer::List(page.clone()));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::List {
            id,
            answer: Ok(page)
        }]
    );
}

#[test]
fn a_first_list_sends_an_empty_after() {
    let (mut client, mut server) = connected();
    client.list(ListArgs { after: None }).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let (_, _, list) = ListArgs::read(&requests.pop().unwrap().sent().bytes).unwrap();
    assert_eq!(list, Ok(ListArgs { after: None }));
}

/// Returns list `id`'s request message, after `after`, its topic field
/// `topic`.
fn raw_list(id: u64, after: &[u8], topic: &[u8]) -> QueryClientMessage {
    QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id,
            topic: Bytes::copy_from_slice(topic),
            body: Some(query_request::Body::List(v1::ListRequest {
                after: Bytes::copy_from_slice(after),
            })),
        })),
    }
}

fn framed(messages: &[QueryClientMessage]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for message in messages {
        write_message(&mut bytes, message).unwrap();
    }
    bytes
}

#[test]
fn only_one_list_request_whole_is_read_as_a_list() {
    let list = raw_list(7, &[], &[]);
    let bytes = framed(std::slice::from_ref(&list));
    assert_eq!(
        ListArgs::read(&bytes),
        Some((
            7,
            *blake3::hash(&bytes).as_bytes(),
            Ok(ListArgs { after: None })
        ))
    );
    let search = raw_search(7, |_| {});
    let end = QueryClientMessage {
        body: Some(query_client_message::Body::End(v1::End::default())),
    };
    for not_one in [
        framed(&[search]),
        framed(&[list.clone(), list.clone()]),
        framed(&[end]),
        framed(&[QueryClientMessage::default()]),
        [&bytes[..], &[0]].concat(),
        bytes[..bytes.len() - 1].to_vec(),
        vec![2, 0xff, 0xff],
        Vec::new(),
    ] {
        assert_eq!(ListArgs::read(&not_one), None, "{not_one:?}");
    }
}

#[test]
fn a_list_naming_a_topic_or_after_an_id_of_another_length_breaks_a_rule() {
    let read = |after: &[u8], topic: &[u8]| {
        ListArgs::read(&framed(&[raw_list(0, after, topic)]))
            .unwrap()
            .2
    };
    assert_eq!(
        read(&[9; 16], &[]),
        Ok(ListArgs {
            after: Some(TopicId([9; 16]))
        })
    );
    for len in [1, 15, 17] {
        assert_eq!(
            read(&vec![9; len], &[]),
            Err(format!("the list's after is {len} bytes, not 16 or none"))
        );
    }
    for len in [1, 16] {
        assert_eq!(
            read(&[], &vec![9; len]),
            Err(format!(
                "a list names no topic, and this one's topic id is {len} bytes"
            ))
        );
    }
}

#[test]
fn a_listed_topic_whose_id_is_not_16_bytes_breaks_the_protocol() {
    let (mut client, mut server) = connected();
    client.list(ListArgs { after: None }).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let answering = answering(requests.pop().unwrap());
    let response = v1::QueryServerMessage {
        body: Some(v1::query_server_message::Body::Response(
            v1::QueryResponse {
                id: answering.id,
                body: Some(v1::query_response::Body::List(v1::ListResponse {
                    topics: vec![v1::ListedTopic {
                        id: Bytes::from_static(&[1; 15]),
                        ..v1::ListedTopic::default()
                    }],
                    more: false,
                })),
            },
        )),
    };
    let message = prost::Message::encode_to_vec(&response);
    let answer = response_key().response(answering.id, &answering.hash, message);
    server.answer(answering.reply, answer);
    let mut back = Vec::new();
    server.drain_output(&mut back);
    client.push(&back);
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::TopicId))
    ));
}

#[test]
fn the_largest_page_fits_one_message() {
    let answer = Answer::List(longest_page(TopicPage::MOST));
    let authenticated = answer.authenticate(&response_key(), u64::MAX, &[0; HASH_LEN]);
    let len = authenticated.unwrap().message().len();
    assert!(len <= MAX_MESSAGE, "{len}");
}

#[test]
fn query_server_reports_close_reason_for_each_termination_path() {
    use wire::CloseReason;

    let (mut client, mut server) = connected();
    assert_eq!(server.close_reason(), None);
    client.finish();
    pump(&mut client, &mut server);
    assert_eq!(server.close_reason(), Some(CloseReason::Done));
    assert_eq!(CloseReason::Done.name(), "done");

    let (_, mut server) = connected();
    server.close(Reason::Idle);
    assert_eq!(server.close_reason(), Some(CloseReason::Idle));
    assert_eq!(CloseReason::Idle.name(), "idle");

    let (_, mut server) = connected();
    server.close(Reason::Expired);
    assert_eq!(server.close_reason(), Some(CloseReason::Expired));
    assert_eq!(CloseReason::Expired.name(), "expired");

    let (_, mut server) = connected();
    server.close(Reason::Shutdown);
    assert_eq!(server.close_reason(), Some(CloseReason::Shutdown));
    assert_eq!(CloseReason::Shutdown.name(), "shutdown");

    let (_, mut server) = connected();
    server.close(Reason::Busy { retry_after_ms: 1 });
    assert_eq!(server.close_reason(), Some(CloseReason::Busy));
    assert_eq!(CloseReason::Busy.name(), "busy");

    let (_, mut server) = connected();
    server.close(Reason::Unspecified);
    assert_eq!(server.close_reason(), Some(CloseReason::Unspecified));
    assert_eq!(CloseReason::Unspecified.name(), "unspecified");

    let (_, mut server) = connected();
    let mut bad = Vec::new();
    write_message(&mut bad, &QueryClientMessage { body: None }).unwrap();
    server.push(&bad);
    assert!(server.next_request().is_err());
    assert_eq!(server.close_reason(), Some(CloseReason::Protocol));
    assert_eq!(CloseReason::Protocol.name(), "protocol");

    let (_, mut server) = connected();
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));
    assert_eq!(CloseReason::Eof.name(), "eof");

    let (mut client, mut server) = connected();
    client.list(ListArgs { after: None }).unwrap();
    let _ = pump(&mut client, &mut server);
    server.close(Reason::Idle);
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert_eq!(server.close_reason(), Some(CloseReason::Idle));
}

#[test]
fn query_server_keeps_eof_close_reason_when_closed_after_eof() {
    use wire::CloseReason;

    let (_, mut server) = connected();
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    server.close(Reason::Shutdown);
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));

    let (mut client, mut server) = connected();
    client.list(ListArgs { after: None }).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let answering = answering(requests.pop().unwrap());
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    server.abandon(answering.reply);
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));
}

#[test]
fn query_reason_displays_as_human_readable_text() {
    for (reason, expected) in [
        (Reason::Unspecified, "for a reason this build does not know"),
        (Reason::Done, "done"),
        (Reason::Shutdown, "shutting down"),
        (Reason::Protocol, "the protocol was broken"),
        (
            Reason::Busy {
                retry_after_ms: 250,
            },
            "busy; retry after 250ms",
        ),
        (Reason::Idle, "idle for too long"),
        (Reason::Expired, "the connection lifetime ended"),
    ] {
        assert_eq!(reason.to_string(), expected, "{reason:?}");
    }
}
