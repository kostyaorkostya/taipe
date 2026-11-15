use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use taipe_core::index::{
    Checkpoint, DocId, Kind, MAX_ID_BYTES, SessionId, Timestamp, VariantArray,
};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
use taipe_core::search::{
    After, Collapse, Cursor, EntryRef, Filter, Hit, MAX_EXCLUDED, MAX_LIMIT, MAX_LISTED,
    MAX_TERM_BYTES, MAX_TERMS, Order, Page, Query, SNIPPET_BYTES, Shown, ShownDoc, ShownEntry,
    Snippet, TextPosition, TimeKey,
};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_wire::message::{MAX_MESSAGE, MessageReader, write_message};
use taipe_wire::query::{
    CursorBytes, Error, Event, Failure, Hello, MAX_CURSOR, QueryClient, QueryServer, Reason,
    Request, SearchArgs, SendError, ShowArgs, Violation,
};

const HELLO: Hello = Hello { max_in_flight: 4 };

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
    let mut client = QueryClient::new();
    let mut server = QueryServer::new(HELLO);
    let (requests, events) = pump(&mut client, &mut server);
    assert!(requests.is_empty());
    assert_eq!(events, [Event::Hello(HELLO)]);
    (client, server)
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
    let Some(Request::Search { search, reply }) = requests.pop() else {
        panic!("no search");
    };
    assert_eq!(
        *search,
        SearchArgs {
            query: full_query(),
            budget
        }
    );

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
    let Some(Request::Search { search, .. }) = requests.pop() else {
        panic!("no search");
    };
    assert_eq!(search.query.after, answered.next);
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
    let [Request::Search { search, .. }] = &requests[..] else {
        panic!("no search");
    };
    assert_eq!(
        **search,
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
    let Some(Request::Show { show, reply }) = requests.pop() else {
        panic!("no show");
    };
    assert_eq!(show, args);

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
    let mut client = QueryClient::new();
    let mut search = {
        let mut out = Vec::new();
        let mut server = QueryServer::new(HELLO);
        server.drain_output(&mut out);
        client.push(&out);
        client.next_event().unwrap();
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

/// Returns the server after it read `messages`, with what it read.
fn server_after(messages: &[QueryClientMessage]) -> (QueryServer, Result<Vec<Request>, Error>) {
    let mut server = QueryServer::new(HELLO);
    let mut hello = Vec::new();
    server.drain_output(&mut hello);
    let mut bytes = Vec::new();
    for message in messages {
        write_message(&mut bytes, message).unwrap();
    }
    server.push(&bytes);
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
fn a_request_the_server_cannot_run_is_invalid_in_its_turn_and_the_next_runs() {
    let cases: Vec<Box<Edit>> = vec![
        Box::new(|search| search.order = v1::Order::Unspecified.into()),
        Box::new(|search| search.order = 99),
        Box::new(|search| search.collapse = 99),
        Box::new(|search| search.kinds = vec![v1::Kind::Unspecified.into()]),
        Box::new(|search| search.kinds = vec![99]),
        Box::new(|search| search.after = Bytes::from_static(b"not a cursor")),
        Box::new(|search| search.limit = u32::from(u16::MAX) + 1),
        Box::new(|search| {
            search.time = Some(v1::TimeRange {
                from_ms: Some(2),
                until_ms: Some(1),
            });
        }),
    ];
    for edit in cases {
        let (mut server, read) = server_after(&[raw_search(0, edit), raw_search(1, |_| {})]);
        let read = read.unwrap();
        assert!(matches!(&read[..], [Request::Search { .. }]));
        let messages = sent(&mut server);
        assert_eq!(
            messages.iter().filter_map(failure).collect::<Vec<_>>(),
            [(0, v1::failure::Reason::Invalid)]
        );
    }
}

#[test]
fn a_request_of_an_unknown_kind_is_unsupported_in_its_turn() {
    let unknown = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: None,
        })),
    };
    let (mut server, read) = server_after(&[unknown]);
    assert!(read.unwrap().is_empty());
    assert_eq!(
        sent(&mut server)
            .iter()
            .filter_map(failure)
            .collect::<Vec<_>>(),
        [(0, v1::failure::Reason::Unsupported)]
    );
}

#[test]
fn a_malformed_request_ends_the_connection() {
    let short_digest = raw_search(0, |search| {
        search.exclude_texts = vec![Bytes::from_static(b"x")];
    });
    let no_entry = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            body: Some(query_request::Body::Show(v1::ShowRequest::default())),
        })),
    };
    let repeated_id = vec![raw_search(3, |_| {}), raw_search(3, |_| {})];
    for messages in [vec![short_digest], vec![no_entry], repeated_id] {
        let (mut server, read) = server_after(&messages);
        assert!(matches!(read, Err(Error::Violation(_))), "{read:?}");
        assert_eq!(
            sent(&mut server).last().and_then(end_reason),
            Some(v1::end::Reason::Protocol)
        );
        assert!(server.is_finished());
    }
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
fn the_client_sends_nothing_before_the_hello() {
    let mut client = QueryClient::new();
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
    let Some(Request::Search { search, reply }) = requests.pop() else {
        panic!("no search");
    };
    assert_eq!(search.query, largest);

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
    let mut server = QueryServer::new(HELLO);
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let mut bytes = Vec::new();
    for message in &messages {
        write_message(&mut bytes, message).unwrap();
    }
    server.push(&bytes);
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
