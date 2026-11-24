use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::collection::vec;
use proptest::prelude::*;
use taipe_core::log::{self, Appended, Corrupt, Digest, Harness, Line};
use taipe_proto::ingest::v1::{self, IngestClientMessage, ingest_client_message, line_header};
use taipe_wire::ingest::{
    AppendFailure, AppendReply, Budget, Error, Event, Failure, IngestClient, IngestServer,
    LINE_COST, Limits, MAX_DATA, MAX_HARNESS, MAX_PATH, Reason, Request, SendError, ShapeError,
    Violation,
};
use taipe_wire::message::{MessageReader, write_message};

const LIMITS: Limits = Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 4,
};

fn unlimited() -> std::rc::Rc<Budget> {
    Budget::new(u64::MAX, Duration::from_secs(1))
}

fn head(n: u64) -> log::Head {
    log::Head {
        generation: 1,
        end: n * 10,
        seq: n,
        chain: Digest::of(&n.to_le_bytes()),
    }
}

fn whole(bytes: &[u8]) -> Line {
    Line::Whole(Bytes::copy_from_slice(bytes))
}

fn stub(prefix: &[u8], suffix: &[u8], len: u64) -> Line {
    Line::Stub {
        prefix: Bytes::copy_from_slice(prefix),
        suffix: Bytes::copy_from_slice(suffix),
        len,
        digest: Digest::of(&len.to_le_bytes()),
    }
}

fn append(lines: Vec<Line>) -> log::Append {
    log::Append::continuing(head(3), Harness::from("claude-code"), lines)
}

/// Moves every byte either side has to send to the other, until neither has
/// more, and returns what the server read and what the client received.
fn pump(client: &mut IngestClient, server: &mut IngestServer) -> (Vec<Request>, Vec<Event>) {
    let (mut requests, mut events) = (Vec::new(), Vec::new());
    loop {
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        server.push(&bytes);
        while let Some(request) = server.next_request(Instant::now()).unwrap() {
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

fn connected() -> (IngestClient, IngestServer) {
    (
        IngestClient::new(LIMITS),
        IngestServer::new(LIMITS, unlimited()),
    )
}

/// Returns the server after it read `messages`, with what it read.
fn server_after(messages: &[IngestClientMessage]) -> (IngestServer, Result<Vec<Request>, Error>) {
    let mut server = IngestServer::new(LIMITS, unlimited());
    let mut bytes = Vec::new();
    for message in messages {
        write_message(&mut bytes, message).unwrap();
    }
    server.push(&bytes);
    let mut requests = Vec::new();
    loop {
        match server.next_request(Instant::now()) {
            Ok(Some(request)) => requests.push(request),
            Ok(None) => return (server, Ok(requests)),
            Err(error) => return (server, Err(error)),
        }
    }
}

fn sent(server: &mut IngestServer) -> Vec<v1::IngestServerMessage> {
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

fn end_reason(message: &v1::IngestServerMessage) -> Option<v1::end::Reason> {
    match &message.body {
        Some(v1::ingest_server_message::Body::End(end)) => end.reason().into(),
        _ => None,
    }
}

fn request(id: u64, body: Option<v1::ingest_request::Body>) -> IngestClientMessage {
    IngestClientMessage {
        body: Some(ingest_client_message::Body::Request(v1::IngestRequest {
            id,
            body,
        })),
    }
}

fn head_request(id: u64) -> IngestClientMessage {
    request(
        id,
        Some(v1::ingest_request::Body::Head(v1::HeadRequest {
            path: Bytes::from_static(b"/a"),
        })),
    )
}

fn append_request(id: u64, lines: Vec<line_header::Kind>) -> IngestClientMessage {
    let chain = Bytes::copy_from_slice(Digest::EMPTY_CHAIN.as_bytes());
    request(
        id,
        Some(v1::ingest_request::Body::Append(v1::AppendRequest {
            path: Bytes::from_static(b"/a"),
            harness: "claude-code".into(),
            generation: 0,
            start: 0,
            before: chain.clone(),
            after: chain,
            lines: lines
                .into_iter()
                .map(|kind| v1::LineHeader { kind: Some(kind) })
                .collect(),
        })),
    )
}

fn data(bytes: &[u8]) -> IngestClientMessage {
    IngestClientMessage {
        body: Some(ingest_client_message::Body::Data(v1::AppendData {
            data: Bytes::copy_from_slice(bytes),
        })),
    }
}

fn end() -> IngestClientMessage {
    IngestClientMessage {
        body: Some(ingest_client_message::Body::End(v1::End {
            reason: v1::end::Reason::Done.into(),
            retry_after_ms: 0,
        })),
    }
}

fn violation(result: Result<Vec<Request>, Error>) -> Violation {
    match result {
        Err(Error::Violation(violation)) => violation,
        other => panic!("not a violation: {other:?}"),
    }
}

fn ended_with_protocol(server: &mut IngestServer) {
    let messages = sent(server);
    assert_eq!(
        messages.last().and_then(end_reason),
        Some(v1::end::Reason::Protocol)
    );
    assert!(server.is_finished());
}

#[test]
fn an_append_arrives_as_sent_with_its_path_bytes() {
    let (mut client, mut server) = connected();
    let path = Path::new(OsStr::from_bytes(b"/logs/\xff.jsonl"));
    let sent = append(vec![
        whole(b"{}\n"),
        stub(b"{\"a\":", b"}\n", 5_000_000),
        whole(&vec![b'x'; 3 * MAX_DATA + 17]),
    ]);
    let id = client.append(path, &sent).unwrap();

    let (mut requests, events) = pump(&mut client, &mut server);
    assert_eq!(events, []);
    let Some(Request::Append {
        path: got,
        append: received,
        reply,
    }) = requests.pop()
    else {
        panic!("no append");
    };
    assert_eq!(got, path);
    assert_eq!(received, sent);

    server.answer_append(reply, Ok(Appended::Committed(head(4))));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::Append {
            id,
            answer: Ok(Appended::Committed(head(4)))
        }]
    );
}

#[test]
fn answers_leave_in_the_order_of_their_requests() {
    let (mut client, mut server) = connected();
    let first = client.head(Path::new("/a")).unwrap();
    let second = client
        .append(Path::new("/b"), &append(vec![whole(b"x\n")]))
        .unwrap();
    let third = client.head(Path::new("/c")).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [
        Request::Head { reply: r1, .. },
        Request::Append { reply: r2, .. },
        Request::Head { reply: r3, .. },
    ] = <[Request; 3]>::try_from(requests).unwrap()
    else {
        panic!("not head, append, head");
    };

    let corrupt = Corrupt {
        claimed: Digest::of(b"claimed"),
        computed: Digest::of(b"computed"),
    };
    server.answer_head(r3, Err(Failure::Unavailable));
    server.answer_append(r2, Err(AppendFailure::Corrupt(corrupt)));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(events, []);

    server.answer_head(r1, Ok(None));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [
            Event::Head {
                id: first,
                answer: Ok(None)
            },
            Event::Append {
                id: second,
                answer: Err(AppendFailure::Corrupt(corrupt))
            },
            Event::Head {
                id: third,
                answer: Err(Failure::Unavailable)
            },
        ]
    );
}

#[test]
fn an_append_spanning_messages_is_kept_in_one_buffer_of_its_size() {
    let (mut client, mut server) = connected();
    let sent = append(vec![
        whole(&vec![b'a'; MAX_DATA + 5]),
        stub(b"pre", b"suf", 5_000_000),
        whole(&vec![b'b'; MAX_DATA]),
    ]);
    client.append(Path::new("/a"), &sent).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Append { append, .. }) = requests.pop() else {
        panic!("no append");
    };
    let slices: Vec<&Bytes> = append
        .lines
        .iter()
        .flat_map(|line| match line {
            Line::Whole(bytes) => vec![bytes],
            Line::Stub { prefix, suffix, .. } => vec![prefix, suffix],
        })
        .collect();
    for pair in slices.windows(2) {
        assert_eq!(pair[0].as_ptr_range().end, pair[1].as_ptr());
    }
}

#[test]
fn the_server_reads_no_request_past_the_cap_until_it_answers_one() {
    let (mut client, mut server) = connected();
    for _ in 0..LIMITS.max_in_flight {
        client.head(Path::new("/a")).unwrap();
    }
    assert!(matches!(
        client.head(Path::new("/a")),
        Err(SendError::NotReady)
    ));

    let mut extra = Vec::new();
    write_message(&mut extra, &head_request(100)).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    server.push(&bytes);
    server.push(&extra);
    let mut replies = Vec::new();
    while let Some(Request::Head { reply, .. }) = server.next_request(Instant::now()).unwrap() {
        replies.push(reply);
    }
    assert_eq!(replies.len(), LIMITS.max_in_flight as usize);
    assert!(!server.wants_input());

    server.answer_head(replies.remove(0), Ok(None));
    assert!(server.wants_input());
    assert!(matches!(
        server.next_request(Instant::now()).unwrap(),
        Some(Request::Head { .. })
    ));
    assert!(server.next_request(Instant::now()).unwrap().is_none());
}

#[test]
fn a_finished_client_gets_its_answers_then_the_end() {
    let (mut client, mut server) = connected();
    let id = client.head(Path::new("/a")).unwrap();
    client.finish();
    let (requests, _) = pump(&mut client, &mut server);
    assert!(!server.is_finished());
    assert!(!client.can_send());

    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests).unwrap() else {
        panic!("not a head");
    };
    server.answer_head(reply, Ok(Some(head(1))));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [
            Event::Head {
                id,
                answer: Ok(Some(head(1)))
            },
            Event::End(Reason::Done)
        ]
    );
    assert!(server.is_finished());
    server.eof().unwrap();
    client.eof().unwrap();
}

#[test]
fn closing_drops_an_append_still_arriving_and_answers_the_rest() {
    let (mut server, requests) = server_after(&[
        head_request(0),
        append_request(1, vec![line_header::Kind::Whole(10)]),
        data(b"12345"),
    ]);
    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests.unwrap()).unwrap() else {
        panic!("not a head");
    };
    server.close(Reason::Fenced);
    assert!(!server.is_finished());
    server.answer_head(reply, Ok(None));
    let messages = sent(&mut server);
    assert_eq!(messages.len(), 2);
    assert_eq!(end_reason(&messages[1]), Some(v1::end::Reason::Fenced));
    assert!(server.is_finished());
}

#[test]
fn a_request_of_an_unknown_kind_is_unsupported_in_its_turn() {
    let (mut server, requests) = server_after(&[head_request(0), request(1, None)]);
    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests.unwrap()).unwrap() else {
        panic!("not a head");
    };
    assert_eq!(sent(&mut server), []);
    server.answer_head(reply, Ok(None));
    let messages = sent(&mut server);
    let Some(v1::ingest_server_message::Body::Response(response)) = &messages[1].body else {
        panic!("not a response");
    };
    assert_eq!(response.id, 1);
    assert!(matches!(
        &response.body,
        Some(v1::ingest_response::Body::Failure(failure))
            if failure.reason() == v1::failure::Reason::Unsupported
    ));
}

#[test]
fn ids_must_increase() {
    let (mut server, result) = server_after(&[head_request(5), head_request(5)]);
    assert!(matches!(
        violation(result),
        Violation::IdNotIncreasing { id: 5, last: 5 }
    ));
    ended_with_protocol(&mut server);
}

#[test]
fn an_append_of_the_wrong_shape_is_refused_from_its_header() {
    let ceiling = LIMITS.line_ceiling;
    let stub = |prefix, suffix, len| {
        line_header::Kind::Stub(v1::StubHeader {
            prefix,
            suffix,
            len,
            digest: Bytes::copy_from_slice(&[0; 32]),
        })
    };
    for (lines, expected) in [
        (
            vec![line_header::Kind::Whole(ceiling + 1)],
            ShapeError::LineTooLong { len: ceiling + 1 },
        ),
        (
            vec![stub(5, 5, 10)],
            ShapeError::StubTooLarge { kept: 10, len: 10 },
        ),
        (
            vec![stub(ceiling, 1, u64::MAX)],
            ShapeError::StubTooLarge {
                kept: ceiling + 1,
                len: u64::MAX,
            },
        ),
        (
            vec![
                line_header::Kind::Whole(ceiling),
                line_header::Kind::Whole(1),
            ],
            ShapeError::AppendTooLarge,
        ),
        (vec![line_header::Kind::Whole(0)], ShapeError::EmptyLine),
        (
            vec![line_header::Kind::Whole(1); 4081],
            ShapeError::AppendTooLarge,
        ),
    ] {
        let (mut server, result) = server_after(&[append_request(0, lines)]);
        assert!(matches!(violation(result), Violation::Shape(shape) if shape == expected));
        ended_with_protocol(&mut server);
    }
}

#[test]
fn data_must_match_its_append() {
    let one_line = || append_request(0, vec![line_header::Kind::Whole(3)]);
    for (messages, expected) in [
        (vec![data(b"abc")], "UnexpectedData"),
        (vec![one_line(), data(b"abcd")], "DataOverrun"),
        (
            vec![one_line(), data(b"ab"), head_request(1)],
            "DataExpected",
        ),
        (vec![one_line(), end()], "DataExpected"),
    ] {
        let (mut server, result) = server_after(&messages);
        let violation = violation(result);
        assert!(
            format!("{violation:?}").starts_with(expected),
            "{violation:?}"
        );
        ended_with_protocol(&mut server);
    }
}

#[test]
fn a_path_or_harness_past_its_cap_is_refused() {
    let long_path = Bytes::from(vec![b'p'; MAX_PATH + 1]);
    let with_path = |mut message: IngestClientMessage| {
        if let Some(ingest_client_message::Body::Request(request)) = &mut message.body {
            match &mut request.body {
                Some(v1::ingest_request::Body::Head(head)) => head.path = long_path.clone(),
                Some(v1::ingest_request::Body::Append(append)) => append.path = long_path.clone(),
                None => {}
            }
        }
        message
    };
    let mut long_harness = append_request(0, vec![line_header::Kind::Whole(1)]);
    if let Some(ingest_client_message::Body::Request(v1::IngestRequest {
        body: Some(v1::ingest_request::Body::Append(append)),
        ..
    })) = &mut long_harness.body
    {
        append.harness = "h".repeat(MAX_HARNESS + 1);
    }
    for (message, expected) in [
        (with_path(head_request(0)), "PathTooLong"),
        (
            with_path(append_request(0, vec![line_header::Kind::Whole(1)])),
            "PathTooLong",
        ),
        (long_harness, "HarnessTooLong"),
    ] {
        let (mut server, result) = server_after(&[message]);
        let violation = violation(result);
        assert!(
            format!("{violation:?}").starts_with(expected),
            "{violation:?}"
        );
        ended_with_protocol(&mut server);
    }
}

#[test]
fn the_client_refuses_a_path_or_harness_past_its_cap() {
    let (mut client, _server) = connected();
    let long = PathBuf::from("p".repeat(MAX_PATH + 1));
    assert!(matches!(client.head(&long), Err(SendError::PathTooLong)));
    assert!(matches!(
        client.append(&long, &append(vec![whole(b"{}\n")])),
        Err(SendError::PathTooLong)
    ));
    let mut long_harness = append(vec![whole(b"{}\n")]);
    long_harness.harness = Harness("h".repeat(MAX_HARNESS + 1));
    assert!(matches!(
        client.append(Path::new("/a"), &long_harness),
        Err(SendError::HarnessTooLong)
    ));
    let mut out = Vec::new();
    client.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn a_message_without_a_body_is_refused() {
    let (mut server, result) = server_after(&[IngestClientMessage { body: None }]);
    assert!(matches!(violation(result), Violation::UnknownBody));
    ended_with_protocol(&mut server);
}

#[test]
fn a_stream_without_an_end_is_truncated() {
    let (mut client, mut server) = connected();
    client.head(Path::new("/a")).unwrap();
    pump(&mut client, &mut server);
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert!(matches!(client.eof(), Err(Error::Truncated)));
}

#[test]
fn the_server_sends_nothing_before_the_first_request() {
    let mut server = IngestServer::new(LIMITS, unlimited());
    assert!(server.next_request(Instant::now()).unwrap().is_none());
    let mut out = Vec::new();
    server.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn a_server_closed_before_any_request_sends_only_its_end() {
    let (mut client, mut server) = connected();
    server.close(Reason::Busy { retry_after_ms: 7 });
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::End(Reason::Busy { retry_after_ms: 7 })]
    );
}

#[test]
fn the_client_sends_no_more_requests_at_once_than_its_limits_allow() {
    let mut client = IngestClient::new(Limits {
        line_ceiling: LIMITS.line_ceiling,
        max_in_flight: 1,
    });
    client.head(Path::new("/a")).unwrap();
    assert!(!client.can_send());
    assert!(matches!(
        client.head(Path::new("/a")),
        Err(SendError::NotReady)
    ));
    assert!(matches!(
        client.append(Path::new("/a"), &append(vec![])),
        Err(SendError::NotReady)
    ));
}

#[test]
fn the_client_refuses_an_append_over_the_ceiling() {
    let (mut client, _server) = connected();
    let len = usize::try_from(LIMITS.line_ceiling).unwrap() + 1;
    let too_long = append(vec![whole(&vec![0; len])]);
    assert!(matches!(
        client.append(Path::new("/a"), &too_long),
        Err(SendError::Shape(ShapeError::LineTooLong { .. }))
    ));
    let mut out = Vec::new();
    client.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn the_client_refuses_a_response_out_of_turn() {
    let (mut client, mut server) = connected();
    client.head(Path::new("/a")).unwrap();
    client.head(Path::new("/b")).unwrap();
    pump(&mut client, &mut server);
    let mut back = Vec::new();
    write_message(
        &mut back,
        &v1::IngestServerMessage {
            body: Some(v1::ingest_server_message::Body::Response(
                v1::IngestResponse {
                    id: 1,
                    body: Some(v1::ingest_response::Body::Head(v1::HeadResponse {
                        head: None,
                    })),
                },
            )),
        },
    )
    .unwrap();
    client.push(&back);
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::Unsolicited { id: 1 }))
    ));
}

#[test]
fn the_client_refuses_a_response_before_any_request() {
    let mut client = IngestClient::new(LIMITS);
    let mut bytes = Vec::new();
    write_message(
        &mut bytes,
        &v1::IngestServerMessage {
            body: Some(v1::ingest_server_message::Body::Response(
                v1::IngestResponse {
                    id: 0,
                    body: Some(v1::ingest_response::Body::Head(v1::HeadResponse {
                        head: None,
                    })),
                },
            )),
        },
    )
    .unwrap();
    client.push(&bytes);
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::Unsolicited { id: 0 }))
    ));
}

fn line() -> impl Strategy<Value = Line> {
    prop_oneof![
        vec(any::<u8>(), 0..3 * MAX_DATA).prop_map(|bytes| Line::Whole(bytes.into())),
        (
            vec(any::<u8>(), 0..2000),
            vec(any::<u8>(), 0..2000),
            any::<u32>()
        )
            .prop_map(|(prefix, suffix, extra)| {
                let len = (prefix.len() + suffix.len()) as u64 + 1 + u64::from(extra);
                Line::Stub {
                    prefix: prefix.into(),
                    suffix: suffix.into(),
                    len,
                    digest: Digest::of(&len.to_le_bytes()),
                }
            }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn appends_arrive_as_sent_whatever_the_stream_is_cut_into(
        appends in vec(vec(line(), 0..4), 1..4),
        cuts in vec(any::<prop::sample::Index>(), 0..20),
    ) {
        let (mut client, mut server) = connected();
        let mut sent = Vec::new();
        for (i, lines) in appends.into_iter().enumerate() {
            let append = append(lines);
            let path = PathBuf::from(format!("/{i}"));
            client.append(&path, &append).unwrap();
            sent.push((path, append));
        }
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        let mut cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
        cuts.push(0);
        cuts.push(bytes.len());
        cuts.sort_unstable();

        let mut received = Vec::new();
        for pair in cuts.windows(2) {
            server.push(&bytes[pair[0]..pair[1]]);
            while let Some(request) = server.next_request(Instant::now()).unwrap() {
                let Request::Append { path, append, .. } = request else {
                    panic!("not an append");
                };
                received.push((path, append));
            }
        }
        prop_assert_eq!(received, sent);
    }
}

#[test]
fn each_line_counts_what_holding_it_costs_against_the_ceiling() {
    let (mut client, _server) = connected();
    let fits = append(vec![whole(b"\n"); 4080]);
    client.append(Path::new("/a"), &fits).unwrap();
    let past = append(vec![whole(b"\n"); 4081]);
    assert!(matches!(
        client.append(Path::new("/a"), &past),
        Err(SendError::Shape(ShapeError::AppendTooLarge))
    ));
}

#[test]
fn the_client_is_done_after_a_message_it_cannot_decode() {
    let (mut client, _server) = connected();
    client.push(&[0x01, 0x00]);
    assert!(matches!(client.next_event(), Err(Error::Message(_))));
    assert!(client.is_ended());
    let mut later = Vec::new();
    write_message(
        &mut later,
        &v1::IngestServerMessage {
            body: Some(v1::ingest_server_message::Body::End(v1::End {
                reason: v1::end::Reason::Done.into(),
                retry_after_ms: 0,
            })),
        },
    )
    .unwrap();
    client.push(&later);
    assert_eq!(client.next_event().unwrap(), None);
}

fn budget(bytes: u64) -> std::rc::Rc<Budget> {
    Budget::new(bytes, Duration::from_secs(1))
}

fn sharing(budget: &std::rc::Rc<Budget>) -> IngestServer {
    IngestServer::new(LIMITS, std::rc::Rc::clone(budget))
}

fn one_line_append(id: u64, line: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let len = u64::try_from(line.len()).unwrap();
    write_message(
        &mut bytes,
        &append_request(id, vec![line_header::Kind::Whole(len)]),
    )
    .unwrap();
    write_message(&mut bytes, &data(line)).unwrap();
    bytes
}

fn busy_ms(message: &v1::IngestServerMessage) -> Option<u32> {
    match &message.body {
        Some(v1::ingest_server_message::Body::Response(v1::IngestResponse {
            body: Some(v1::ingest_response::Body::Failure(failure)),
            ..
        })) if failure.reason() == v1::failure::Reason::Busy => Some(failure.retry_after_ms),
        _ => None,
    }
}

#[test]
fn a_request_past_the_budget_is_refused_until_its_wait_has_passed() {
    let cost = 3 + 256;
    let budget = budget(cost);
    let mut other = sharing(&budget);
    let mut server = sharing(&budget);
    let start = Instant::now();
    other.push(&one_line_append(0, b"ab\n"));
    let Some(Request::Append { reply, .. }) = other.next_request(start).unwrap() else {
        panic!("the other connection's append is taken");
    };
    assert_eq!(budget.used(), cost);

    let mut bytes = one_line_append(1, b"cd\n");
    write_message(&mut bytes, &head_request(2)).unwrap();
    server.push(&bytes);
    assert!(server.next_request(start).unwrap().is_none());
    other.answer_append(reply, Ok(Appended::Committed(head(1))));
    assert_eq!(budget.used(), 0);
    let answers = sent(&mut server);
    let waits: Vec<u32> = answers.iter().filter_map(busy_ms).collect();
    assert_eq!(
        waits.len(),
        2,
        "the append and the head behind it are refused"
    );
    assert!(waits.iter().all(|&wait| (500..1500).contains(&wait)));
    assert_eq!(waits[0], waits[1]);

    let mut retry = Vec::new();
    write_message(&mut retry, &head_request(3)).unwrap();
    server.push(&retry);
    let within = start + Duration::from_millis(u64::from(waits[0]) - 1);
    assert!(server.next_request(within).unwrap().is_none());
    assert_eq!(sent(&mut server).iter().filter_map(busy_ms).count(), 1);

    let mut later = Vec::new();
    write_message(&mut later, &head_request(4)).unwrap();
    server.push(&later);
    let after = start + Duration::from_millis(u64::from(waits[0]));
    assert!(matches!(
        server.next_request(after).unwrap(),
        Some(Request::Head { .. })
    ));
}

const CEILING: u64 = 8 << 10;
const BUDGETED: Limits = Limits {
    line_ceiling: CEILING,
    max_in_flight: 32,
};

fn budgeted(budget: &std::rc::Rc<Budget>) -> IngestServer {
    IngestServer::new(BUDGETED, std::rc::Rc::clone(budget))
}

/// Returns appends `ids` that each cost the whole ceiling.
fn full_appends(ids: std::ops::Range<u64>) -> Vec<u8> {
    let line = vec![b'x'; usize::try_from(CEILING - LINE_COST).unwrap()];
    ids.flat_map(|id| one_line_append(id, &line)).collect()
}

fn read_all(server: &mut IngestServer) -> Vec<AppendReply> {
    let mut replies = Vec::new();
    while let Some(request) = server.next_request(Instant::now()).unwrap() {
        let Request::Append { reply, .. } = request else {
            panic!("not an append");
        };
        replies.push(reply);
    }
    replies
}

fn refused(server: &mut IngestServer) -> usize {
    sent(server).iter().filter_map(busy_ms).count()
}

#[test]
fn a_connections_part_of_the_budget_shrinks_as_others_hold_some() {
    let budget = budget(16 * CEILING);
    let mut first = budgeted(&budget);
    first.push(&full_appends(0..32));
    let mut held = read_all(&mut first);
    assert_eq!(held.len(), 8, "alone, a connection's part is half");
    assert!(!first.wants_input());

    let mut second = budgeted(&budget);
    second.push(&full_appends(0..1));
    let second_held = read_all(&mut second);
    assert_eq!(second_held.len(), 1, "one holding none is read");
    assert_eq!(budget.holders(), 2);

    for reply in held.drain(..2) {
        first.answer_append(reply, Ok(Appended::Committed(head(1))));
    }
    assert!(
        read_all(&mut first).is_empty(),
        "beside another, its part is a third"
    );
    first.answer_append(held.remove(0), Ok(Appended::Committed(head(1))));
    assert_eq!(read_all(&mut first).len(), 1);
    assert_eq!(refused(&mut first) + refused(&mut second), 0);
}

#[test]
fn an_empty_append_leaves_no_holder_behind() {
    let budget = budget(16 * CEILING);
    let mut server = budgeted(&budget);
    let mut bytes = Vec::new();
    write_message(&mut bytes, &append_request(0, Vec::new())).unwrap();
    bytes.extend(full_appends(1..2));
    server.push(&bytes);
    let replies = read_all(&mut server);
    assert_eq!(replies.len(), 2);
    for reply in replies {
        server.answer_append(reply, Ok(Appended::Committed(head(1))));
    }
    assert_eq!((budget.used(), budget.holders()), (0, 0));
}

#[test]
fn a_live_line_finds_room_however_many_connections_backfill() {
    let budget = budget(64 * CEILING);
    let mut backfills = Vec::from_fn(20, |_| {
        let mut server = budgeted(&budget);
        server.push(&full_appends(0..32));
        server
    });
    let mut held = Vec::new();
    loop {
        let read: Vec<AppendReply> = backfills
            .iter_mut()
            .filter_map(
                |server| match server.next_request(Instant::now()).unwrap() {
                    Some(Request::Append { reply, .. }) => Some(reply),
                    _ => None,
                },
            )
            .collect();
        if read.is_empty() {
            break;
        }
        held.extend(read);
    }
    assert!(held.len() > 20, "backfills read past their first requests");
    let mut live = budgeted(&budget);
    live.push(&one_line_append(0, b"live\n"));
    assert_eq!(read_all(&mut live).len(), 1);
    assert_eq!(refused(&mut live), 0);
    let busy: usize = backfills.iter_mut().map(refused).sum();
    assert_eq!(busy, 0, "backfills hold back rather than get refused");
    drop(held);
}

#[test]
fn a_refusal_and_an_end_reach_the_collector_with_their_wait() {
    let (mut client, mut server) = connected();
    let id = client.head(Path::new("/a")).unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests).unwrap() else {
        panic!("not a head");
    };
    let busy = Failure::Busy {
        retry_after_ms: 1234,
    };
    server.answer_head(reply, Err(busy));
    server.close(Reason::Busy {
        retry_after_ms: 4321,
    });
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [
            Event::Head {
                id,
                answer: Err(busy)
            },
            Event::End(Reason::Busy {
                retry_after_ms: 4321
            })
        ]
    );
}
