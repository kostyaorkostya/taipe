use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use bytes::Bytes;
use proptest::collection::vec;
use proptest::prelude::*;
use taipe_core::log::stub::{Cuts, ProofError, Prover, Stub};
use taipe_core::log::{self, Appended, Corrupt, Digest, Harness, IdentityId, Line, TopicId};
use taipe_proto::ingest::v1::{self, IngestClientMessage, ingest_client_message, line_header};
use taipe_wire::auth::{
    Authenticated, Authorized, CheckError, ConnectionId, Forwarded, Method, Rejection, ResponseKey,
    Sent, WorkerKeys,
};
use taipe_wire::ingest::{
    self as wire, Answer, AppendFailure, Budget, Error, Event, Failure, IngestClient, IngestServer,
    LINE_COST, Limits, MAX_DATA, MAX_HARNESS, MAX_PATH, Reason, Reply, Request, SendError,
    ShapeError, Violation,
};
use taipe_wire::message::{MessageReader, write_message};
use taipe_wire::noise::HASH_LEN;

mod support;

use support::{
    CONNECTION, connection_keys, request_key, response_key, root, voucher_key, worker_keys,
};

const LIMITS: Limits = Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 4,
};

/// What answers one request as its worker does: its reply, and the id and
/// hash its answer's MAC covers.
struct Answering {
    reply: Reply,
    id: u64,
    hash: [u8; HASH_LEN],
}

fn answering(request: Request) -> Answering {
    let (id, hash) = (request.sent().id, request.sent().hash);
    let (Request::Head { reply, .. } | Request::Append { reply, .. }) = request;
    Answering { reply, id, hash }
}

impl Answering {
    /// Returns `answer` as the worker MACs it for this request.
    fn authenticated(&self, answer: Answer) -> Authenticated {
        answer.authenticate(&response_key(), self.id, &self.hash)
    }

    /// Answers the request on `server` with `answer`, as the worker MACs it.
    fn give(self, server: &mut IngestServer, answer: Answer) {
        let answer = self.authenticated(answer);
        server.answer(self.reply, answer);
    }
}

/// Returns `sent` as its front forwards it, under a voucher for it as the
/// ACL server issues one.
fn forwarded(sent: &Sent) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TopicId([6; 16]),
        named: false,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    Forwarded::new(voucher, sent.clone())
}

/// Returns the path and the append the append `request` carries, as its
/// worker reads them.
fn append_of(request: &Request) -> (Bytes, log::Append) {
    let keys = WorkerKeys::new(voucher_key(), root());
    wire::open_append(&keys, &forwarded(request.sent()), 0, LIMITS.line_ceiling).unwrap()
}

/// Stands for the `Mac` of the request before it, in what [`signed`]
/// writes.
fn mac() -> IngestClientMessage {
    IngestClientMessage {
        body: Some(ingest_client_message::Body::Mac(v1::Mac {
            tag: Bytes::new(),
        })),
    }
}

/// Writes `messages` as a client does, each [`mac`] as the `Mac` of the
/// messages since the request before it.
fn signed(messages: &[IngestClientMessage]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut open = (0, 0, Method::Head);
    for message in messages {
        match &message.body {
            Some(ingest_client_message::Body::Mac(v1::Mac { tag })) if tag.is_empty() => {
                let (start, id, method) = open;
                let hash = blake3::hash(&bytes[start..]);
                let tag = request_key().mac(method, id, hash.as_bytes());
                let mac = IngestClientMessage {
                    body: Some(ingest_client_message::Body::Mac(v1::Mac {
                        tag: Bytes::copy_from_slice(&tag),
                    })),
                };
                write_message(&mut bytes, &mac).unwrap();
                continue;
            }
            Some(ingest_client_message::Body::Request(request)) => {
                let method = match request.body {
                    Some(v1::ingest_request::Body::Append(_)) => Method::Append,
                    _ => Method::Head,
                };
                open = (bytes.len(), request.id, method);
            }
            _ => {}
        }
        write_message(&mut bytes, message).unwrap();
    }
    bytes
}

fn unlimited() -> std::rc::Rc<Budget> {
    Budget::new(
        u64::MAX,
        Duration::from_secs(1),
        std::rc::Rc::new(taipe_wire::OsRandom),
    )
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

/// Returns a line of `len` bytes, no two chunks of it alike.
fn long_line(len: u64, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|at| (at.wrapping_mul(0x9e37_79b9) >> 13).to_le_bytes()[0] ^ seed)
        .collect()
}

/// Returns the stub of a line of `len` bytes, keeping the first `prefix`
/// chunks and from `back` chunks before the last one's start on.
fn stub(len: u64, prefix: u64, back: u64) -> Line {
    let line = long_line(len, 0);
    let at = ((len - 1) / 1024 - back) * 1024;
    Line::Stub(Stub::of(&line, prefix * 1024, len - at).unwrap())
}

fn append(lines: Vec<Line>) -> log::Append {
    log::Append::continuing(head(3), Harness::from("claude-code-cli"), lines)
}

/// Moves every byte either side has to send to the other, until neither has
/// more, and returns what the server read and what the client received.
fn pump(client: &mut IngestClient, server: &mut IngestServer) -> (Vec<Request>, Vec<Event>) {
    let (mut requests, mut events) = (Vec::new(), Vec::new());
    loop {
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        server.push(&bytes);
        while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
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
        IngestClient::new(LIMITS, connection_keys()),
        IngestServer::new(LIMITS, unlimited()),
    )
}

/// Returns the server after it read `messages`, as [`signed`] writes them,
/// with what it read.
fn server_after(messages: &[IngestClientMessage]) -> (IngestServer, Result<Vec<Request>, Error>) {
    server_after_bytes(&signed(messages))
}

/// Returns the server after it read `bytes`, with what it read.
fn server_after_bytes(bytes: &[u8]) -> (IngestServer, Result<Vec<Request>, Error>) {
    let mut server = IngestServer::new(LIMITS, unlimited());
    server.push(bytes);
    let mut requests = Vec::new();
    loop {
        match server.next_request(SystemClock.now()) {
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
            harness: "claude-code-cli".into(),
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
            fencing_hello_ns: 0,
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
    let path = &b"/logs/\xff.jsonl"[..];
    let sent = append(vec![
        whole(b"{}\n"),
        stub(2 << 20, 3, 2),
        whole(&vec![b'x'; 3 * MAX_DATA + 17]),
    ]);
    let id = client.append(path, &sent).unwrap();

    let (mut requests, events) = pump(&mut client, &mut server);
    assert_eq!(events, []);
    let request = requests.pop().unwrap();
    assert_eq!(append_of(&request), (Bytes::from_static(path), sent));
    let Request::Append { path: got, .. } = &request else {
        panic!("no append");
    };
    assert_eq!(got, path);

    answering(request).give(&mut server, Answer::Appended(Appended::Committed(head(4))));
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
    let first = client.head(b"/a").unwrap();
    let second = client.append(b"/b", &append(vec![whole(b"x\n")])).unwrap();
    let third = client.head(b"/c").unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [
        r1 @ Request::Head { .. },
        r2 @ Request::Append { .. },
        r3 @ Request::Head { .. },
    ] = <[Request; 3]>::try_from(requests).unwrap()
    else {
        panic!("not head, append, head");
    };

    let corrupt = Corrupt {
        claimed: Digest::of(b"claimed"),
        computed: Digest::of(b"computed"),
    };
    server.unavailable(answering(r3).reply);
    answering(r2).give(&mut server, Answer::Corrupt(corrupt));
    let (_, events) = pump(&mut client, &mut server);
    assert_eq!(events, []);

    answering(r1).give(&mut server, Answer::Head(None));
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
fn an_append_spanning_messages_is_read_back_into_one_buffer() {
    let (mut client, mut server) = connected();
    let sent = append(vec![
        whole(&vec![b'a'; MAX_DATA + 5]),
        stub(2 << 20, 1, 0),
        whole(&vec![b'b'; MAX_DATA]),
    ]);
    client.append(b"/a", &sent).unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let (_, append) = append_of(&requests.pop().unwrap());
    let slices: Vec<&Bytes> = append
        .lines
        .iter()
        .flat_map(|line| match line {
            Line::Whole(bytes) => vec![bytes],
            Line::Stub(stub) => vec![stub.prefix(), stub.suffix(), stub.chaining_values()],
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
        client.head(b"/a").unwrap();
    }
    assert!(matches!(client.head(b"/a"), Err(SendError::NotReady)));

    let extra = signed(&[head_request(100), mac()]);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    server.push(&bytes);
    server.push(&extra);
    let mut replies = Vec::new();
    while let Some(Request::Head { reply, .. }) = server.next_request(SystemClock.now()).unwrap() {
        replies.push(reply);
    }
    assert_eq!(replies.len(), LIMITS.max_in_flight as usize);
    assert!(!server.wants_input());

    server.unavailable(replies.remove(0));
    assert!(server.wants_input());
    assert!(matches!(
        server.next_request(SystemClock.now()).unwrap(),
        Some(Request::Head { .. })
    ));
    assert!(server.next_request(SystemClock.now()).unwrap().is_none());
}

#[test]
fn a_finished_client_gets_its_answers_then_the_end() {
    let (mut client, mut server) = connected();
    let id = client.head(b"/a").unwrap();
    client.finish();
    let (requests, _) = pump(&mut client, &mut server);
    assert!(!server.is_finished());
    assert!(!client.can_send());

    let [request @ Request::Head { .. }] = <[Request; 1]>::try_from(requests).unwrap() else {
        panic!("not a head");
    };
    answering(request).give(&mut server, Answer::Head(Some(head(1))));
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
fn closing_drops_a_request_whose_mac_is_still_to_arrive_and_answers_the_rest() {
    let (mut server, requests) = server_after(&[
        head_request(0),
        mac(),
        append_request(1, vec![line_header::Kind::Whole(10)]),
        data(b"0123456789"),
    ]);
    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests.unwrap()).unwrap() else {
        panic!("not a head");
    };
    server.close(Reason::Shutdown);
    assert!(!server.is_finished());
    server.unavailable(reply);
    let messages = sent(&mut server);
    assert_eq!(messages.len(), 2);
    assert_eq!(end_reason(&messages[1]), Some(v1::end::Reason::Shutdown));
    assert!(server.is_finished());
}

#[test]
fn a_request_of_an_unknown_kind_is_unsupported_in_its_turn_after_its_mac() {
    let (mut server, requests) = server_after(&[
        head_request(0),
        mac(),
        request(1, None),
        mac(),
        head_request(2),
    ]);
    let [Request::Head { reply, .. }] = <[Request; 1]>::try_from(requests.unwrap()).unwrap() else {
        panic!("not a head");
    };
    assert_eq!(sent(&mut server), []);
    server.unavailable(reply);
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
    let (mut server, result) = server_after(&[head_request(5), mac(), head_request(5), mac()]);
    assert!(matches!(
        violation(result),
        Violation::IdNotIncreasing { id: 5, last: 5 }
    ));
    ended_with_protocol(&mut server);
}

#[test]
fn an_append_of_the_wrong_shape_is_refused_from_its_header() {
    let ceiling = LIMITS.line_ceiling;
    let stub = |len, prefix, suffix| {
        line_header::Kind::Stub(v1::StubHeader {
            prefix,
            suffix,
            len,
        })
    };
    let fits_whole = ceiling - LINE_COST;
    let too_much = Cuts::new(u64::MAX, ceiling, 1023).unwrap();
    let at_the_ceiling =
        Cuts::new((1 << 30) + (512 << 10) - 352, 512 << 10, (512 << 10) - 352).unwrap();
    assert_eq!(at_the_ceiling.data_len(), ceiling);
    for (lines, expected) in [
        (
            vec![line_header::Kind::Whole(ceiling + 1)],
            ShapeError::LineTooLong { len: ceiling + 1 },
        ),
        (
            vec![stub(u64::MAX, 0, 1023)],
            ShapeError::Stub(ProofError::NoPrefix),
        ),
        (
            vec![stub(u64::MAX - 1023, 1024, 0)],
            ShapeError::Stub(ProofError::NoSuffix),
        ),
        (
            vec![stub(u64::MAX, 1000, 1023)],
            ShapeError::Stub(ProofError::Unaligned {
                prefix: 1000,
                at: u64::MAX - 1023,
            }),
        ),
        (
            vec![stub(u64::MAX, 1024, 1024)],
            ShapeError::Stub(ProofError::Unaligned {
                prefix: 1024,
                at: u64::MAX - 1024,
            }),
        ),
        (
            vec![stub(10, 5, 5)],
            ShapeError::Stub(ProofError::NoMiddle {
                prefix: 5,
                suffix: 5,
                len: 10,
            }),
        ),
        (
            vec![stub(fits_whole, 1024, fits_whole % 1024)],
            ShapeError::StubFitsWhole { len: fits_whole },
        ),
        (
            vec![stub(u64::MAX, ceiling, 1023)],
            ShapeError::StubTooLarge {
                data: too_much.data_len(),
            },
        ),
        (
            vec![
                line_header::Kind::Whole(ceiling),
                line_header::Kind::Whole(1),
            ],
            ShapeError::AppendTooLarge,
        ),
        (
            vec![stub(
                at_the_ceiling.line_len(),
                512 << 10,
                at_the_ceiling.suffix(),
            )],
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
fn a_stub_of_a_line_one_byte_too_long_to_carry_whole_is_read() {
    let len = LIMITS.line_ceiling - LINE_COST + 1;
    let line = long_line(len, 4);
    let cuts = Cuts::new(len, 1024, len % 1024).unwrap();
    let header = line_header::Kind::Stub(v1::StubHeader {
        prefix: cuts.prefix(),
        suffix: cuts.suffix(),
        len,
    });
    let stub = Stub::of(&line, cuts.prefix(), cuts.suffix()).unwrap();
    let bytes = [
        stub.prefix().as_ref(),
        stub.suffix(),
        stub.chaining_values(),
    ]
    .concat();
    let (mut server, result) =
        server_after(&[append_request(0, vec![header]), data(&bytes), mac()]);
    let request = result.unwrap().pop().unwrap();
    let (_, append) = append_of(&request);
    assert_eq!(append.lines, [Line::Stub(stub)]);
    assert!(!server.is_finished());
    assert_eq!(sent(&mut server), []);
}

#[test]
fn data_and_macs_must_match_their_requests() {
    let one_line = || append_request(0, vec![line_header::Kind::Whole(3)]);
    let short_mac = IngestClientMessage {
        body: Some(ingest_client_message::Body::Mac(v1::Mac {
            tag: Bytes::from_static(&[0; 31]),
        })),
    };
    for (messages, expected) in [
        (vec![data(b"abc")], "UnexpectedData"),
        (vec![one_line(), data(b"abcd")], "DataOverrun"),
        (vec![one_line(), data(b"ab")], "DataSplit"),
        (vec![one_line(), head_request(1)], "DataExpected"),
        (vec![one_line(), mac()], "DataExpected"),
        (vec![one_line(), end()], "DataExpected"),
        (
            vec![one_line(), data(b"abc"), head_request(1)],
            "MacExpected",
        ),
        (vec![one_line(), data(b"abc"), data(b"d")], "MacExpected"),
        (vec![head_request(0), end()], "MacExpected"),
        (vec![mac()], "UnexpectedMac"),
        (vec![head_request(0), mac(), mac()], "UnexpectedMac"),
        (vec![head_request(0), short_mac], "MacLength"),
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
fn an_append_s_data_comes_in_messages_as_full_as_they_can_be() {
    let total = 2 * MAX_DATA + 5;
    let lines = vec![line_header::Kind::Whole(u64::try_from(total).unwrap())];
    let full = data(&vec![b'x'; MAX_DATA]);
    let (_, read) = server_after(&[
        append_request(0, lines.clone()),
        full.clone(),
        full.clone(),
        data(b"xxxxx"),
        mac(),
    ]);
    assert_eq!(read.unwrap().len(), 1);
    let (mut server, read) = server_after(&[
        append_request(0, lines),
        full,
        data(b"xxxxx"),
        data(&vec![b'x'; MAX_DATA]),
    ]);
    assert!(matches!(violation(read), Violation::DataSplit));
    ended_with_protocol(&mut server);
}

/// Returns `message` as written, with an unknown field after what it holds.
fn with_unknown_field(message: &IngestClientMessage) -> Vec<u8> {
    let mut body = Vec::new();
    prost::Message::encode(message, &mut body).unwrap();
    body.extend_from_slice(&[0x78, 0x01]);
    let mut bytes = Vec::new();
    prost::encoding::encode_varint(body.len() as u64, &mut bytes);
    bytes.extend_from_slice(&body);
    bytes
}

/// Returns `message` as written, with its length prefix one byte longer
/// than it needs.
fn with_long_prefix(message: &IngestClientMessage) -> Vec<u8> {
    let mut body = Vec::new();
    prost::Message::encode(message, &mut body).unwrap();
    let len = u8::try_from(body.len()).unwrap();
    assert!(len < 0x80);
    let mut bytes = vec![len | 0x80, 0x00];
    bytes.extend_from_slice(&body);
    bytes
}

#[test]
fn a_request_or_data_longer_than_its_encoding_is_refused() {
    let one_line = append_request(0, vec![line_header::Kind::Whole(3)]);
    let mut data_with_more = signed(std::slice::from_ref(&one_line));
    data_with_more.extend(with_unknown_field(&data(b"abc")));
    for bytes in [
        with_unknown_field(&head_request(0)),
        with_long_prefix(&head_request(0)),
        with_unknown_field(&one_line),
        data_with_more,
    ] {
        let (mut server, read) = server_after_bytes(&bytes);
        assert!(matches!(violation(read), Violation::Unminimal));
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
    let long = vec![b'p'; MAX_PATH + 1];
    assert!(matches!(client.head(&long), Err(SendError::PathTooLong)));
    assert!(matches!(
        client.append(&long, &append(vec![whole(b"{}\n")])),
        Err(SendError::PathTooLong)
    ));
    let mut long_harness = append(vec![whole(b"{}\n")]);
    long_harness.harness = Harness("h".repeat(MAX_HARNESS + 1));
    assert!(matches!(
        client.append(b"/a", &long_harness),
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
    client.head(b"/a").unwrap();
    pump(&mut client, &mut server);
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert!(matches!(client.eof(), Err(Error::Truncated)));
}

#[test]
fn the_server_sends_nothing_before_the_first_request() {
    let mut server = IngestServer::new(LIMITS, unlimited());
    assert!(server.next_request(SystemClock.now()).unwrap().is_none());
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
    let mut client = IngestClient::new(
        Limits {
            line_ceiling: LIMITS.line_ceiling,
            max_in_flight: 1,
        },
        connection_keys(),
    );
    client.head(b"/a").unwrap();
    assert!(!client.can_send());
    assert!(matches!(client.head(b"/a"), Err(SendError::NotReady)));
    assert!(matches!(
        client.append(b"/a", &append(vec![])),
        Err(SendError::NotReady)
    ));
}

#[test]
fn the_client_refuses_an_append_over_the_ceiling() {
    let (mut client, _server) = connected();
    let len = usize::try_from(LIMITS.line_ceiling).unwrap() + 1;
    let too_long = append(vec![whole(&vec![0; len])]);
    assert!(matches!(
        client.append(b"/a", &too_long),
        Err(SendError::Shape(ShapeError::LineTooLong { .. }))
    ));
    let mut out = Vec::new();
    client.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn an_append_fits_one_message_while_its_line_headers_take_at_most_their_bound() {
    let limits = Limits {
        line_ceiling: 16 << 20,
        max_in_flight: 4,
    };
    let short = whole(b"\n");
    let longer = whole(&[b'x'; 128]);
    let (short_len, longer_len) = (
        IngestClient::line_header_len(&short),
        IngestClient::line_header_len(&longer),
    );
    assert_eq!((short_len, longer_len), (4, 5));
    let longer_lines = IngestClient::MAX_LINE_HEADERS % short_len;
    let short_lines = (IngestClient::MAX_LINE_HEADERS - longer_lines * longer_len) / short_len;
    let mut lines = vec![longer; longer_lines];
    lines.extend(vec![short.clone(); short_lines]);
    let widest = |lines: Vec<Line>| log::Append {
        harness: Harness("h".repeat(MAX_HARNESS)),
        generation: u32::MAX,
        start: u64::MAX,
        before: Digest::of(b"before"),
        after: Digest::of(b"after"),
        lines,
    };
    let path = vec![b'p'; MAX_PATH];
    let mut client = IngestClient::new(limits, connection_keys());
    client.append(&path, &widest(lines.clone())).unwrap();
    // The first request's id, 0, takes none of the 11 bytes the bound
    // leaves for the widest.
    let widest_id = 1 + 10;
    lines.extend(vec![short; widest_id / short_len + 1]);
    let mut client = IngestClient::new(limits, connection_keys());
    assert!(matches!(
        client.append(&path, &widest(lines)),
        Err(SendError::TooLarge)
    ));
}

/// Returns a client with the requests `make` sends in flight, and those
/// requests as its front read them.
fn in_flight(make: impl FnOnce(&mut IngestClient)) -> (IngestClient, Vec<Sent>) {
    let (mut client, mut server) = connected();
    make(&mut client);
    let (requests, _) = pump(&mut client, &mut server);
    let sent = requests
        .iter()
        .map(|request| request.sent().clone())
        .collect();
    (client, sent)
}

fn two_heads(client: &mut IngestClient) {
    client.head(b"/a").unwrap();
    client.head(b"/b").unwrap();
}

fn an_append(client: &mut IngestClient) {
    client.append(b"/a", &append(vec![whole(b"x\n")])).unwrap();
}

fn response(id: u64, body: v1::ingest_response::Body) -> v1::IngestServerMessage {
    v1::IngestServerMessage {
        body: Some(v1::ingest_server_message::Body::Response(
            v1::IngestResponse {
                id,
                body: Some(body),
            },
        )),
    }
}

fn head_response(id: u64) -> v1::IngestServerMessage {
    response(
        id,
        v1::ingest_response::Body::Head(v1::HeadResponse { head: None }),
    )
}

fn failure_response(id: u64, reason: v1::failure::Reason) -> v1::IngestServerMessage {
    response(
        id,
        v1::ingest_response::Body::Failure(v1::Failure {
            reason: reason.into(),
            retry_after_ms: 7,
        }),
    )
}

fn end_message(reason: v1::end::Reason, fencing_hello_ns: u64) -> v1::IngestServerMessage {
    v1::IngestServerMessage {
        body: Some(v1::ingest_server_message::Body::End(v1::End {
            reason: reason.into(),
            retry_after_ms: 0,
            fencing_hello_ns,
        })),
    }
}

fn mac_message(tag: &[u8]) -> v1::IngestServerMessage {
    v1::IngestServerMessage {
        body: Some(v1::ingest_server_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(tag),
        })),
    }
}

/// Returns `message` framed, then a `Mac` of `tag`.
fn with_tag(message: &v1::IngestServerMessage, tag: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_message(&mut bytes, message).unwrap();
    write_message(&mut bytes, &mac_message(tag)).unwrap();
    bytes
}

/// Returns `message` framed, then its `Mac` under `key` as the response to
/// the request `of`.
fn macd_for(message: &v1::IngestServerMessage, key: &ResponseKey, of: &Sent) -> Vec<u8> {
    let tag = *key
        .response(of.id, &of.hash, prost::Message::encode_to_vec(message))
        .tag();
    with_tag(message, &tag)
}

fn framed(message: &v1::IngestServerMessage) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_message(&mut bytes, message).unwrap();
    bytes
}

/// Pushes `bytes` into `client` and returns its events until it has none
/// or fails.
fn events_of(client: &mut IngestClient, bytes: &[u8]) -> (Vec<Event>, Option<Error>) {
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

#[test]
fn the_client_refuses_a_response_out_of_turn() {
    let (mut client, sent) = in_flight(two_heads);
    let (events, error) = events_of(
        &mut client,
        &macd_for(&head_response(1), &response_key(), &sent[0]),
    );
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Unsolicited { id: 1 }));
}

#[test]
fn the_client_refuses_a_response_before_any_request() {
    let mut client = IngestClient::new(LIMITS, connection_keys());
    let (events, error) = events_of(&mut client, &with_tag(&head_response(0), &[0; 32]));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Unsolicited { id: 0 }));
}

#[test]
fn a_forged_answer_without_its_mac_is_never_acted_on() {
    let corrupt = v1::Corrupt {
        claimed: Bytes::copy_from_slice(Digest::of(b"a").as_bytes()),
        computed: Bytes::copy_from_slice(Digest::of(b"b").as_bytes()),
    };
    let appended = |outcome| {
        response(
            0,
            v1::ingest_response::Body::Append(v1::AppendResponse {
                outcome: Some(outcome),
            }),
        )
    };
    let chain = Bytes::copy_from_slice(Digest::EMPTY_CHAIN.as_bytes());
    let committed = v1::StreamHead {
        generation: 1,
        end: 1,
        seq: 1,
        chain,
    };
    for (forged, append) in [
        (head_response(0), false),
        (failure_response(0, v1::failure::Reason::Denied), false),
        (failure_response(0, v1::failure::Reason::Unspecified), false),
        (end_message(v1::end::Reason::Fenced, 9), false),
        (
            appended(v1::append_response::Outcome::Committed(committed)),
            true,
        ),
        (
            appended(v1::append_response::Outcome::Corrupt(corrupt.clone())),
            true,
        ),
    ] {
        let (mut client, _) = if append {
            in_flight(an_append)
        } else {
            in_flight(two_heads)
        };
        let (events, error) = events_of(&mut client, &framed(&forged));
        assert_eq!((events, error.is_none()), (vec![], true), "{forged:?}");
        let (events, error) =
            events_of(&mut client, &framed(&end_message(v1::end::Reason::Done, 0)));
        assert_eq!(events, [], "{forged:?}");
        assert!(
            matches!(violated(error), Violation::MacExpected),
            "{forged:?}"
        );

        let (mut client, _) = in_flight(two_heads);
        events_of(&mut client, &framed(&forged));
        assert!(matches!(client.eof(), Err(Error::Truncated)), "{forged:?}");
    }
}

#[test]
fn an_answer_sent_without_a_mac_is_acted_on_and_a_mac_after_it_fails_the_connection() {
    for (reason, failure) in [
        (
            v1::failure::Reason::Busy,
            Failure::Busy { retry_after_ms: 7 },
        ),
        (v1::failure::Reason::Unavailable, Failure::Unavailable),
        (v1::failure::Reason::Unsupported, Failure::Unsupported),
    ] {
        let (mut client, sent) = in_flight(two_heads);
        let bytes = macd_for(&failure_response(0, reason), &response_key(), &sent[0]);
        let (events, error) = events_of(&mut client, &bytes);
        assert_eq!(
            events,
            [Event::Head {
                id: 0,
                answer: Err(failure)
            }]
        );
        assert!(matches!(violated(error), Violation::UnexpectedMac));
    }
    for (reason, ended) in [
        (v1::end::Reason::Done, Reason::Done),
        (v1::end::Reason::Shutdown, Reason::Shutdown),
        (v1::end::Reason::Protocol, Reason::Protocol),
        (v1::end::Reason::Unspecified, Reason::Unspecified),
    ] {
        let (mut client, _) = in_flight(two_heads);
        let (events, error) = events_of(&mut client, &framed(&end_message(reason, 0)));
        assert_eq!(events, [Event::End(ended)]);
        assert!(error.is_none());
    }
}

#[test]
fn a_server_message_without_a_body_this_build_knows_fails_the_connection() {
    let (mut client, _) = in_flight(two_heads);
    let (events, error) = events_of(
        &mut client,
        &framed(&v1::IngestServerMessage { body: None }),
    );
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::UnknownBody));
}

#[test]
fn a_mac_at_the_start_fails_the_connection() {
    let (mut client, _) = in_flight(two_heads);
    let (events, error) = events_of(&mut client, &framed(&mac_message(&[0; 32])));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::UnexpectedMac));
}

#[test]
fn an_answer_followed_by_another_message_than_its_mac_fails_the_connection() {
    let (mut client, _) = in_flight(two_heads);
    let mut bytes = framed(&head_response(0));
    bytes.extend(framed(&head_response(1)));
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::MacExpected));
}

#[test]
fn a_mac_under_another_connections_response_key_fails_the_connection() {
    let (mut client, sent) = in_flight(two_heads);
    let other = root().response_key(ConnectionId([2; ConnectionId::LEN]));
    let (events, error) = events_of(&mut client, &macd_for(&head_response(0), &other, &sent[0]));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));

    let (mut client, _) = in_flight(two_heads);
    let end = end_message(v1::end::Reason::Fenced, 9);
    let tag = *other.end(prost::Message::encode_to_vec(&end)).tag();
    let (events, error) = events_of(&mut client, &with_tag(&end, &tag));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_binds_an_answer_to_the_oldest_request_in_flight_not_to_the_id_it_names() {
    let (mut client, sent) = in_flight(two_heads);
    let (events, error) = events_of(
        &mut client,
        &macd_for(&head_response(1), &response_key(), &sent[1]),
    );
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_covers_a_message_as_sent_and_not_as_reencoded() {
    let (mut client, sent) = in_flight(two_heads);
    let mut as_sent = prost::Message::encode_to_vec(&head_response(0));
    as_sent.extend_from_slice(&[0x78, 0x01]);
    let tag = *response_key()
        .response(sent[0].id, &sent[0].hash, as_sent.clone())
        .tag();
    let mut bytes = vec![u8::try_from(as_sent.len()).unwrap() | 0x80, 0x00];
    bytes.extend_from_slice(&as_sent);
    write_message(&mut bytes, &mac_message(&tag)).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(
        events,
        [Event::Head {
            id: 0,
            answer: Ok(None)
        }]
    );
    assert!(error.is_none());

    let (mut client, _) = in_flight(two_heads);
    let decoded: v1::IngestServerMessage = prost::Message::decode(&as_sent[..]).unwrap();
    let reencoded = prost::Message::encode_to_vec(&decoded);
    assert_ne!(reencoded, as_sent);
    let mut bytes = Vec::new();
    taipe_wire::message::write_encoded(&mut bytes, &reencoded).unwrap();
    write_message(&mut bytes, &mac_message(&tag)).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::Mac));
}

#[test]
fn a_mac_whose_tag_is_not_32_bytes_fails_the_connection() {
    let (mut client, _) = in_flight(two_heads);
    let (events, error) = events_of(&mut client, &with_tag(&head_response(0), &[0; 31]));
    assert_eq!(events, []);
    assert!(matches!(violated(error), Violation::MacLength));
}

#[test]
fn a_verified_fenced_end_gives_the_time_of_the_hello_that_fenced_the_connection() {
    let (mut client, _) = in_flight(two_heads);
    let hello = jiff::Timestamp::from_second(1_800_000_000).unwrap();
    let nanos = u64::try_from(hello.as_nanosecond()).unwrap();
    let end = wire::fenced(&response_key(), nanos);
    let mut bytes = Vec::new();
    taipe_wire::message::write_encoded(&mut bytes, end.message()).unwrap();
    write_message(&mut bytes, &mac_message(end.tag())).unwrap();
    let (events, error) = events_of(&mut client, &bytes);
    assert_eq!(events, [Event::Fenced { hello }]);
    assert!(error.is_none());
    assert!(client.is_ended());
}

#[test]
fn a_verified_denial_reaches_the_collector() {
    let (mut client, mut server) = connected();
    let id = client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    answering(requests.pop().unwrap()).give(&mut server, Answer::Denied);
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::Head {
            id,
            answer: Err(Failure::Denied)
        }]
    );
}

#[test]
fn a_denial_answers_its_request_drops_those_read_after_it_and_ends_done() {
    let (mut client, mut server) = connected();
    let first = client.head(b"/a").unwrap();
    let second = client.head(b"/b").unwrap();
    client.head(b"/c").unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [r1, r2, r3] = <[Request; 3]>::try_from(requests).unwrap().map(answering);
    let denied = r2.authenticated(Answer::Denied);
    server.deny(r2.reply, denied);
    r3.give(&mut server, Answer::Head(None));
    assert_eq!(pump(&mut client, &mut server).1, []);
    r1.give(&mut server, Answer::Head(None));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Head {
                id: first,
                answer: Ok(None)
            },
            Event::Head {
                id: second,
                answer: Err(Failure::Denied)
            },
            Event::End(Reason::Done),
        ]
    );
    assert!(server.is_finished());
}

/// Returns the `End` with `FENCED` the worker makes for `CONNECTION`.
fn fenced_end(hello: jiff::Timestamp) -> Authenticated {
    wire::fenced(
        &response_key(),
        u64::try_from(hello.as_nanosecond()).unwrap(),
    )
}

#[test]
fn a_fenced_connection_sends_its_answers_then_its_end_and_its_mac_once_both_are_given() {
    let hello = jiff::Timestamp::from_second(1_800_000_000).unwrap();
    for end_first in [true, false] {
        let (mut client, mut server) = connected();
        let id = client.head(b"/a").unwrap();
        let (mut requests, _) = pump(&mut client, &mut server);
        server.fence();
        assert!(!server.wants_input());
        if end_first {
            server.fenced(Some(fenced_end(hello)));
        }
        assert_eq!(pump(&mut client, &mut server).1, []);
        assert!(!server.is_finished());
        answering(requests.pop().unwrap()).give(&mut server, Answer::Head(None));
        if end_first {
            assert_eq!(
                pump(&mut client, &mut server).1,
                [
                    Event::Head {
                        id,
                        answer: Ok(None)
                    },
                    Event::Fenced { hello }
                ]
            );
        } else {
            assert_eq!(
                pump(&mut client, &mut server).1,
                [Event::Head {
                    id,
                    answer: Ok(None)
                }]
            );
            assert!(!server.is_finished());
            server.fenced(Some(fenced_end(hello)));
            assert_eq!(pump(&mut client, &mut server).1, [Event::Fenced { hello }]);
        }
        assert!(server.is_finished());
    }
}

#[test]
fn a_fenced_connection_without_its_end_ends_at_once_without_one() {
    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    server.fence();
    server.fenced(None);
    assert!(server.is_finished());
    answering(requests.pop().unwrap()).give(&mut server, Answer::Head(None));
    assert_eq!(sent(&mut server), []);
    assert!(matches!(client.eof(), Err(Error::Truncated)));
}

#[test]
fn a_connection_closed_before_it_is_fenced_ends_with_the_first_reason() {
    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    server.close(Reason::Shutdown);
    server.fence();
    server.fenced(Some(fenced_end(jiff::Timestamp::UNIX_EPOCH)));
    server.unavailable(answering(requests.pop().unwrap()).reply);
    let messages = sent(&mut server);
    assert_eq!(messages.len(), 2);
    assert_eq!(end_reason(&messages[1]), Some(v1::end::Reason::Shutdown));
    assert!(server.is_finished());
}

#[test]
fn unavailable_is_sent_without_a_mac() {
    let (mut client, mut server) = connected();
    let id = client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    server.unavailable(answering(requests.pop().unwrap()).reply);
    let messages = sent(&mut server);
    assert_eq!(messages.len(), 1);
    assert_eq!(
        messages[0],
        failure_response_of(id, v1::failure::Reason::Unavailable)
    );
}

fn failure_response_of(id: u64, reason: v1::failure::Reason) -> v1::IngestServerMessage {
    response(
        id,
        v1::ingest_response::Body::Failure(v1::Failure {
            reason: reason.into(),
            retry_after_ms: 0,
        }),
    )
}

#[test]
fn an_answer_is_sent_as_its_worker_made_it_then_its_mac() {
    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let answering = answering(requests.pop().unwrap());
    let answer = answering.authenticated(Answer::Head(Some(head(2))));
    let mut expected = Vec::new();
    taipe_wire::message::write_encoded(&mut expected, answer.message()).unwrap();
    write_message(&mut expected, &mac_message(answer.tag())).unwrap();
    server.answer(answering.reply, answer);
    let mut out = Vec::new();
    server.drain_output(&mut out);
    assert_eq!(out, expected);
}

/// Returns lines as a collector sends them: whole, or a stub of a line too
/// long to carry whole, as its prover makes it at the floor's ceiling.
fn line() -> impl Strategy<Value = Line> {
    let data = LIMITS.line_ceiling - LINE_COST;
    prop_oneof![
        vec(any::<u8>(), 0..3 * MAX_DATA).prop_map(|bytes| Line::Whole(bytes.into())),
        (data + 1..data + 300_000, any::<u8>()).prop_map(move |(len, byte)| {
            let mut prover = Prover::new(wire::MIN_LINE_CEILING - LINE_COST);
            prover.update(&vec![byte; usize::try_from(len).unwrap()]);
            Line::Stub(prover.finish().unwrap())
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
            let path = Bytes::from(format!("/{i}"));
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
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                let (path, append) = append_of(&request);
                let Request::Append { path: read, .. } = request else {
                    panic!("not an append");
                };
                prop_assert_eq!(&read, &path);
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
    client.append(b"/a", &fits).unwrap();
    let past = append(vec![whole(b"\n"); 4081]);
    assert!(matches!(
        client.append(b"/a", &past),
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
                fencing_hello_ns: 0,
            })),
        },
    )
    .unwrap();
    client.push(&later);
    assert_eq!(client.next_event().unwrap(), None);
}

fn budget(bytes: u64) -> std::rc::Rc<Budget> {
    Budget::new(
        bytes,
        Duration::from_secs(1),
        std::rc::Rc::new(taipe_wire::OsRandom),
    )
}

fn sharing(budget: &std::rc::Rc<Budget>) -> IngestServer {
    IngestServer::new(LIMITS, std::rc::Rc::clone(budget))
}

fn one_line_append(id: u64, line: &[u8]) -> Vec<u8> {
    let len = u64::try_from(line.len()).unwrap();
    signed(&[
        append_request(id, vec![line_header::Kind::Whole(len)]),
        data(line),
        mac(),
    ])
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
    let named = ("/a".len() + "claude-code-cli".len()) as u64;
    let cost = 3 + LINE_COST + named;
    let budget = budget(cost);
    let mut other = sharing(&budget);
    let mut server = sharing(&budget);
    let start = SystemClock.now();
    other.push(&one_line_append(0, b"ab\n"));
    let Some(Request::Append { reply, .. }) = other.next_request(start).unwrap() else {
        panic!("the other connection's append is taken");
    };
    assert_eq!(budget.used(), cost);

    let mut bytes = one_line_append(1, b"cd\n");
    bytes.extend(signed(&[head_request(2), mac()]));
    server.push(&bytes);
    assert!(server.next_request(start).unwrap().is_none());
    assert_eq!((server.take_refused(), server.take_refused()), (2, 0));
    assert_eq!(other.take_refused(), 0);
    other.unavailable(reply);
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

    server.push(&signed(&[head_request(3), mac()]));
    let within = start + Duration::from_millis(u64::from(waits[0]) - 1);
    assert!(server.next_request(within).unwrap().is_none());
    assert_eq!(sent(&mut server).iter().filter_map(busy_ms).count(), 1);
    assert_eq!(server.take_refused(), 1);

    server.push(&signed(&[head_request(4), mac()]));
    let after = start + Duration::from_millis(u64::from(waits[0]));
    assert!(matches!(
        server.next_request(after).unwrap(),
        Some(Request::Head { .. })
    ));
    assert_eq!(server.take_refused(), 0);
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

fn read_all(server: &mut IngestServer) -> Vec<Reply> {
    let mut replies = Vec::new();
    while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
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
        first.unavailable(reply);
    }
    assert!(
        read_all(&mut first).is_empty(),
        "beside another, its part is a third"
    );
    first.unavailable(held.remove(0));
    assert_eq!(read_all(&mut first).len(), 1);
    assert_eq!(refused(&mut first) + refused(&mut second), 0);
}

#[test]
fn a_connection_holding_some_is_read_only_while_two_of_the_largest_requests_fit() {
    let used = LINE_COST + "/a".len() as u64;
    let largest = CEILING + (MAX_PATH + MAX_HARNESS) as u64;
    let budget = budget(used + 2 * largest - 1);
    let mut server = budgeted(&budget);
    let mut bytes = signed(&[head_request(0), mac()]);
    bytes.extend(one_line_append(1, b"x\n"));
    server.push(&bytes);
    let Some(Request::Head { reply, .. }) = server.next_request(SystemClock.now()).unwrap() else {
        panic!("a connection holding none is read");
    };
    assert_eq!(budget.used(), used);
    assert!(server.next_request(SystemClock.now()).unwrap().is_none());
    assert!(!server.wants_input());
    server.unavailable(reply);
    assert!(matches!(
        server.next_request(SystemClock.now()).unwrap(),
        Some(Request::Append { .. })
    ));
}

#[test]
fn an_empty_append_leaves_no_holder_behind() {
    let budget = budget(16 * CEILING);
    let mut server = budgeted(&budget);
    let mut bytes = signed(&[append_request(0, Vec::new()), mac()]);
    bytes.extend(full_appends(1..2));
    server.push(&bytes);
    let replies = read_all(&mut server);
    assert_eq!(replies.len(), 2);
    for reply in replies {
        server.unavailable(reply);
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
        let read: Vec<Reply> = backfills
            .iter_mut()
            .filter_map(
                |server| match server.next_request(SystemClock.now()).unwrap() {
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
    let budget = budget(LINE_COST + "/a".len() as u64);
    let mut other = sharing(&budget);
    other.push(&signed(&[head_request(0), mac()]));
    let held = other.next_request(SystemClock.now()).unwrap();
    assert!(held.is_some());
    let mut client = IngestClient::new(LIMITS, connection_keys());
    let mut server = sharing(&budget);
    let id = client.head(b"/a").unwrap();
    let (_, mut events) = pump(&mut client, &mut server);
    server.close(Reason::Busy {
        retry_after_ms: 4321,
    });
    events.extend(pump(&mut client, &mut server).1);
    let [
        Event::Head {
            id: answered,
            answer: Err(Failure::Busy { retry_after_ms }),
        },
        end,
    ] = <[Event; 2]>::try_from(events).unwrap()
    else {
        panic!("not a busy head and an end");
    };
    assert_eq!(answered, id);
    assert!((500..1500).contains(&retry_after_ms), "{retry_after_ms}");
    assert_eq!(
        end,
        Event::End(Reason::Busy {
            retry_after_ms: 4321
        })
    );
}

/// Returns what a front reads of `messages`, as [`signed`] writes them,
/// claimed by its client as a request of `method`.
fn sent_as(messages: &[IngestClientMessage], method: Method) -> Sent {
    let (_, read) = server_after(messages);
    let sent = read.unwrap().pop().unwrap().sent().clone();
    let id = sent.id;
    Sent {
        method,
        mac: request_key().mac(method, id, &sent.hash),
        ..sent
    }
}

fn rejected(opened: Result<impl std::fmt::Debug, CheckError>) -> Rejection {
    match opened {
        Err(CheckError::Rejected(rejection)) => rejection,
        opened => panic!("{opened:?}"),
    }
}

#[test]
fn the_worker_checks_an_append_s_lines_against_its_own_ceiling() {
    let sent = sent_as(
        &[
            append_request(0, vec![line_header::Kind::Whole(100)]),
            data(&[b'x'; 100]),
            mac(),
        ],
        Method::Append,
    );
    let forwarded = forwarded(&sent);
    assert!(wire::open_append(&worker_keys(), &forwarded, 0, 356).is_ok());
    assert!(matches!(
        rejected(wire::open_append(&worker_keys(), &forwarded, 0, 355)),
        Rejection::IngestViolation(_)
    ));
}

#[test]
fn the_worker_refuses_a_stub_of_a_line_its_own_ceiling_carries_whole() {
    let len = LIMITS.line_ceiling - LINE_COST + 1;
    let stub = Stub::of(&long_line(len, 5), 1024, len % 1024).unwrap();
    let header = line_header::Kind::Stub(v1::StubHeader {
        prefix: stub.cuts().prefix(),
        suffix: stub.cuts().suffix(),
        len,
    });
    let bytes = [
        stub.prefix().as_ref(),
        stub.suffix(),
        stub.chaining_values(),
    ]
    .concat();
    let sent = sent_as(
        &[append_request(0, vec![header]), data(&bytes), mac()],
        Method::Append,
    );
    let forwarded = forwarded(&sent);
    assert!(wire::open_append(&worker_keys(), &forwarded, 0, len + LINE_COST - 1).is_ok());
    assert!(matches!(
        rejected(wire::open_append(
            &worker_keys(),
            &forwarded,
            0,
            len + LINE_COST
        )),
        Rejection::IngestViolation(_)
    ));
}

#[test]
fn a_head_opened_as_an_append_or_an_append_as_a_head_is_rejected() {
    let head = sent_as(&[head_request(0), mac()], Method::Append);
    assert!(matches!(
        rejected(wire::open_append(
            &worker_keys(),
            &forwarded(&head),
            0,
            LIMITS.line_ceiling
        )),
        Rejection::Request
    ));
    let append = sent_as(&[append_request(0, Vec::new()), mac()], Method::Head);
    assert!(matches!(
        rejected(wire::open_head(&worker_keys(), &forwarded(&append), 0)),
        Rejection::Request
    ));
}

/// Returns `messages` as a client on `CONNECTION` sends them as one request
/// of `method` and `id`, as its front forwards them.
fn forwarded_as(messages: &[IngestClientMessage], method: Method, id: u64) -> Forwarded {
    let mut bytes = Vec::new();
    for message in messages {
        write_message(&mut bytes, message).unwrap();
    }
    let hash = *blake3::hash(&bytes).as_bytes();
    let sent = Sent {
        method,
        id,
        hash,
        mac: request_key().mac(method, id, &hash),
        bytes: Bytes::from(bytes),
    };
    forwarded(&sent)
}

#[test]
fn a_worker_rejects_a_request_whose_messages_do_not_make_it_whole() {
    let one_line = || append_request(0, vec![line_header::Kind::Whole(3)]);
    let ceiling = LIMITS.line_ceiling;
    for (messages, expected) in [
        (vec![one_line(), data(b"ab")], "short"),
        (vec![one_line(), data(b"abcd")], "past"),
        (vec![one_line(), head_request(1)], "other than data"),
    ] {
        let forwarded = forwarded_as(&messages, Method::Append, 0);
        let Rejection::IngestViolation(violation) =
            rejected(wire::open_append(&worker_keys(), &forwarded, 0, ceiling))
        else {
            panic!("not a violation");
        };
        assert!(violation.to_string().contains(expected), "{violation}");
    }
    let past_a_full_one = forwarded_as(
        &[
            append_request(0, vec![line_header::Kind::Whole(MAX_DATA as u64 + 1)]),
            data(&vec![b'x'; MAX_DATA]),
            data(b"yz"),
        ],
        Method::Append,
        0,
    );
    assert!(matches!(
        rejected(wire::open_append(
            &worker_keys(),
            &past_a_full_one,
            0,
            ceiling
        )),
        Rejection::IngestViolation(Violation::DataOverrun)
    ));
    let forwarded = forwarded_as(&[data(b"a")], Method::Head, 0);
    assert!(matches!(
        rejected(wire::open_head(&worker_keys(), &forwarded, 0)),
        Rejection::Request
    ));
}

#[test]
fn a_worker_stops_at_a_message_its_request_cannot_hold_and_rejects_an_empty_message() {
    let ceiling = LIMITS.line_ceiling;
    let two_lines = || {
        append_request(
            0,
            vec![
                line_header::Kind::Whole(MAX_DATA as u64),
                line_header::Kind::Whole(1),
            ],
        )
    };
    let full = data(&vec![b'x'; MAX_DATA]);
    let forwarded = forwarded_as(&[two_lines(), full.clone(), data(b"y")], Method::Append, 0);
    assert!(wire::open_append(&worker_keys(), &forwarded, 0, ceiling).is_ok());
    let past_the_ceiling = append_request(0, vec![line_header::Kind::Whole(u64::MAX)]);
    let most = 1 + usize::try_from(ceiling).unwrap().div_ceil(MAX_DATA);
    let mut tiny = vec![past_the_ceiling];
    tiny.extend((0..most).map(|_| data(b"y")));
    for messages in [
        vec![two_lines(), full.clone(), data(b""), data(b"y")],
        vec![two_lines(), full, data(b"y"), data(b"")],
        vec![two_lines(), IngestClientMessage::default()],
        tiny,
    ] {
        let forwarded = forwarded_as(&messages, Method::Append, 0);
        assert!(matches!(
            rejected(wire::open_append(&worker_keys(), &forwarded, 0, ceiling)),
            Rejection::Messages
        ));
    }
    for messages in [
        vec![head_request(0), data(b"a")],
        vec![head_request(0), head_request(0)],
        vec![IngestClientMessage::default()],
    ] {
        let forwarded = forwarded_as(&messages, Method::Head, 0);
        assert!(matches!(
            rejected(wire::open_head(&worker_keys(), &forwarded, 0)),
            Rejection::Messages
        ));
    }
}

#[test]
fn a_head_whose_id_or_method_is_not_the_one_mac_d_and_vouched_for_is_rejected() {
    for (method, id) in [(Method::Head, 5), (Method::Append, 4)] {
        let forwarded = forwarded_as(&[head_request(4)], method, id);
        assert!(matches!(
            rejected(wire::open_head(&worker_keys(), &forwarded, 0)),
            Rejection::Request
        ));
    }
    let forwarded = forwarded_as(&[head_request(4)], Method::Head, 4);
    assert!(wire::open_head(&worker_keys(), &forwarded, 0).is_ok());
}

#[test]
fn a_head_opens_to_the_path_its_client_named_and_is_handed_out_with_it() {
    for named in [&b"/logs/\xff.jsonl"[..], b""] {
        let (mut client, mut server) = connected();
        client.head(named).unwrap();
        let (requests, _) = pump(&mut client, &mut server);
        let Request::Head { path: read, .. } = &requests[0] else {
            panic!("no head");
        };
        assert_eq!(read, named);
        let forwarded = forwarded(requests[0].sent());
        assert_eq!(
            wire::open_head(&worker_keys(), &forwarded, 0).unwrap(),
            named
        );
    }
}

#[test]
fn an_append_whose_before_or_after_is_not_a_digest_is_refused_from_its_header() {
    for field in [0, 1] {
        let mut message = append_request(0, vec![line_header::Kind::Whole(1)]);
        if let Some(ingest_client_message::Body::Request(v1::IngestRequest {
            body: Some(v1::ingest_request::Body::Append(append)),
            ..
        })) = &mut message.body
        {
            let short = Bytes::from_static(&[0; 31]);
            if field == 0 {
                append.before = short;
            } else {
                append.after = short;
            }
        }
        let (mut server, result) = server_after(&[message]);
        assert!(matches!(violation(result), Violation::DigestLength));
        ended_with_protocol(&mut server);
    }
}

/// Returns `message`, an append request, with `edit` applied to its
/// `AppendRequest`.
fn edited(
    mut message: IngestClientMessage,
    edit: impl FnOnce(&mut v1::AppendRequest),
) -> IngestClientMessage {
    if let Some(ingest_client_message::Body::Request(v1::IngestRequest {
        body: Some(v1::ingest_request::Body::Append(append)),
        ..
    })) = &mut message.body
    {
        edit(append);
    }
    message
}

#[test]
fn a_worker_rejects_an_append_whose_header_breaks_the_protocol() {
    let one_line = || append_request(0, vec![line_header::Kind::Whole(1)]);
    let cases: Vec<(IngestClientMessage, &str)> = vec![
        (
            edited(one_line(), |append| {
                append.path = Bytes::from(vec![b'p'; MAX_PATH + 1]);
            }),
            "path",
        ),
        (
            edited(one_line(), |append| {
                append.harness = "h".repeat(MAX_HARNESS + 1);
            }),
            "harness",
        ),
        (
            edited(one_line(), |append| {
                append.lines.insert(0, v1::LineHeader { kind: None });
            }),
            "no kind",
        ),
        (
            edited(one_line(), |append| {
                append.before = Bytes::from_static(&[0; 31]);
            }),
            "digest",
        ),
        (
            edited(one_line(), |append| {
                append.after = Bytes::from_static(&[0; 31]);
            }),
            "digest",
        ),
    ];
    for (message, expected) in cases {
        let forwarded = forwarded_as(&[message, data(b"x")], Method::Append, 0);
        let Rejection::IngestViolation(violation) = rejected(wire::open_append(
            &worker_keys(),
            &forwarded,
            0,
            LIMITS.line_ceiling,
        )) else {
            panic!("not a violation");
        };
        assert!(violation.to_string().contains(expected), "{violation}");
    }
}

#[test]
fn a_worker_rejects_a_head_whose_path_is_too_long_or_that_is_no_request_it_knows() {
    let mut long = head_request(0);
    if let Some(ingest_client_message::Body::Request(v1::IngestRequest {
        body: Some(v1::ingest_request::Body::Head(head)),
        ..
    })) = &mut long.body
    {
        head.path = Bytes::from(vec![b'p'; MAX_PATH + 1]);
    }
    let forwarded = forwarded_as(&[long], Method::Head, 0);
    assert!(matches!(
        rejected(wire::open_head(&worker_keys(), &forwarded, 0)),
        Rejection::IngestViolation(Violation::PathTooLong(_))
    ));
    for messages in [vec![], vec![request(0, None)]] {
        let forwarded = forwarded_as(&messages, Method::Head, 0);
        assert!(matches!(
            rejected(wire::open_head(&worker_keys(), &forwarded, 0)),
            Rejection::Request
        ));
    }
}

#[test]
fn a_request_left_unanswered_ends_the_connection_after_those_before_it_unanswered_with_those_after()
{
    let (mut client, mut server) = connected();
    let first = client.head(b"/a").unwrap();
    client.append(b"/b", &append(vec![whole(b"x\n")])).unwrap();
    client.head(b"/c").unwrap();
    let (requests, _) = pump(&mut client, &mut server);
    let [
        r1 @ Request::Head { .. },
        r2 @ Request::Append { .. },
        r3 @ Request::Head { .. },
    ] = <[Request; 3]>::try_from(requests).unwrap()
    else {
        panic!("not head, append, head");
    };
    answering(r3).give(&mut server, Answer::Head(None));
    server.abandon(answering(r2).reply);
    assert_eq!(pump(&mut client, &mut server).1, []);
    answering(r1).give(&mut server, Answer::Head(None));
    assert_eq!(
        pump(&mut client, &mut server).1,
        [
            Event::Head {
                id: first,
                answer: Ok(None)
            },
            Event::End(Reason::Protocol)
        ]
    );
}

#[test]
fn a_request_left_unanswered_keeps_the_reason_the_connection_was_closed_with() {
    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let Some(Request::Head { reply, .. }) = requests.pop() else {
        panic!("no head");
    };
    server.close(Reason::Shutdown);
    server.abandon(reply);
    assert_eq!(
        pump(&mut client, &mut server).1,
        [Event::End(Reason::Shutdown)]
    );
}

#[test]
fn ingest_server_reports_close_reason_for_each_termination_path() {
    use wire::CloseReason;

    let (mut client, mut server) = connected();
    assert_eq!(server.close_reason(), None);
    client.finish();
    pump(&mut client, &mut server);
    assert_eq!(server.close_reason(), Some(CloseReason::Done));
    assert_eq!(CloseReason::Done.name(), "done");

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
    server.fence();
    assert_eq!(server.close_reason(), Some(CloseReason::Fenced));
    assert_eq!(CloseReason::Fenced.name(), "fenced");
    server.fenced(None);
    assert_eq!(server.close_reason(), Some(CloseReason::Fenced));

    let (_, mut server) = connected();
    let mut bad = Vec::new();
    write_message(&mut bad, &IngestClientMessage { body: None }).unwrap();
    server.push(&bad);
    assert!(server.next_request(SystemClock.now()).is_err());
    assert_eq!(server.close_reason(), Some(CloseReason::Protocol));
    assert_eq!(CloseReason::Protocol.name(), "protocol");

    let (_, mut server) = connected();
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));
    assert_eq!(CloseReason::Eof.name(), "eof");

    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let _ = pump(&mut client, &mut server);
    server.close(Reason::Shutdown);
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    assert_eq!(server.close_reason(), Some(CloseReason::Shutdown));
}

#[test]
fn ingest_server_keeps_eof_close_reason_when_closed_after_eof() {
    use wire::CloseReason;

    let (_, mut server) = connected();
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    server.close(Reason::Shutdown);
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));
    server.fence();
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));

    let (mut client, mut server) = connected();
    client.head(b"/a").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let reply = answering(requests.pop().unwrap());
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    let denied = reply.authenticated(Answer::Denied);
    server.deny(reply.reply, denied);
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));

    let (mut client, mut server) = connected();
    client.head(b"/b").unwrap();
    let (mut requests, _) = pump(&mut client, &mut server);
    let reply = answering(requests.pop().unwrap());
    assert!(matches!(server.eof(), Err(Error::Truncated)));
    server.abandon(reply.reply);
    assert_eq!(server.close_reason(), Some(CloseReason::Eof));
}
