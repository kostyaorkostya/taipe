//! The backup socket's protocol, byte for byte, without sockets.

use bytes::Bytes;
use prost::Message;
use taipe_core::log::section::Section;
use taipe_core::log::{Digest, End, Lsn, TopicId};
use taipe_core::registry::OperationId;
use taipe_proto::backup::v1::{
    self, BackupClientMessage, BackupServerMessage, Record, RecordData, RecordHeader,
    backup_client_message, backup_server_message, record,
};
use taipe_wire::admin::{Error, Reason, SendError, Violation, Wire};
use taipe_wire::backup::{
    BackupAnswer, BackupClient, BackupRequest, BackupServer, Event, Failure, Reply,
};
use taipe_wire::message::{MessageReader, write_message};

const BOUND: u64 = 1 << 20;
const OPERATION: OperationId = OperationId([5; 16]);

fn section(topic: u8) -> Section {
    Section {
        topic: TopicId([topic; 16]),
        end: End {
            lsn: Lsn(7),
            topic_chain: Digest::from_bytes([topic; 32]),
        },
    }
}

/// Returns a record holding an entry that keeps `len` bytes.
fn entry(len: usize) -> Record {
    Record {
        body: Some(record::Body::Entry(v1::Entry {
            identity: Bytes::from(vec![1; 16]),
            path: Bytes::from_static(b"/a"),
            harness: "claude-code-cli".into(),
            generation: 0,
            len: len as u64,
            digest: Bytes::from(vec![2; 32]),
            kept: Some(v1::entry::Kept::Whole(Bytes::from(vec![b'x'; len]))),
            redacted: false,
            stored_ms: 0,
        })),
    }
}

fn section_end(topic: u8) -> Record {
    Record {
        body: Some(record::Body::SectionEnd(section(topic).into_wire())),
    }
}

/// The requests, store records and events a [`pump`] collects.
type Pumped = (
    Vec<(OperationId, BackupRequest, Reply)>,
    Vec<Record>,
    Vec<Event>,
);

/// Moves the client's bytes to the server and back until neither has any,
/// collecting the requests, store records and events.
fn pump(client: &mut BackupClient, server: &mut BackupServer) -> Pumped {
    let (mut requests, mut records, mut events) = (Vec::new(), Vec::new(), Vec::new());
    loop {
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        server.push(&bytes);
        while let Some(request) = server.next_request().unwrap() {
            requests.push(request);
        }
        while let Some(record) = server.next_record().unwrap() {
            records.push(record);
        }
        let mut back = Vec::new();
        server.drain_output(&mut back);
        client.push(&back);
        while let Some(event) = client.next_event().unwrap() {
            events.push(event);
        }
        if bytes.is_empty() && back.is_empty() {
            return (requests, records, events);
        }
    }
}

#[test]
fn every_request_reaches_the_server_and_every_answer_the_client() {
    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    let exchanges = [
        (
            BackupRequest::ReadEnd {
                topic: TopicId([1; 16]),
            },
            BackupAnswer::End(section(1).end),
        ),
        (
            BackupRequest::ReadSection {
                topic: TopicId([1; 16]),
                after: Lsn(2),
                upto: Lsn(9),
            },
            BackupAnswer::Read { stopped: Lsn(9) },
        ),
        (
            BackupRequest::StoreSection {
                section: section(2),
            },
            BackupAnswer::Stored,
        ),
        (BackupRequest::FinishRestore, BackupAnswer::Finished),
    ];
    for (request, answer) in exchanges {
        let storing = matches!(request, BackupRequest::StoreSection { .. });
        let id = client.send(OPERATION, request.clone()).unwrap();
        if storing {
            client.send_record(&section_end(2)).unwrap();
        }
        let (mut requests, _, _) = pump(&mut client, &mut server);
        let (operation, received, reply) = requests.pop().unwrap();
        assert_eq!((operation, &received), (OPERATION, &request));
        server.answer(reply, Ok(answer.clone()));
        let (_, _, events) = pump(&mut client, &mut server);
        assert_eq!(
            events,
            [Event::Answer {
                id,
                answer: Ok(answer)
            }]
        );
    }
}

#[test]
fn every_failure_reaches_the_client() {
    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    for failure in [
        Failure::Unavailable,
        Failure::Unsupported,
        Failure::Invalid("why".into()),
        Failure::NoSuchOperation,
        Failure::EndPending,
        Failure::Refused("the generation skips".into()),
        Failure::Unspecified,
    ] {
        let request = BackupRequest::ReadEnd {
            topic: TopicId([1; 16]),
        };
        let id = client.send(OPERATION, request).unwrap();
        let (mut requests, _, _) = pump(&mut client, &mut server);
        let (_, _, reply) = requests.pop().unwrap();
        server.answer(reply, Err(failure.clone()));
        let (_, _, events) = pump(&mut client, &mut server);
        assert_eq!(
            events,
            [Event::Answer {
                id,
                answer: Err(failure)
            }]
        );
    }
}

#[test]
fn a_read_is_answered_by_its_records_then_where_it_stopped() {
    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    let read = BackupRequest::ReadSection {
        topic: TopicId([1; 16]),
        after: Lsn(0),
        upto: Lsn(3),
    };
    let id = client.send(OPERATION, read).unwrap();
    let (mut requests, _, _) = pump(&mut client, &mut server);
    let (_, _, reply) = requests.pop().unwrap();
    let yielded = [entry(10), entry(3), entry(100_000)];
    for record in &yielded {
        server.send_record(record).unwrap();
    }
    server.answer(reply, Ok(BackupAnswer::Read { stopped: Lsn(2) }));
    let (_, _, events) = pump(&mut client, &mut server);
    let mut expected: Vec<Event> = yielded
        .into_iter()
        .map(|record| Event::Record { id, record })
        .collect();
    expected.push(Event::Answer {
        id,
        answer: Ok(BackupAnswer::Read { stopped: Lsn(2) }),
    });
    assert_eq!(events, expected);
}

#[test]
fn a_store_is_its_request_its_records_and_one_answer() {
    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    let store = BackupRequest::StoreSection {
        section: section(1),
    };
    let id = client.send(OPERATION, store).unwrap();
    let sent = [entry(5), entry(3), entry(70_000), section_end(1)];
    for record in &sent {
        client.send_record(record).unwrap();
    }
    assert!(matches!(
        client.send_record(&entry(1)),
        Err(SendError::Ended)
    ));
    let (mut requests, records, events) = pump(&mut client, &mut server);
    assert_eq!(records, sent);
    assert_eq!(events, []);
    assert!(!server.wants_input());
    let (_, _, reply) = requests.pop().unwrap();
    server.answer(reply, Ok(BackupAnswer::Stored));
    let (_, _, events) = pump(&mut client, &mut server);
    assert_eq!(
        events,
        [Event::Answer {
            id,
            answer: Ok(BackupAnswer::Stored)
        }]
    );
}

#[test]
fn the_server_reads_a_request_only_once_the_last_is_answered() {
    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    let first = client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    let second = client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    let (mut requests, _, _) = pump(&mut client, &mut server);
    assert_eq!(requests.len(), 1);
    assert!(!server.wants_input());
    server.answer(requests.pop().unwrap().2, Err(Failure::Unavailable));
    let (mut requests, _, events) = pump(&mut client, &mut server);
    assert!(matches!(events[..], [Event::Answer { id, .. }] if id == first));
    server.answer(requests.pop().unwrap().2, Ok(BackupAnswer::Finished));
    let (_, _, events) = pump(&mut client, &mut server);
    assert!(matches!(events[..], [Event::Answer { id, .. }] if id == second));
}

#[test]
fn a_record_of_the_largest_length_passes_and_one_past_it_is_refused() {
    let largest = (0..usize::try_from(BOUND).unwrap())
        .rev()
        .map(entry)
        .find(|record| record.encoded_len() as u64 <= BOUND)
        .unwrap();
    assert_eq!(largest.encoded_len() as u64, BOUND);

    let mut client = BackupClient::new(BOUND);
    let mut server = BackupServer::new(BOUND);
    let store = BackupRequest::StoreSection {
        section: section(1),
    };
    client.send(OPERATION, store).unwrap();
    client.send_record(&largest).unwrap();
    let (_, records, _) = pump(&mut client, &mut server);
    assert_eq!(records, std::slice::from_ref(&largest));

    let Some(v1::record::Body::Entry(v1::Entry {
        kept: Some(v1::entry::Kept::Whole(kept)),
        ..
    })) = &largest.body
    else {
        unreachable!()
    };
    let past = entry(kept.len() + 1);
    assert!(matches!(
        client.send_record(&past),
        Err(SendError::TooLarge)
    ));

    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[
        store_request(0),
        backup_client_message::Body::Record(RecordHeader { length: BOUND + 1 }),
    ]));
    let _store = server.next_request().unwrap().unwrap();
    assert!(matches!(
        server.next_record(),
        Err(Error::Violation(Violation::RecordTooLong { length, bound: BOUND }))
            if length == BOUND + 1
    ));
    assert_eq!(server_end(&mut server), Reason::Protocol);
}

#[test]
fn a_client_refuses_a_read_record_past_its_bound() {
    let mut client = BackupClient::new(BOUND);
    let read = BackupRequest::ReadSection {
        topic: TopicId([1; 16]),
        after: Lsn(0),
        upto: Lsn(1),
    };
    client.send(OPERATION, read).unwrap();
    client.push(&server_bytes(&[backup_server_message::Body::Record(
        RecordHeader { length: BOUND + 1 },
    )]));
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::RecordTooLong { .. }))
    ));
    assert!(client.is_ended());
}

fn store_request(id: u64) -> backup_client_message::Body {
    backup_client_message::Body::Request(v1::BackupRequest {
        id,
        operation: OPERATION.0.into_wire(),
        body: Some(v1::backup_request::Body::StoreSection(v1::StoreSection {
            section: Some(section(1).into_wire()),
        })),
    })
}

fn read_end_request(id: u64) -> backup_client_message::Body {
    backup_client_message::Body::Request(v1::BackupRequest {
        id,
        operation: OPERATION.0.into_wire(),
        body: Some(v1::backup_request::Body::ReadEnd(v1::ReadEnd {
            topic: TopicId([1; 16]).into_wire(),
        })),
    })
}

fn data(bytes: &'static [u8]) -> backup_client_message::Body {
    backup_client_message::Body::Data(RecordData {
        data: Bytes::from_static(bytes),
    })
}

fn client_bytes(bodies: &[backup_client_message::Body]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for body in bodies {
        write_message(
            &mut bytes,
            &BackupClientMessage {
                body: Some(body.clone()),
            },
        )
        .unwrap();
    }
    bytes
}

fn server_bytes(bodies: &[backup_server_message::Body]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for body in bodies {
        write_message(
            &mut bytes,
            &BackupServerMessage {
                body: Some(body.clone()),
            },
        )
        .unwrap();
    }
    bytes
}

/// Returns the reason of the `End` the server sent last.
fn server_end(server: &mut BackupServer) -> Reason {
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let mut reader = MessageReader::new();
    reader.push(&out);
    let mut last = None;
    while let Some(message) = reader.next_message::<BackupServerMessage>().unwrap() {
        last = message.body;
    }
    match last {
        Some(backup_server_message::Body::End(end)) => end.into(),
        other => panic!("no end: {other:?}"),
    }
}

/// Feeds `bodies` to a server, taking requests and store records, and
/// returns the first error.
fn served(bodies: &[backup_client_message::Body]) -> (Error, BackupServer) {
    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(bodies));
    loop {
        match server.next_request() {
            Err(error) => return (error, server),
            Ok(Some(_)) => {}
            Ok(None) => match server.next_record() {
                Err(error) => return (error, server),
                Ok(Some(_)) => {}
                Ok(None) => panic!("no violation"),
            },
        }
    }
}

#[test]
fn data_outside_a_record_or_past_its_length_breaks_the_protocol() {
    let header = |length| backup_client_message::Body::Record(RecordHeader { length });
    for (bodies, expected) in [
        (vec![store_request(0), data(b"x")], "outside"),
        (vec![store_request(0), header(2), data(b"xyz")], "past"),
        (
            vec![store_request(0), header(4), data(b"xyz"), data(b"xyz")],
            "past",
        ),
        (vec![data(b"x")], "may not"),
        (vec![header(1)], "may not"),
        (
            vec![store_request(0), header(5), read_end_request(1)],
            "may not",
        ),
        (vec![store_request(0), header(1), data(b"x")], "decode"),
    ] {
        let (error, mut server) = served(&bodies);
        let said = error.to_string();
        assert!(said.contains(expected), "{expected}: {said}");
        assert_eq!(server_end(&mut server), Reason::Protocol);
    }
}

#[test]
fn a_store_holding_a_record_that_is_no_entry_dictionary_or_end_breaks_the_protocol() {
    let trailer = Record {
        body: Some(record::Body::Trailer(v1::Trailer { records: 1 })),
    };
    let bytes = trailer.encode_to_vec();
    let (error, _) = served(&[
        store_request(0),
        backup_client_message::Body::Record(RecordHeader {
            length: bytes.len() as u64,
        }),
        backup_client_message::Body::Data(RecordData {
            data: Bytes::from(bytes),
        }),
    ]);
    assert!(matches!(
        error,
        Error::Violation(Violation::RecordOutOfPlace)
    ));
}

#[test]
fn a_request_id_that_does_not_increase_breaks_the_protocol() {
    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[read_end_request(3), read_end_request(3)]));
    let (_, _, reply) = server.next_request().unwrap().unwrap();
    server.answer(reply, Ok(BackupAnswer::End(section(1).end)));
    assert!(matches!(
        server.next_request(),
        Err(Error::Violation(Violation::IdNotIncreasing {
            id: 3,
            last: 3
        }))
    ));
    assert_eq!(server_end(&mut server), Reason::Protocol);
}

#[test]
fn a_malformed_or_unknown_request_is_answered_without_being_handed_out_one_a_call() {
    let mut server = BackupServer::new(BOUND);
    let short = backup_client_message::Body::Request(v1::BackupRequest {
        id: 0,
        operation: Bytes::from_static(&[1; 15]),
        body: Some(v1::backup_request::Body::FinishRestore(
            v1::FinishRestore {},
        )),
    });
    let bodiless = backup_client_message::Body::Request(v1::BackupRequest {
        id: 1,
        operation: OPERATION.0.into_wire(),
        body: None,
    });
    server.push(&client_bytes(&[short, bodiless]));
    assert!(server.next_request().unwrap().is_none());
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let first = out.len();
    assert!(first > 0);
    assert!(server.next_request().unwrap().is_none());
    server.drain_output(&mut out);
    assert!(
        out.len() > first,
        "the second refusal waits for the next call"
    );
    let mut client = BackupClient::new(BOUND);
    client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    client.push(&out);
    let events: Vec<Event> = std::iter::from_fn(|| client.next_event().unwrap()).collect();
    assert!(matches!(
        &events[..],
        [
            Event::Answer {
                id: 0,
                answer: Err(Failure::Invalid(_))
            },
            Event::Answer {
                id: 1,
                answer: Err(Failure::Unsupported)
            },
        ]
    ));
}

#[test]
fn answers_and_records_that_fit_no_request_break_the_protocol() {
    let read_record = |client: &mut BackupClient| {
        let bytes = entry(1).encode_to_vec();
        client.push(&server_bytes(&[
            backup_server_message::Body::Record(RecordHeader {
                length: bytes.len() as u64,
            }),
            backup_server_message::Body::Data(RecordData {
                data: Bytes::from(bytes),
            }),
        ]));
        client.next_event()
    };
    let mut client = BackupClient::new(BOUND);
    client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    assert!(matches!(
        read_record(&mut client),
        Err(Error::Violation(Violation::RecordOutOfPlace))
    ));

    let mut client = BackupClient::new(BOUND);
    client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    let stored = backup_server_message::Body::Response(v1::BackupResponse {
        id: 0,
        body: Some(v1::backup_response::Body::Stored(v1::Stored {})),
    });
    client.push(&server_bytes(std::slice::from_ref(&stored)));
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::WrongKind { id: 0 }))
    ));

    let mut client = BackupClient::new(BOUND);
    client.push(&server_bytes(&[stored]));
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::Unsolicited { id: 0 }))
    ));

    let mut client = BackupClient::new(BOUND);
    client.push(&server_bytes(&[backup_server_message::Body::Data(
        RecordData {
            data: Bytes::from_static(b"x"),
        },
    )]));
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::DataOutsideRecord))
    ));
}

#[test]
fn a_stream_cut_at_any_byte_is_truncated_unless_it_ended() {
    let mut client = BackupClient::new(BOUND);
    client
        .send(
            OPERATION,
            BackupRequest::StoreSection {
                section: section(1),
            },
        )
        .unwrap();
    client.send_record(&entry(3)).unwrap();
    client.send_record(&section_end(1)).unwrap();
    client.finish();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    for cut in 0..=bytes.len() {
        let mut server = BackupServer::new(BOUND);
        server.push(&bytes[..cut]);
        if let Some((_, _, reply)) = server.next_request().unwrap() {
            while server.next_record().unwrap().is_some() {}
            server.answer(reply, Ok(BackupAnswer::Stored));
            server.next_request().unwrap();
        }
        let eof = server.eof();
        assert_eq!(eof.is_ok(), cut == bytes.len(), "cut at {cut}");
    }

    let mut server_out = Vec::new();
    let mut server = BackupServer::new(BOUND);
    server.close(Reason::Shutdown);
    server.drain_output(&mut server_out);
    for cut in 0..=server_out.len() {
        let mut client = BackupClient::new(BOUND);
        client.push(&server_out[..cut]);
        while client.next_event().unwrap().is_some() {}
        assert_eq!(
            client.eof().is_ok(),
            cut == server_out.len(),
            "cut at {cut}"
        );
    }
}

fn record_bodies(record: &Record) -> [backup_server_message::Body; 2] {
    let bytes = record.encode_to_vec();
    [
        backup_server_message::Body::Record(RecordHeader {
            length: bytes.len() as u64,
        }),
        backup_server_message::Body::Data(RecordData {
            data: Bytes::from(bytes),
        }),
    ]
}

/// Returns what a client waiting for the answer to `request` makes of
/// `bodies` from the server.
fn client_takes(
    request: BackupRequest,
    bodies: &[backup_server_message::Body],
) -> Result<Vec<Event>, Error> {
    let mut client = BackupClient::new(BOUND);
    client.send(OPERATION, request).unwrap();
    client.push(&server_bytes(bodies));
    let mut events = Vec::new();
    while let Some(event) = client.next_event()? {
        events.push(event);
    }
    Ok(events)
}

fn read_section() -> BackupRequest {
    BackupRequest::ReadSection {
        topic: TopicId([1; 16]),
        after: Lsn(0),
        upto: Lsn(1),
    }
}

#[test]
fn a_client_refuses_what_its_requests_cannot_be_answered_with() {
    let response =
        |id, body| backup_server_message::Body::Response(v1::BackupResponse { id, body });
    let header = |length| backup_server_message::Body::Record(RecordHeader { length });
    let data = |data: &'static [u8]| {
        backup_server_message::Body::Data(RecordData {
            data: Bytes::from_static(data),
        })
    };
    let end_with = |topic_chain: Vec<u8>| {
        response(
            0,
            Some(v1::backup_response::Body::End(
                taipe_proto::admin::v1::LogEnd {
                    lsn: 1,
                    topic_chain: Bytes::from(topic_chain),
                },
            )),
        )
    };
    let [section_header, section_data] = record_bodies(&section_end(1));
    for (request, bodies, expected) in [
        (read_section(), vec![response(0, None)], "body"),
        (read_section(), vec![header(2), data(b"xyz")], "past"),
        (read_section(), vec![header(1), data(b"\xff")], "decode"),
        (
            read_section(),
            vec![section_header, section_data],
            "may not",
        ),
        (
            read_section(),
            vec![header(5), response(0, None)],
            "may not",
        ),
        (read_section(), vec![response(1, None)], "no request"),
        (
            BackupRequest::ReadEnd {
                topic: TopicId([1; 16]),
            },
            vec![end_with(vec![1; 31])],
            "digest",
        ),
    ] {
        let said = client_takes(request, &bodies).unwrap_err().to_string();
        assert!(said.contains(expected), "{expected}: {said}");
    }

    let mut client = BackupClient::new(BOUND);
    client.push(&[0x05, 0xff, 0xff, 0xff, 0xff, 0xff]);
    assert!(client.next_event().is_err());
    assert!(client.is_ended());
    assert_eq!(client.next_event().unwrap(), None);
    let mut client = BackupClient::new(BOUND);
    client.push(&[0x00]);
    assert!(matches!(
        client.next_event(),
        Err(Error::Violation(Violation::UnknownBody))
    ));
}

#[test]
fn a_client_sends_no_request_while_a_stores_records_are_being_sent() {
    let mut client = BackupClient::new(BOUND);
    client
        .send(
            OPERATION,
            BackupRequest::StoreSection {
                section: section(1),
            },
        )
        .unwrap();
    assert!(matches!(
        client.send(OPERATION, BackupRequest::FinishRestore),
        Err(SendError::Ended)
    ));
    client.send_record(&section_end(1)).unwrap();
    client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
}

#[test]
fn a_server_answers_requests_naming_no_valid_topic_or_section_as_invalid() {
    let request = |id, body| {
        backup_client_message::Body::Request(v1::BackupRequest {
            id,
            operation: OPERATION.0.into_wire(),
            body: Some(body),
        })
    };
    let short = || Bytes::from_static(&[1; 15]);
    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[
        request(
            0,
            v1::backup_request::Body::ReadEnd(v1::ReadEnd { topic: short() }),
        ),
        request(
            1,
            v1::backup_request::Body::ReadSection(v1::ReadSection {
                topic: short(),
                after: 0,
                upto: 1,
            }),
        ),
        request(
            2,
            v1::backup_request::Body::StoreSection(v1::StoreSection { section: None }),
        ),
    ]));
    let mut out = Vec::new();
    for _ in 0..3 {
        assert!(server.next_request().unwrap().is_none());
        server.drain_output(&mut out);
    }
    let mut client = BackupClient::new(BOUND);
    for _ in 0..3 {
        client
            .send(OPERATION, BackupRequest::FinishRestore)
            .unwrap();
    }
    client.push(&out);
    let events: Vec<Event> = std::iter::from_fn(|| client.next_event().unwrap()).collect();
    assert_eq!(events.len(), 3);
    assert!(events.iter().all(|event| matches!(
        event,
        Event::Answer {
            answer: Err(Failure::Invalid(_)),
            ..
        }
    )));
}

#[test]
fn a_server_breaks_off_a_stream_it_cannot_read() {
    let mut server = BackupServer::new(BOUND);
    server.push(&[0x00]);
    assert!(matches!(
        server.next_request(),
        Err(Error::Violation(Violation::UnknownBody))
    ));
    assert!(server.is_finished());
    assert_eq!(server_end(&mut server), Reason::Protocol);
    let mut server = BackupServer::new(BOUND);
    server.push(&[0x05, 0xff, 0xff, 0xff, 0xff, 0xff]);
    assert!(server.next_request().is_err());
    assert!(server.is_finished());
}

#[test]
fn a_client_that_ends_during_a_store_is_answered_then_ended() {
    let mut server = BackupServer::new(BOUND);
    let end = backup_client_message::Body::End(taipe_proto::admin::v1::End::from(Reason::Done));
    server.push(&client_bytes(&[store_request(0), end]));
    let (_, _, reply) = server.next_request().unwrap().unwrap();
    assert_eq!(server.next_record().unwrap(), None);
    assert!(!server.is_finished());
    server.answer(reply, Err(Failure::Refused("cut short".into())));
    assert!(server.is_finished());
    assert_eq!(server_end(&mut server), Reason::Done);
}

#[test]
fn a_server_sends_records_only_for_a_read_and_answers_none_after_a_violation() {
    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[read_end_request(0)]));
    let (_, _, reply) = server.next_request().unwrap().unwrap();
    server.send_record(&entry(1)).unwrap();
    let mut out = Vec::new();
    server.drain_output(&mut out);
    assert_eq!(out, []);
    server.answer(reply, Ok(BackupAnswer::End(section(1).end)));
    server.close(Reason::Shutdown);
    server.drain_output(&mut out);
    let sent = out.len();
    server.send_record(&entry(1)).unwrap();
    server.close(Reason::Idle);
    server.drain_output(&mut out);
    assert_eq!(out.len(), sent);
    assert_eq!(server.eof().ok(), Some(()));

    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[store_request(0), data(b"x")]));
    let (_, _, reply) = server.next_request().unwrap().unwrap();
    assert!(server.next_record().is_err());
    let mut ended = Vec::new();
    server.drain_output(&mut ended);
    server.answer(reply, Ok(BackupAnswer::Stored));
    let mut after = Vec::new();
    server.drain_output(&mut after);
    assert_eq!(after, []);
}

#[test]
fn a_client_sends_its_end_once_and_nothing_after_it() {
    let mut client = BackupClient::new(BOUND);
    assert!(!client.is_ended());
    client.finish();
    client.finish();
    assert!(matches!(
        client.send(OPERATION, BackupRequest::FinishRestore),
        Err(SendError::Ended)
    ));
    let mut out = Vec::new();
    client.drain_output(&mut out);
    let mut reader = MessageReader::new();
    reader.push(&out);
    let mut ends = 0;
    while let Some(message) = reader.next_message::<BackupClientMessage>().unwrap() {
        assert!(matches!(
            message.body,
            Some(backup_client_message::Body::End(_))
        ));
        ends += 1;
    }
    assert_eq!(ends, 1);

    let mut ended = BackupClient::new(BOUND);
    ended.push(&server_bytes(&[backup_server_message::Body::End(
        taipe_proto::admin::v1::End::from(Reason::Shutdown),
    )]));
    assert_eq!(
        ended.next_event().unwrap(),
        Some(Event::End(Reason::Shutdown))
    );
    ended.finish();
    let mut out = Vec::new();
    ended.drain_output(&mut out);
    assert_eq!(out, []);
}

#[test]
fn records_are_read_only_while_a_store_waits_for_them() {
    let mut server = BackupServer::new(BOUND);
    server.push(&client_bytes(&[read_end_request(0)]));
    assert!(matches!(server.next_record(), Ok(None)));
    let (_, request, reply) = server.next_request().unwrap().unwrap();
    assert_eq!(
        request,
        BackupRequest::ReadEnd {
            topic: TopicId([1; 16])
        }
    );
    assert!(matches!(server.next_record(), Ok(None)));
    server.answer(reply, Err(Failure::Unavailable));
}
