use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, TopicId};
use taipe_core::registry::OperationId;
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, MAX_NAME_BYTES, PublicKey, Refusal, Topic, TopicState,
};
use taipe_proto::admin::v1::{
    self, AdminClientMessage, admin_client_message, admin_request, admin_response,
    admin_server_message, change,
};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, AdminServer, Begun, Error, Event, Failure, Issued,
    Listed, OperationRefusal, PAGE, Reason, Reply, SendError, Violation,
};
use taipe_wire::message::write_message;
use zeroize::Zeroizing;

/// Moves every byte either side has to send to the other, until neither has
/// more, and returns what the server read and what the client received.
fn pump(
    client: &mut AdminClient,
    server: &mut AdminServer,
) -> (Vec<(AdminRequest, Reply)>, Vec<Event>) {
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

/// Returns a name of `MAX_NAME_BYTES`, distinct for each `n`.
fn longest(n: usize) -> String {
    format!("{n:08}{}", "é".repeat((MAX_NAME_BYTES - 8) / 2))
}

fn topic(n: u8) -> Topic {
    Topic {
        id: TopicId([n; 16]),
        name: longest(n.into()),
        state: match n % 4 {
            0 => TopicState::Live { unarchived: None },
            1 => TopicState::Archived(End {
                lsn: Lsn(u64::MAX),
                topic_chain: Digest::from_bytes([n; 32]),
            }),
            2 => TopicState::Live {
                unarchived: Some(End {
                    lsn: Lsn(u64::MAX),
                    topic_chain: Digest::from_bytes([n; 32]),
                }),
            },
            _ => TopicState::Deleted,
        },
    }
}

fn identity(n: u8) -> Identity {
    Identity {
        id: IdentityId([n; 16]),
        name: longest(n.into()),
        key: PublicKey([n; 32]),
        capabilities: Capabilities {
            read: true,
            search: true,
            write: true,
        },
        topic: TopicId([n; 16]),
        revoked: n % 2 == 1,
    }
}

fn audited(n: u8) -> Audited {
    let change = match n % 8 {
        0 => Change::CreateTopic {
            id: TopicId([n; 16]),
            name: longest(n.into()),
        },
        1 => Change::RenameTopic {
            id: TopicId([n; 16]),
            name: longest(n.into()),
        },
        2 => Change::DeleteTopic {
            id: TopicId([n; 16]),
        },
        3 => Change::AddIdentity {
            id: IdentityId([n; 16]),
            name: longest(n.into()),
            key: PublicKey([n; 32]),
            capabilities: Capabilities::READ,
            topic: TopicId([n; 16]),
        },
        4 => Change::SetCapabilities {
            id: IdentityId([n; 16]),
            capabilities: Capabilities::WRITE,
        },
        5 => Change::RevokeIdentity {
            id: IdentityId([n; 16]),
        },
        6 => Change::ArchiveTopic {
            id: TopicId([n; 16]),
            end: End {
                lsn: Lsn(u64::MAX - u64::from(n)),
                topic_chain: Digest::from_bytes([n; 32]),
            },
        },
        _ => Change::UnarchiveTopic {
            id: TopicId([n; 16]),
        },
    };
    Audited {
        seq: u64::from(n) + 1,
        at: Timestamp(-1_000 * i64::from(n)),
        uid: (!n.is_multiple_of(3)).then_some(1000 + u32::from(n)),
        change,
    }
}

fn requests() -> Vec<AdminRequest> {
    vec![
        AdminRequest::CreateTopic {
            name: "projects".into(),
        },
        AdminRequest::RenameTopic {
            name: "projects".into(),
            new_name: "work".into(),
        },
        AdminRequest::DeleteTopic {
            name: "work".into(),
        },
        AdminRequest::ListTopics { after: None },
        AdminRequest::ListTopics {
            after: Some(TopicId([7; 16])),
        },
        AdminRequest::IssueIdentity {
            name: "laptop".into(),
            capabilities: Capabilities::WRITE,
            topic: "work".into(),
        },
        AdminRequest::GrantIdentity {
            name: "agent".into(),
            key: PublicKey([9; 32]),
            capabilities: Capabilities {
                read: true,
                search: true,
                ..Capabilities::NONE
            },
            topic: "work".into(),
        },
        AdminRequest::SetCapabilities {
            name: "agent".into(),
            capabilities: Capabilities::READ,
        },
        AdminRequest::RevokeIdentity {
            name: "agent".into(),
        },
        AdminRequest::ListIdentities { after: None },
        AdminRequest::ListIdentities {
            after: Some(IdentityId([3; 16])),
        },
        AdminRequest::ReadAudit { after: 0 },
        AdminRequest::ReadAudit { after: u64::MAX },
        AdminRequest::BeginBackup,
        AdminRequest::BeginArchiving {
            name: "work".into(),
        },
        AdminRequest::CompleteArchiving {
            end: End {
                lsn: Lsn(u64::MAX),
                topic_chain: Digest::from_bytes([3; 32]),
            },
        },
        AdminRequest::BeginUnarchiving {
            name: "work".into(),
        },
        AdminRequest::CompleteUnarchiving,
        AdminRequest::BeginRestore,
        AdminRequest::Replay {
            records: (0..100).map(audited).collect(),
        },
        AdminRequest::EndReplay,
    ]
}

/// Returns an answer that fits `request`, each list a full page of the
/// longest names.
fn answer_to(request: &AdminRequest) -> AdminAnswer {
    let page = |n: usize| 0..u8::try_from(n).unwrap();
    match request {
        AdminRequest::CreateTopic { .. }
        | AdminRequest::RenameTopic { .. }
        | AdminRequest::DeleteTopic { .. }
        | AdminRequest::CompleteArchiving { .. }
        | AdminRequest::CompleteUnarchiving => AdminAnswer::Topic(topic(1)),
        AdminRequest::BeginBackup | AdminRequest::BeginRestore => AdminAnswer::Begun(Begun {
            operation: OperationId([1; 16]),
            topic: None,
            archived_end: None,
        }),
        AdminRequest::BeginArchiving { .. } => AdminAnswer::Begun(Begun {
            operation: OperationId([2; 16]),
            topic: Some(TopicId([3; 16])),
            archived_end: None,
        }),
        AdminRequest::BeginUnarchiving { .. } => AdminAnswer::Begun(Begun {
            operation: OperationId([4; 16]),
            topic: Some(TopicId([3; 16])),
            archived_end: Some(End {
                lsn: Lsn(9),
                topic_chain: Digest::from_bytes([5; 32]),
            }),
        }),
        AdminRequest::Replay { .. } | AdminRequest::EndReplay => {
            AdminAnswer::Replayed { last: u64::MAX }
        }
        AdminRequest::ListTopics { .. } => AdminAnswer::Topics(Listed {
            items: page(PAGE).map(topic).collect(),
            more: true,
        }),
        AdminRequest::IssueIdentity { .. } => AdminAnswer::Issued(Issued {
            identity: identity(4),
            private_key: Zeroizing::new([5; 32]),
            server_key: [6; 32],
        }),
        AdminRequest::GrantIdentity { .. }
        | AdminRequest::SetCapabilities { .. }
        | AdminRequest::RevokeIdentity { .. } => AdminAnswer::Identity(identity(2)),
        AdminRequest::ListIdentities { .. } => AdminAnswer::Identities(Listed {
            items: page(PAGE).map(identity).collect(),
            more: false,
        }),
        AdminRequest::ReadAudit { .. } => AdminAnswer::Audit(Listed {
            items: page(PAGE).map(audited).collect(),
            more: true,
        }),
    }
}

#[test]
fn every_request_and_answer_arrives_as_sent_and_full_pages_fit() {
    let mut client = AdminClient::new();
    let mut server = AdminServer::new();
    for request in requests() {
        let id = client.send(request.clone()).unwrap();
        let (mut read, events) = pump(&mut client, &mut server);
        assert_eq!(events, []);
        let (received, reply) = read.pop().unwrap();
        assert!(read.is_empty());
        assert_eq!(received, request);
        let answer = answer_to(&request);
        server.answer(reply, Ok(answer.clone()));
        let (_, events) = pump(&mut client, &mut server);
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
fn every_refusal_and_failure_arrives_as_sent() {
    let refusals = [
        Refusal::EmptyName,
        Refusal::NameTooLong,
        Refusal::TopicExists,
        Refusal::TopicNameTaken,
        Refusal::UnknownTopic,
        Refusal::TopicDeleted,
        Refusal::TopicArchived,
        Refusal::TopicNotArchived,
        Refusal::TopicInOperation,
        Refusal::IdentityExists,
        Refusal::IdentityNameTaken,
        Refusal::KeyTaken,
        Refusal::SmallOrderKey,
        Refusal::UnknownIdentity,
        Refusal::IdentityRevoked,
        Refusal::NoCapabilities,
        Refusal::OutOfOrder,
        Refusal::RestoreBegun,
        Refusal::ReplayEnded,
    ];
    let failures = refusals
        .into_iter()
        .map(|refusal| Failure::Refused(Some(refusal)))
        .chain([
            Failure::Unavailable,
            Failure::Unsupported,
            Failure::Invalid("why".into()),
            Failure::Unspecified,
            Failure::Operation(None),
            Failure::Operation(Some(OperationRefusal::InProgress)),
            Failure::Operation(Some(OperationRefusal::NoOperation)),
            Failure::Operation(Some(OperationRefusal::ChangeInOperation)),
            Failure::Operation(Some(OperationRefusal::RestoreMode)),
            Failure::Operation(Some(OperationRefusal::NotRestoreMode)),
        ]);
    let mut client = AdminClient::new();
    let mut server = AdminServer::new();
    for failure in failures {
        let id = client
            .send(AdminRequest::DeleteTopic { name: "t".into() })
            .unwrap();
        let (mut read, _) = pump(&mut client, &mut server);
        let (_, reply) = read.pop().unwrap();
        server.answer(reply, Err(failure.clone()));
        let (_, events) = pump(&mut client, &mut server);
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
fn the_server_reads_a_request_only_once_the_last_is_answered() {
    let mut client = AdminClient::new();
    let mut server = AdminServer::new();
    let first = client
        .send(AdminRequest::ListTopics { after: None })
        .unwrap();
    let second = client.send(AdminRequest::ReadAudit { after: 0 }).unwrap();
    let (mut read, _) = pump(&mut client, &mut server);
    assert_eq!(read.len(), 1);
    let (request, reply) = read.pop().unwrap();
    assert_eq!(request, AdminRequest::ListTopics { after: None });
    assert!(!server.wants_input());
    server.answer(reply, Err(Failure::Unavailable));
    let (mut read, events) = pump(&mut client, &mut server);
    assert!(matches!(events[..], [Event::Answer { id, .. }] if id == first));
    let (request, reply) = read.pop().unwrap();
    assert_eq!(request, AdminRequest::ReadAudit { after: 0 });
    server.answer(reply, Err(Failure::Unavailable));
    let (_, events) = pump(&mut client, &mut server);
    assert!(matches!(events[..], [Event::Answer { id, .. }] if id == second));
}

#[test]
fn a_malformed_or_unknown_request_is_answered_without_being_handed_out() {
    let mut server = AdminServer::new();
    let mut bytes = Vec::new();
    let request = |id, body| AdminClientMessage {
        body: Some(admin_client_message::Body::Request(v1::AdminRequest {
            id,
            body,
        })),
    };
    let short_key = admin_request::Body::GrantIdentity(v1::GrantIdentity {
        name: "agent".into(),
        public_key: vec![1; 31].into(),
        capabilities: Some(v1::Capabilities::default()),
        topic: String::new(),
    });
    write_message(&mut bytes, &request(0, Some(short_key))).unwrap();
    write_message(&mut bytes, &request(1, None)).unwrap();
    server.push(&bytes);
    assert!(server.next_request().unwrap().is_none());
    let mut out = Vec::new();
    server.drain_output(&mut out);

    let mut client = AdminClient::new();
    client
        .send(AdminRequest::DeleteTopic { name: "a".into() })
        .unwrap();
    client
        .send(AdminRequest::DeleteTopic { name: "b".into() })
        .unwrap();
    client.drain_output(&mut Vec::new());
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
fn ending_waits_for_the_answer_and_a_cut_stream_is_truncated() {
    let mut client = AdminClient::new();
    let mut server = AdminServer::new();
    let id = client
        .send(AdminRequest::ListTopics { after: None })
        .unwrap();
    client.finish();
    assert!(matches!(
        client.send(AdminRequest::ListTopics { after: None }),
        Err(SendError::Ended)
    ));
    let (mut read, events) = pump(&mut client, &mut server);
    assert!(events.is_empty() && !server.is_finished());
    let (_, reply) = read.pop().unwrap();
    server.answer(
        reply,
        Ok(answer_to(&AdminRequest::ListTopics { after: None })),
    );
    let (_, events) = pump(&mut client, &mut server);
    assert!(
        matches!(&events[..], [Event::Answer { id: answered, .. }, Event::End(Reason::Done)] if *answered == id)
    );
    assert!(server.is_finished() && client.is_ended());

    let mut server = AdminServer::new();
    assert!(matches!(server.eof(), Err(Error::Truncated)));
}

#[test]
fn a_request_too_large_for_a_message_is_not_sent() {
    let mut client = AdminClient::new();
    let name = "x".repeat(1 << 20);
    assert!(matches!(
        client.send(AdminRequest::CreateTopic { name }),
        Err(SendError::TooLarge)
    ));
    let mut out = Vec::new();
    client.drain_output(&mut out);
    assert_eq!(out, []);
    assert_eq!(
        client
            .send(AdminRequest::CreateTopic { name: "t".into() })
            .unwrap(),
        0
    );
}

#[test]
fn an_answer_of_another_kind_breaks_the_protocol() {
    let mut client = AdminClient::new();
    let mut server = AdminServer::new();
    client
        .send(AdminRequest::ListTopics { after: None })
        .unwrap();
    let (mut read, _) = pump(&mut client, &mut server);
    let (_, reply) = read.pop().unwrap();
    server.answer(reply, Ok(AdminAnswer::Identity(identity(1))));
    let mut out = Vec::new();
    server.drain_output(&mut out);
    client.push(&out);
    assert!(client.next_event().is_err());
}

#[test]
fn a_credential_shows_no_private_key_when_debugged() {
    let issued = Issued {
        identity: identity(4),
        private_key: Zeroizing::new([0xab; 32]),
        server_key: [6; 32],
    };
    let shown = format!("{issued:?} {:?}", AdminAnswer::Issued(issued.clone()));
    assert!(!shown.contains("171"), "{shown}");
    assert!(shown.contains("private_key"), "{shown}");
}

/// Returns how a client that sent `request` takes an answer of `body`.
fn answered_with(request: AdminRequest, body: admin_response::Body) -> Result<Event, Error> {
    let mut client = AdminClient::new();
    client.send(request).unwrap();
    client.drain_output(&mut Vec::new());
    let mut bytes = Vec::new();
    let response = v1::AdminResponse {
        id: 0,
        body: Some(body),
    };
    write_message(
        &mut bytes,
        &v1::AdminServerMessage {
            body: Some(admin_server_message::Body::Response(response)),
        },
    )
    .unwrap();
    client.push(&bytes);
    client.next_event().map(Option::unwrap)
}

fn wire_topic(state: v1::TopicState, archived_end: Option<v1::LogEnd>) -> admin_response::Body {
    admin_response::Body::Topic(v1::Topic {
        id: vec![1; 16].into(),
        name: "t".into(),
        state: state.into(),
        archived_end,
    })
}

#[test]
fn a_topic_without_a_state_or_an_archived_end_breaks_the_protocol() {
    let delete = || AdminRequest::DeleteTopic { name: "t".into() };
    let end = |chain: usize| v1::LogEnd {
        lsn: 3,
        topic_chain: vec![2; chain].into(),
    };
    assert!(matches!(
        answered_with(delete(), wire_topic(v1::TopicState::Unspecified, None)),
        Err(Error::Violation(Violation::Missing("state")))
    ));
    assert!(matches!(
        answered_with(delete(), wire_topic(v1::TopicState::Archived, None)),
        Err(Error::Violation(Violation::Missing("archived_end")))
    ));
    for state in [v1::TopicState::Archived, v1::TopicState::Live] {
        assert!(matches!(
            answered_with(delete(), wire_topic(state, Some(end(31)))),
            Err(Error::Violation(Violation::DigestLength))
        ));
    }
    let archived = answered_with(
        delete(),
        wire_topic(v1::TopicState::Archived, Some(end(32))),
    );
    let Ok(Event::Answer {
        answer: Ok(AdminAnswer::Topic(topic)),
        ..
    }) = archived
    else {
        panic!("{archived:?}");
    };
    assert_eq!(
        topic.state,
        TopicState::Archived(End {
            lsn: Lsn(3),
            topic_chain: Digest::from_bytes([2; 32]),
        })
    );
}

#[test]
fn an_archiving_audited_without_its_end_breaks_the_protocol() {
    let record = v1::AuditRecord {
        seq: 1,
        at_ms: 0,
        uid: None,
        change: Some(v1::Change {
            body: Some(change::Body::TopicArchived(v1::TopicArchived {
                id: vec![1; 16].into(),
                end: None,
            })),
        }),
    };
    let page = admin_response::Body::Audit(v1::AuditPage {
        records: vec![record],
        more: false,
    });
    assert!(matches!(
        answered_with(AdminRequest::ReadAudit { after: 0 }, page),
        Err(Error::Violation(Violation::Missing("end")))
    ));
}

#[test]
fn a_server_busy_with_another_connection_ends_this_one_so() {
    let mut server = AdminServer::new();
    server.close(Reason::Busy);
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let mut client = AdminClient::new();
    client.push(&out);
    assert_eq!(client.next_event().unwrap(), Some(Event::End(Reason::Busy)));
    assert_eq!(
        Reason::Busy.to_string(),
        "the server serves another connection"
    );
}

#[test]
fn a_completion_without_its_end_or_a_replay_of_a_bad_record_is_invalid() {
    let request = |id, body| AdminClientMessage {
        body: Some(admin_client_message::Body::Request(v1::AdminRequest {
            id,
            body: Some(body),
        })),
    };
    let mut bytes = Vec::new();
    for message in [
        request(
            0,
            admin_request::Body::CompleteArchiving(v1::CompleteArchiving { end: None }),
        ),
        request(
            1,
            admin_request::Body::Replay(v1::Replay {
                records: vec![v1::AuditRecord::default()],
            }),
        ),
    ] {
        write_message(&mut bytes, &message).unwrap();
    }
    let mut server = AdminServer::new();
    server.push(&bytes);
    assert!(server.next_request().unwrap().is_none());
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let mut client = AdminClient::new();
    client.send(AdminRequest::CompleteUnarchiving).unwrap();
    client.send(AdminRequest::BeginRestore).unwrap();
    client.drain_output(&mut Vec::new());
    client.push(&out);
    let events: Vec<Event> = std::iter::from_fn(|| client.next_event().unwrap()).collect();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| matches!(
        event,
        Event::Answer {
            answer: Err(Failure::Invalid(_)),
            ..
        }
    )));
}

#[test]
fn a_begun_answer_naming_no_valid_operation_topic_or_end_breaks_the_protocol() {
    let begun = |operation: usize, topic: usize, chain: usize| {
        admin_response::Body::Begun(v1::Begun {
            operation: vec![1; operation].into(),
            topic: vec![2; topic].into(),
            archived_end: Some(v1::LogEnd {
                lsn: 1,
                topic_chain: vec![3; chain].into(),
            }),
        })
    };
    for (body, expected) in [
        (begun(15, 16, 32), "16 bytes"),
        (begun(16, 15, 32), "16 bytes"),
        (begun(16, 16, 31), "digest"),
    ] {
        let answered = answered_with(AdminRequest::BeginBackup, body);
        let said = answered.unwrap_err().to_string();
        assert!(said.contains(expected), "{expected}: {said}");
    }
    let fine = answered_with(AdminRequest::BeginBackup, begun(16, 0, 32));
    assert!(matches!(
        fine,
        Ok(Event::Answer {
            answer: Ok(AdminAnswer::Begun(Begun { topic: None, .. })),
            ..
        })
    ));
}
