use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, MAX_NAME_BYTES, PublicKey, Refusal, Topic, TopicState,
};
use taipe_proto::admin::v1::{self, AdminClientMessage, admin_client_message, admin_request};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, AdminServer, Error, Event, Failure, Issued, Listed,
    PAGE, Reason, Reply, SendError,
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
        state: match n % 3 {
            0 => TopicState::Live,
            1 => TopicState::Archived(End {
                lsn: Lsn(u64::MAX),
                topic_chain: Digest::from_bytes([n; 32]),
            }),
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
            admin: true,
        },
        topic: Some(TopicId([n; 16])),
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
            topic: Some(TopicId([n; 16])),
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
            topic: Some("work".into()),
        },
        AdminRequest::IssueIdentity {
            name: "web".into(),
            capabilities: Capabilities::ADMIN,
            topic: None,
        },
        AdminRequest::GrantIdentity {
            name: "agent".into(),
            key: PublicKey([9; 32]),
            capabilities: Capabilities {
                read: true,
                search: true,
                ..Capabilities::NONE
            },
            topic: Some("work".into()),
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
    ]
}

/// Returns an answer that fits `request`, each list a full page of the
/// longest names.
fn answer_to(request: &AdminRequest) -> AdminAnswer {
    let page = |n: usize| 0..u8::try_from(n).unwrap();
    match request {
        AdminRequest::CreateTopic { .. }
        | AdminRequest::RenameTopic { .. }
        | AdminRequest::DeleteTopic { .. } => AdminAnswer::Topic(topic(1)),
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
        Refusal::IdentityExists,
        Refusal::IdentityNameTaken,
        Refusal::KeyTaken,
        Refusal::SmallOrderKey,
        Refusal::UnknownIdentity,
        Refusal::IdentityRevoked,
        Refusal::NoCapabilities,
        Refusal::TopicRequired,
        Refusal::TopicNotAllowed,
        Refusal::OutOfOrder,
    ];
    let failures = refusals
        .into_iter()
        .map(|refusal| Failure::Refused(Some(refusal)))
        .chain([
            Failure::Unavailable,
            Failure::Unsupported,
            Failure::Invalid("why".into()),
            Failure::Unspecified,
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
