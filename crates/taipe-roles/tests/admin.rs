use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, Lsn};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Access, Audited, Capabilities, Change, MemoryRegistry, Operation, PublicKey, Refusal,
    RegistryRead, RegistryWrite, TopicState,
};
use taipe_roles::Mode;
use taipe_roles::admin::{Admin, Stamp};
use taipe_roles::handover::{Batches, MemoryHandover, Outcome, Outcomes};
use taipe_wire::admin::{
    AdminAnswer, AdminRequest, Begun, Failure, Listed, OperationRefusal, PAGE,
};

const SERVER_KEY: [u8; 32] = [42; 32];
const STAMP: Stamp = Stamp {
    uid: Some(1000),
    at: Timestamp(1_700_000_000_000),
};

/// Outcomes of which the ingest worker recorded none.
struct NoOutcomes;

impl Outcomes for NoOutcomes {
    fn outcome(
        &self,
        _: taipe_core::registry::OperationId,
        _: Option<TopicId>,
    ) -> Result<Option<Outcome>, taipe_core::log::StorageError> {
        Ok(None)
    }
}

fn answer(registry: &mut MemoryRegistry, request: AdminRequest) -> Result<AdminAnswer, Failure> {
    Admin::new(registry, &NoOutcomes, SERVER_KEY, Mode::Serving).answer(request, STAMP)
}

fn create(registry: &mut MemoryRegistry, name: &str) -> TopicId {
    match answer(registry, AdminRequest::CreateTopic { name: name.into() }) {
        Ok(AdminAnswer::Topic(topic)) => topic.id,
        other => panic!("{other:?}"),
    }
}

fn refused(refusal: Refusal) -> Result<AdminAnswer, Failure> {
    Err(Failure::Refused(Some(refusal)))
}

#[test]
fn topics_are_created_renamed_and_deleted_by_name() {
    let mut registry = MemoryRegistry::new();
    let id = create(&mut registry, "work");
    assert_eq!(
        answer(
            &mut registry,
            AdminRequest::CreateTopic {
                name: "work".into()
            }
        ),
        refused(Refusal::TopicNameTaken)
    );
    let renamed = answer(
        &mut registry,
        AdminRequest::RenameTopic {
            name: "work".into(),
            new_name: "jobs".into(),
        },
    );
    assert!(
        matches!(renamed, Ok(AdminAnswer::Topic(topic)) if topic.id == id && topic.name == "jobs")
    );
    assert_eq!(
        answer(
            &mut registry,
            AdminRequest::DeleteTopic {
                name: "work".into()
            }
        ),
        refused(Refusal::UnknownTopic)
    );
    let deleted = answer(
        &mut registry,
        AdminRequest::DeleteTopic {
            name: "jobs".into(),
        },
    );
    assert!(
        matches!(deleted, Ok(AdminAnswer::Topic(topic)) if topic.id == id && topic.is_deleted())
    );
    let snapshot = registry.registry().unwrap();
    assert!(snapshot.topic(id).unwrap().is_deleted());
    assert_ne!(create(&mut registry, "jobs"), id);
}

#[test]
fn an_issued_credential_makes_its_identity_known_to_the_server() {
    let mut registry = MemoryRegistry::new();
    let topic = create(&mut registry, "work");
    let issued = answer(
        &mut registry,
        AdminRequest::IssueIdentity {
            name: "laptop".into(),
            capabilities: Capabilities::WRITE,
            topic: Some("work".into()),
        },
    );
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(issued.server_key, SERVER_KEY);
    assert_eq!(issued.identity.topic, Some(topic));
    assert_eq!(issued.identity.key, PublicKey::of(&issued.private_key));
    let snapshot = registry.registry().unwrap();
    assert_eq!(
        snapshot.identity_by_key(&issued.identity.key),
        Some(&issued.identity)
    );
    assert_eq!(
        snapshot.authorize(issued.identity.id, Access::Write),
        Ok(topic)
    );
    assert!(
        snapshot
            .authorize(issued.identity.id, Access::Read)
            .is_err()
    );

    let other = answer(
        &mut registry,
        AdminRequest::IssueIdentity {
            name: "desktop".into(),
            capabilities: Capabilities::WRITE,
            topic: Some("work".into()),
        },
    );
    let Ok(AdminAnswer::Issued(other)) = other else {
        panic!("{other:?}");
    };
    assert_ne!(other.private_key, issued.private_key);
    assert_ne!(other.identity.id, issued.identity.id);
    assert_eq!(
        answer(
            &mut registry,
            AdminRequest::IssueIdentity {
                name: "phone".into(),
                capabilities: Capabilities::WRITE,
                topic: Some("nowhere".into()),
            }
        ),
        refused(Refusal::UnknownTopic)
    );
}

#[test]
fn a_grant_takes_the_clients_key_and_refuses_weak_or_reused_ones() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    let grant = |name: &str, key| AdminRequest::GrantIdentity {
        name: name.into(),
        key,
        capabilities: Capabilities {
            read: true,
            search: true,
            ..Capabilities::NONE
        },
        topic: Some("work".into()),
    };
    let key = PublicKey::of(&[7; 32]);
    let granted = answer(&mut registry, grant("agent", key));
    assert!(matches!(granted, Ok(AdminAnswer::Identity(identity)) if identity.key == key));
    assert_eq!(
        answer(&mut registry, grant("again", key)),
        refused(Refusal::KeyTaken)
    );
    assert_eq!(
        answer(&mut registry, grant("weak", PublicKey([0; 32]))),
        refused(Refusal::SmallOrderKey)
    );
    assert_eq!(
        answer(&mut registry, grant("agent", PublicKey::of(&[8; 32]))),
        refused(Refusal::IdentityNameTaken)
    );
}

#[test]
fn capabilities_change_and_a_revoked_identity_is_gone_by_name() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    let key = PublicKey::of(&[7; 32]);
    let granted = answer(
        &mut registry,
        AdminRequest::GrantIdentity {
            name: "agent".into(),
            key,
            capabilities: Capabilities::READ,
            topic: Some("work".into()),
        },
    );
    let Ok(AdminAnswer::Identity(identity)) = granted else {
        panic!("{granted:?}");
    };
    let set = answer(
        &mut registry,
        AdminRequest::SetCapabilities {
            name: "agent".into(),
            capabilities: Capabilities::WRITE,
        },
    );
    assert!(
        matches!(set, Ok(AdminAnswer::Identity(set)) if set.capabilities == Capabilities::WRITE)
    );
    assert!(
        registry
            .registry()
            .unwrap()
            .authorize(identity.id, Access::Write)
            .is_ok()
    );
    let revoked = answer(
        &mut registry,
        AdminRequest::RevokeIdentity {
            name: "agent".into(),
        },
    );
    assert!(matches!(revoked, Ok(AdminAnswer::Identity(revoked)) if revoked.revoked));
    assert!(
        registry
            .registry()
            .unwrap()
            .authorize(identity.id, Access::Write)
            .is_err()
    );
    assert_eq!(
        answer(
            &mut registry,
            AdminRequest::RevokeIdentity {
                name: "agent".into()
            }
        ),
        refused(Refusal::UnknownIdentity)
    );
}

#[test]
fn lists_come_a_page_at_a_time_in_id_order() {
    let mut registry = MemoryRegistry::new();
    for n in 0..=PAGE {
        create(&mut registry, &format!("t{n}"));
    }
    let list = |registry: &mut MemoryRegistry, after| match answer(
        registry,
        AdminRequest::ListTopics { after },
    ) {
        Ok(AdminAnswer::Topics(listed)) => listed,
        other => panic!("{other:?}"),
    };
    let first = list(&mut registry, None);
    assert_eq!(first.items.len(), PAGE);
    assert!(first.more);
    assert!(first.items.windows(2).all(|pair| pair[0].id < pair[1].id));
    let second = list(&mut registry, first.items.last().map(|topic| topic.id));
    assert_eq!(second.items.len(), 1);
    assert!(!second.more);
    assert!(second.items[0].id > first.items[PAGE - 1].id);

    let identities = answer(
        &mut registry,
        AdminRequest::ListIdentities {
            after: Some(IdentityId([0; 16])),
        },
    );
    assert_eq!(
        identities,
        Ok(AdminAnswer::Identities(Listed {
            items: Vec::new(),
            more: false
        }))
    );
}

#[test]
fn the_audit_log_records_who_made_each_change_and_when() {
    let mut registry = MemoryRegistry::new();
    let id = create(&mut registry, "work");
    Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Serving)
        .answer(
            AdminRequest::RenameTopic {
                name: "work".into(),
                new_name: "jobs".into(),
            },
            Stamp {
                uid: None,
                at: Timestamp(5),
            },
        )
        .unwrap();
    let audit = answer(&mut registry, AdminRequest::ReadAudit { after: 0 });
    let Ok(AdminAnswer::Audit(listed)) = audit else {
        panic!("{audit:?}");
    };
    assert!(!listed.more);
    let records: Vec<_> = listed
        .items
        .iter()
        .map(|record| (record.seq, record.at, record.uid, record.change.clone()))
        .collect();
    assert_eq!(
        records,
        [
            (
                1,
                STAMP.at,
                STAMP.uid,
                Change::CreateTopic {
                    id,
                    name: "work".into()
                }
            ),
            (
                2,
                Timestamp(5),
                None,
                Change::RenameTopic {
                    id,
                    name: "jobs".into()
                }
            ),
        ]
    );
    let after = answer(&mut registry, AdminRequest::ReadAudit { after: 1 });
    assert!(matches!(after, Ok(AdminAnswer::Audit(listed)) if listed.items.len() == 1));
}

fn refused_as(refusal: OperationRefusal) -> Result<AdminAnswer, Failure> {
    Err(Failure::Operation(Some(refusal)))
}

fn begun(answer: Result<AdminAnswer, Failure>) -> Begun {
    match answer {
        Ok(AdminAnswer::Begun(begun)) => begun,
        other => panic!("{other:?}"),
    }
}

fn recorded(registry: &MemoryRegistry) -> Option<Operation> {
    registry.reader().refresh().unwrap().unwrap().operation()
}

const END: End = End {
    lsn: Lsn(4),
    topic_chain: Digest::from_bytes([4; 32]),
};

#[test]
fn a_backup_is_begun_once_per_connection_and_ends_with_it() {
    let mut registry = MemoryRegistry::new();
    let watched = registry.reader();
    let mut admin = Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Serving);
    assert!(!admin.holds_operation());
    let begun = begun(admin.answer(AdminRequest::BeginBackup, STAMP));
    assert!(admin.holds_operation());
    assert_eq!(begun.topic, None);
    assert_eq!(
        admin.answer(AdminRequest::BeginBackup, STAMP),
        refused_as(OperationRefusal::InProgress)
    );
    assert_eq!(
        admin.answer(AdminRequest::CreateTopic { name: "t".into() }, STAMP),
        refused_as(OperationRefusal::ChangeInOperation)
    );
    assert!(matches!(
        admin.answer(AdminRequest::ReadAudit { after: 0 }, STAMP),
        Ok(AdminAnswer::Audit(_))
    ));
    assert_eq!(
        admin.answer(AdminRequest::CompleteArchiving { end: END }, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    let mut watched = watched;
    let seen = watched.refresh().unwrap().unwrap().operation();
    assert_eq!(seen.map(Operation::id), Some(begun.operation));
    drop(admin);
    assert_eq!(recorded(&registry), None);
}

#[test]
fn an_archiving_begins_for_a_live_topic_and_completes_with_its_end() {
    let mut registry = MemoryRegistry::new();
    let id = create(&mut registry, "work");
    let mut admin = Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Serving);
    assert_eq!(
        admin.answer(
            AdminRequest::BeginArchiving {
                name: "none".into()
            },
            STAMP
        ),
        refused(Refusal::UnknownTopic)
    );
    assert_eq!(
        admin.answer(AdminRequest::CompleteUnarchiving, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    let begun = begun(admin.answer(
        AdminRequest::BeginArchiving {
            name: "work".into(),
        },
        STAMP,
    ));
    assert_eq!((begun.topic, begun.archived_end), (Some(id), None));
    assert_eq!(
        admin.answer(AdminRequest::CompleteUnarchiving, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    let archived = admin.answer(AdminRequest::CompleteArchiving { end: END }, STAMP);
    assert!(matches!(
        archived,
        Ok(AdminAnswer::Topic(topic)) if topic.state == TopicState::Archived(END)
    ));
    assert!(!admin.holds_operation());
    assert_eq!(
        admin.answer(
            AdminRequest::BeginArchiving {
                name: "work".into()
            },
            STAMP
        ),
        refused(Refusal::TopicArchived)
    );
    drop(admin);
    assert_eq!(recorded(&registry), None);
}

#[test]
fn an_unarchiving_begins_for_an_archived_topic_with_its_end_and_completes_once_stored() {
    let mut registry = MemoryRegistry::new();
    let id = create(&mut registry, "work");
    let outcomes = MemoryHandover::default();
    let mut recording = outcomes.clone();
    let mut admin = Admin::new(&mut registry, &outcomes, SERVER_KEY, Mode::Serving);
    assert_eq!(
        admin.answer(
            AdminRequest::BeginUnarchiving {
                name: "work".into()
            },
            STAMP
        ),
        refused(Refusal::TopicNotArchived)
    );
    assert_eq!(
        admin.answer(
            AdminRequest::BeginUnarchiving {
                name: "none".into()
            },
            STAMP
        ),
        refused(Refusal::UnknownTopic)
    );
    begun(admin.answer(
        AdminRequest::BeginArchiving {
            name: "work".into(),
        },
        STAMP,
    ));
    admin
        .answer(AdminRequest::CompleteArchiving { end: END }, STAMP)
        .unwrap();
    let begun = begun(admin.answer(
        AdminRequest::BeginUnarchiving {
            name: "work".into(),
        },
        STAMP,
    ));
    assert_eq!((begun.topic, begun.archived_end), (Some(id), Some(END)));
    assert_eq!(
        admin.answer(AdminRequest::CompleteArchiving { end: END }, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    let not_stored = refused_as(OperationRefusal::NotStored);
    assert_eq!(
        admin.answer(AdminRequest::CompleteUnarchiving, STAMP),
        not_stored
    );
    let elsewhere = End {
        lsn: Lsn(END.lsn.0 + 1),
        ..END
    };
    for (end, completes) in [(None, false), (Some(elsewhere), false), (Some(END), true)] {
        let stored = Outcome::Stored { number: 0, end };
        recording
            .record(begun.operation, Some(id), &stored)
            .unwrap();
        let unarchived = admin.answer(AdminRequest::CompleteUnarchiving, STAMP);
        if completes {
            assert!(matches!(
                unarchived,
                Ok(AdminAnswer::Topic(topic)) if topic.state == TopicState::Live
            ));
        } else {
            assert_eq!(unarchived, not_stored, "{end:?}");
        }
    }
    assert!(!admin.holds_operation());
}

#[test]
fn a_restore_and_replays_are_taken_only_in_restore_mode_on_an_empty_audit_log() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Serving);
    assert_eq!(
        admin.answer(AdminRequest::BeginRestore, STAMP),
        refused_as(OperationRefusal::NotRestoreMode)
    );
    assert_eq!(
        admin.answer(
            AdminRequest::Replay {
                records: Vec::new()
            },
            STAMP
        ),
        refused_as(OperationRefusal::NoOperation)
    );
    drop(admin);

    let records: Vec<Audited> = (1..=2u8)
        .map(|n| Audited {
            seq: u64::from(n),
            at: Timestamp(i64::from(n)),
            uid: Some(7),
            change: Change::CreateTopic {
                id: TopicId([n; 16]),
                name: format!("t{n}"),
            },
        })
        .collect();
    let mut admin = Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Restore);
    for refused_in_restore_mode in [
        AdminRequest::BeginBackup,
        AdminRequest::BeginArchiving { name: "t1".into() },
        AdminRequest::BeginUnarchiving { name: "t1".into() },
        AdminRequest::CreateTopic { name: "t".into() },
    ] {
        assert_eq!(
            admin.answer(refused_in_restore_mode, STAMP),
            refused_as(OperationRefusal::RestoreMode)
        );
    }
    begun(admin.answer(AdminRequest::BeginRestore, STAMP));
    assert_eq!(
        admin.answer(
            AdminRequest::Replay {
                records: Vec::new()
            },
            STAMP
        ),
        Ok(AdminAnswer::Replayed { last: 0 })
    );
    assert_eq!(
        admin.answer(
            AdminRequest::Replay {
                records: records.clone()
            },
            STAMP
        ),
        Ok(AdminAnswer::Replayed { last: 2 })
    );
    assert_eq!(
        admin.answer(
            AdminRequest::Replay {
                records: records[..1].to_vec()
            },
            STAMP
        ),
        refused(Refusal::OutOfOrder)
    );
    assert_eq!(
        admin.answer(
            AdminRequest::Replay {
                records: Vec::new()
            },
            STAMP
        ),
        Ok(AdminAnswer::Replayed { last: 2 })
    );
    drop(admin);
    assert_eq!(registry.audit(0, 10).unwrap(), records);

    let mut admin = Admin::new(&mut registry, &NoOutcomes, SERVER_KEY, Mode::Restore);
    assert_eq!(
        admin.answer(AdminRequest::BeginRestore, STAMP),
        refused_as(OperationRefusal::AuditNotEmpty)
    );
}
