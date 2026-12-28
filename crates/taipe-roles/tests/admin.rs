use taipe_core::index::Timestamp;
use taipe_core::log::StorageError;
use taipe_core::log::{Digest, End, Lsn};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Access, Audited, BeginError, Capabilities, Change, ChangeError, MAX_FIRST_ALLOWANCES,
    MemoryRegistry, Operation, PublicKey, Refusal, Registry, RegistryRead, RegistryWrite,
    TopicState,
};
use taipe_roles::Mode;
use taipe_roles::admin::{Admin, Stamp};
use taipe_wire::admin::{
    AdminAnswer, AdminRequest, Begun, Failure, Granted, Listed, OperationRefusal, PAGE,
};

mod reported;
mod seeded;

use reported::Log;
use seeded::Seeded;

const SERVER_KEY: [u8; 32] = [42; 32];
const STAMP: Stamp = Stamp {
    uid: Some(1000),
    at: Timestamp(1_700_000_000_000),
};

fn answer(registry: &mut MemoryRegistry, request: AdminRequest) -> Result<AdminAnswer, Failure> {
    Admin::new(registry, SERVER_KEY, Mode::Serving, &taipe_wire::OsRandom).answer(request, STAMP)
}

fn create(registry: &mut MemoryRegistry, name: &str) -> TopicId {
    match answer(registry, AdminRequest::CreateTopic { name: name.into() }) {
        Ok(AdminAnswer::Topic(topic)) => topic.id,
        other => panic!("{other:?}"),
    }
}

/// Returns a random source that draws the same bytes in every run.
fn seeded() -> Seeded {
    Seeded(std::sync::atomic::AtomicU64::new(0))
}

/// Answers `request` as [`answer`] does, drawing from `random`.
fn answer_from(
    random: &Seeded,
    registry: &mut MemoryRegistry,
    request: AdminRequest,
) -> Result<AdminAnswer, Failure> {
    Admin::new(registry, SERVER_KEY, Mode::Serving, random).answer(request, STAMP)
}

/// Creates a topic as [`create`] does, drawing from `random`.
fn create_from(random: &Seeded, registry: &mut MemoryRegistry, name: &str) -> TopicId {
    match answer_from(
        random,
        registry,
        AdminRequest::CreateTopic { name: name.into() },
    ) {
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

/// Returns the request that issues `name`, writing `write_topic` or
/// allowed `allowances`, and holding `list` if `list`.
fn issue(
    name: &str,
    write_topic: Option<&str>,
    allowances: &[(&str, Capabilities)],
    list: bool,
) -> AdminRequest {
    AdminRequest::IssueIdentity {
        name: name.into(),
        write_topic: write_topic.map(Into::into),
        allowances: allowances
            .iter()
            .map(|(topic, capabilities)| ((*topic).into(), *capabilities))
            .collect(),
        list,
        replace: false,
    }
}

/// Returns the request that grants `name` holding `key`, allowed
/// `allowances`, and holding `list` if `list`.
fn grant(
    name: &str,
    key: PublicKey,
    allowances: &[(&str, Capabilities)],
    list: bool,
) -> AdminRequest {
    let AdminRequest::IssueIdentity {
        name,
        write_topic,
        allowances,
        list,
        replace,
    } = issue(name, None, allowances, list)
    else {
        unreachable!("issue makes an IssueIdentity");
    };
    AdminRequest::GrantIdentity {
        name,
        key,
        write_topic,
        allowances,
        list,
        replace,
    }
}

/// Returns `request`, an issue or a grant, asking to replace.
fn replacing(request: AdminRequest) -> AdminRequest {
    match request {
        AdminRequest::IssueIdentity {
            name,
            write_topic,
            allowances,
            list,
            ..
        } => AdminRequest::IssueIdentity {
            name,
            write_topic,
            allowances,
            list,
            replace: true,
        },
        AdminRequest::GrantIdentity {
            name,
            key,
            write_topic,
            allowances,
            list,
            ..
        } => AdminRequest::GrantIdentity {
            name,
            key,
            write_topic,
            allowances,
            list,
            replace: true,
        },
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_issued_credential_makes_its_identity_known_to_the_server() {
    let mut registry = MemoryRegistry::new();
    let topic = create(&mut registry, "work");
    let issued = answer(&mut registry, issue("laptop", Some("work"), &[], false));
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(issued.server_key, SERVER_KEY);
    assert_eq!(issued.identity.write_topic, Some(topic));
    assert_eq!(issued.identity.key, PublicKey::of(&issued.private_key));
    let snapshot = registry.registry().unwrap();
    assert_eq!(
        snapshot.identity_by_key(&issued.identity.key),
        Some(&issued.identity)
    );
    assert_eq!(
        snapshot.authorize(issued.identity.id, Access::Write, None),
        Ok(topic)
    );
    assert!(
        snapshot
            .authorize(issued.identity.id, Access::Read, Some(topic))
            .is_err()
    );

    let other = answer(&mut registry, issue("desktop", Some("work"), &[], false));
    let Ok(AdminAnswer::Issued(other)) = other else {
        panic!("{other:?}");
    };
    assert_ne!(other.private_key, issued.private_key);
    assert_ne!(other.identity.id, issued.identity.id);
    assert_eq!(
        answer(&mut registry, issue("phone", Some("nowhere"), &[], false)),
        refused(Refusal::UnknownTopic)
    );
}

#[test]
fn an_identity_is_added_with_its_first_allowances_and_list_in_one_change() {
    let mut registry = MemoryRegistry::new();
    let a = create(&mut registry, "a");
    let b = create(&mut registry, "b");
    let before = registry.audit(0, 100).unwrap().len();
    let issued = answer(
        &mut registry,
        issue(
            "agent",
            None,
            &[("a", Capabilities::READ), ("b", Capabilities::SEARCH)],
            true,
        ),
    );
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(
        issued.identity.allowances,
        [(a, Capabilities::READ), (b, Capabilities::SEARCH)].into()
    );
    assert!(issued.identity.list);
    assert_eq!(issued.identity.write_topic, None);
    let audit = registry.audit(0, 100).unwrap();
    assert_eq!(audit.len(), before + 1);
    let Change::AddIdentity { allowances, .. } = &audit[before].change else {
        panic!("{audit:?}");
    };
    assert_eq!(
        allowances,
        &[(a, Capabilities::READ), (b, Capabilities::SEARCH)].into()
    );
    let snapshot = registry.registry().unwrap();
    assert_eq!(
        snapshot.authorize(issued.identity.id, Access::Read, Some(a)),
        Ok(a)
    );
    assert_eq!(
        snapshot.authorize(issued.identity.id, Access::Search, Some(b)),
        Ok(b)
    );

    let lister = answer(
        &mut registry,
        grant("lister", PublicKey::of(&[9; 32]), &[], true),
    );
    assert!(matches!(lister, Ok(AdminAnswer::Granted(granted)) if granted.identity.list));
    for (request, refusal) in [
        (issue("refused", None, &[], false), Refusal::NoCapabilities),
        (
            issue("refused", None, &[("a", Capabilities::NONE)], false),
            Refusal::NoCapabilities,
        ),
        (
            issue("refused", Some("a"), &[], true),
            Refusal::WriteIdentity,
        ),
        (
            issue(
                "refused",
                None,
                &[("a", Capabilities::READ), ("c", Capabilities::READ)],
                false,
            ),
            Refusal::UnknownTopic,
        ),
    ] {
        assert_eq!(answer(&mut registry, request), refused(refusal));
    }
}

#[test]
fn a_grant_takes_the_clients_key_and_refuses_weak_or_reused_ones() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    let grant = |name: &str, key| grant(name, key, &[("work", Capabilities::ALL)], false);
    let key = PublicKey::of(&[7; 32]);
    let granted = answer(&mut registry, grant("agent", key));
    let Ok(AdminAnswer::Granted(granted)) = granted else {
        panic!("{granted:?}");
    };
    assert_eq!(granted.identity.key, key);
    assert_eq!(granted.server_key, SERVER_KEY);
    assert_eq!(
        registry.registry().unwrap().identity_by_key(&key),
        Some(&granted.identity)
    );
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
fn allowances_change_by_name_and_a_revoked_identity_is_gone_by_name() {
    let mut registry = MemoryRegistry::new();
    let work = create(&mut registry, "work");
    let play = create(&mut registry, "play");
    let key = PublicKey::of(&[7; 32]);
    let granted = answer(
        &mut registry,
        grant("agent", key, &[("work", Capabilities::READ)], false),
    );
    let Ok(AdminAnswer::Granted(Granted { identity, .. })) = granted else {
        panic!("{granted:?}");
    };
    let allow = |topic: Option<&str>, capabilities| AdminRequest::Allow {
        name: "agent".into(),
        allowance: topic.map(|topic| (topic.into(), capabilities)),
    };
    let disallow = |topic: Option<&str>| AdminRequest::Disallow {
        name: "agent".into(),
        topic: topic.map(Into::into),
    };
    assert!(matches!(
        answer(&mut registry, allow(Some("play"), Capabilities::SEARCH)),
        Ok(AdminAnswer::Identity(changed)) if changed.allowances.len() == 2 && !changed.list
    ));
    assert!(matches!(
        answer(&mut registry, allow(None, Capabilities::NONE)),
        Ok(AdminAnswer::Identity(changed)) if changed.list
    ));
    let snapshot = registry.registry().unwrap();
    assert_eq!(
        snapshot.authorize(identity.id, Access::Search, Some(play)),
        Ok(play)
    );
    let allowances = |registry: &MemoryRegistry| {
        registry
            .registry()
            .unwrap()
            .identity(identity.id)
            .unwrap()
            .allowances
            .clone()
    };
    assert_eq!(
        allowances(&registry),
        [(work, Capabilities::READ), (play, Capabilities::SEARCH)].into()
    );
    assert!(matches!(
        answer(&mut registry, disallow(Some("work"))),
        Ok(AdminAnswer::Identity(changed)) if changed.list
    ));
    assert!(matches!(
        answer(&mut registry, disallow(None)),
        Ok(AdminAnswer::Identity(changed)) if !changed.list
    ));
    assert_eq!(
        answer(&mut registry, disallow(None)),
        refused(Refusal::NotHeld)
    );
    assert_eq!(
        answer(&mut registry, disallow(Some("nowhere"))),
        refused(Refusal::UnknownTopic)
    );
    assert_eq!(
        answer(&mut registry, allow(Some("nowhere"), Capabilities::READ)),
        refused(Refusal::UnknownTopic)
    );
    assert_eq!(allowances(&registry), [(play, Capabilities::SEARCH)].into());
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
            .authorize(identity.id, Access::Search, Some(play))
            .is_err()
    );
    for request in [
        AdminRequest::RevokeIdentity {
            name: "agent".into(),
        },
        allow(None, Capabilities::NONE),
        disallow(Some("play")),
    ] {
        assert_eq!(
            answer(&mut registry, request),
            refused(Refusal::UnknownIdentity)
        );
    }
}

#[test]
fn an_identitys_allowances_come_a_page_at_a_time_in_topic_id_order() {
    let mut registry = MemoryRegistry::new();
    for n in 0..=PAGE {
        create(&mut registry, &format!("t{n}"));
    }
    let granted = answer(
        &mut registry,
        grant("agent", PublicKey::of(&[7; 32]), &[], true),
    );
    let Ok(AdminAnswer::Granted(Granted { identity, .. })) = granted else {
        panic!("{granted:?}");
    };
    for n in 0..=PAGE {
        let allow = AdminRequest::Allow {
            name: "agent".into(),
            allowance: Some((format!("t{n}"), Capabilities::READ)),
        };
        answer(&mut registry, allow).unwrap();
    }
    let list = |registry: &mut MemoryRegistry, identity, after| match answer(
        registry,
        AdminRequest::ListAllowances { identity, after },
    ) {
        Ok(AdminAnswer::Allowances(listed)) => listed,
        other => panic!("{other:?}"),
    };
    let first = list(&mut registry, identity.id, None);
    assert_eq!(first.items.len(), PAGE);
    assert!(first.more);
    assert!(first.items.windows(2).all(|pair| pair[0].0 < pair[1].0));
    let second = list(
        &mut registry,
        identity.id,
        first.items.last().map(|(topic, _)| *topic),
    );
    assert_eq!(second.items.len(), 1);
    assert!(!second.more);
    assert!(second.items[0].0 > first.items[PAGE - 1].0);
    assert_eq!(second.items[0].1, Capabilities::READ);
    assert_eq!(
        list(&mut registry, IdentityId([0; 16]), None),
        Listed {
            items: vec![],
            more: false
        }
    );
    answer(
        &mut registry,
        AdminRequest::RevokeIdentity {
            name: "agent".into(),
        },
    )
    .unwrap();
    assert_eq!(list(&mut registry, identity.id, None).items.len(), PAGE);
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
    Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    )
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
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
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
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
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
fn an_unarchiving_begins_for_an_archived_topic_with_its_end_and_completes_with_no_outcome() {
    let mut registry = MemoryRegistry::new();
    let id = create(&mut registry, "work");
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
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
    let Ok(AdminAnswer::Topic(topic)) = admin.answer(AdminRequest::CompleteUnarchiving, STAMP)
    else {
        panic!("not completed");
    };
    assert_eq!(
        topic.state,
        TopicState::Live {
            unarchived: Some(END)
        }
    );
    assert!(!admin.holds_operation());
    drop(admin);
    assert_eq!(
        registry.reader().refresh().unwrap().unwrap().topic(id),
        Some(&topic)
    );
}

#[test]
fn a_restore_and_replays_are_taken_only_in_restore_mode() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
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
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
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

    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    assert_eq!(
        admin.answer(AdminRequest::BeginRestore, STAMP),
        refused(Refusal::RestoreBegun)
    );
}

fn replay(admin: &mut Admin<'_>, records: Vec<Audited>) -> Result<AdminAnswer, Failure> {
    admin.answer(AdminRequest::Replay { records }, STAMP)
}

fn created(seq: u8) -> Audited {
    Audited {
        seq: u64::from(seq),
        at: Timestamp(i64::from(seq)),
        uid: None,
        change: Change::CreateTopic {
            id: TopicId([seq; 16]),
            name: format!("t{seq}"),
        },
    }
}

#[test]
fn a_second_restore_is_refused_after_one_that_replayed_nothing_and_ended() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    begun(admin.answer(AdminRequest::BeginRestore, STAMP));
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        Ok(AdminAnswer::Replayed { last: 0 })
    );
    drop(admin);
    let before = registry.registry().unwrap();
    assert_eq!(before.operation(), None);

    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    assert_eq!(
        admin.answer(AdminRequest::BeginRestore, STAMP),
        refused(Refusal::RestoreBegun)
    );
    assert!(!admin.holds_operation());
    assert_eq!(
        replay(&mut admin, vec![created(1)]),
        refused_as(OperationRefusal::NoOperation)
    );
    drop(admin);
    assert_eq!(registry.registry().unwrap(), before);
    assert_eq!(registry.audit(0, 10).unwrap(), []);
}

#[test]
fn a_restore_cut_short_before_its_replay_ended_still_refuses_another() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    begun(admin.answer(AdminRequest::BeginRestore, STAMP));
    drop(admin);
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    assert_eq!(
        admin.answer(AdminRequest::BeginRestore, STAMP),
        refused(Refusal::RestoreBegun)
    );
}

#[test]
fn no_replay_is_taken_once_the_replay_ended() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    begun(admin.answer(AdminRequest::BeginRestore, STAMP));
    assert_eq!(
        replay(&mut admin, vec![created(1)]),
        Ok(AdminAnswer::Replayed { last: 1 })
    );
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        Ok(AdminAnswer::Replayed { last: 1 })
    );
    assert_eq!(
        replay(&mut admin, vec![created(2)]),
        refused(Refusal::ReplayEnded)
    );
    assert_eq!(
        replay(&mut admin, Vec::new()),
        refused(Refusal::ReplayEnded)
    );
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        Ok(AdminAnswer::Replayed { last: 1 })
    );
    assert!(admin.holds_operation());
    drop(admin);
    assert_eq!(registry.audit(0, 10).unwrap(), [created(1)]);
}

#[test]
fn the_replay_is_not_ended_outside_a_restore() {
    let mut registry = MemoryRegistry::new();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    begun(admin.answer(AdminRequest::BeginBackup, STAMP));
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        refused_as(OperationRefusal::NoOperation)
    );
    drop(admin);
    assert_eq!(registry.registry().unwrap().restore(), None);
}

/// A registry whose replay cannot be ended.
struct Unendable(MemoryRegistry);

impl RegistryWrite for Unendable {
    fn registry(&self) -> Result<Registry, StorageError> {
        self.0.registry()
    }

    fn apply_all_by(
        &mut self,
        changes: &[Change],
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        self.0.apply_all_by(changes, at, uid)
    }

    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError> {
        self.0.audit(after, limit)
    }

    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError> {
        self.0.replay(records)
    }

    fn end_replay(&mut self) -> Result<u64, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn begin(&mut self, operation: Operation) -> Result<(), BeginError> {
        self.0.begin(operation)
    }

    fn end_operation(&mut self) -> Result<(), StorageError> {
        self.0.end_operation()
    }
}

#[test]
fn a_replay_whose_end_cannot_be_recorded_is_answered_unavailable() {
    let mut registry = Unendable(MemoryRegistry::new());
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    begun(admin.answer(AdminRequest::BeginRestore, STAMP));
    assert_eq!(
        admin.answer(AdminRequest::EndReplay, STAMP),
        Err(Failure::Unavailable)
    );
    assert!(admin.holds_operation());
}

/// A registry that cannot be read while `changed`, which applying a change
/// sets.
struct UnreadableOnceChanged {
    registry: MemoryRegistry,
    changed: bool,
}

impl RegistryWrite for UnreadableOnceChanged {
    fn registry(&self) -> Result<Registry, StorageError> {
        if self.changed {
            return Err(StorageError::new("the disk is gone"));
        }
        self.registry.registry()
    }

    fn apply_all_by(
        &mut self,
        changes: &[Change],
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        self.registry.apply_all_by(changes, at, uid)?;
        self.changed = true;
        Ok(())
    }

    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError> {
        self.registry.audit(after, limit)
    }

    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError> {
        self.registry.replay(records)
    }

    fn end_replay(&mut self) -> Result<u64, StorageError> {
        self.registry.end_replay()
    }

    fn begin(&mut self, operation: Operation) -> Result<(), BeginError> {
        self.registry.begin(operation)
    }

    fn end_operation(&mut self) -> Result<(), StorageError> {
        self.registry.end_operation()
    }
}

#[test]
fn an_identity_added_is_answered_though_the_registry_cannot_be_read_after() {
    let mut memory = MemoryRegistry::new();
    let random = seeded();
    create_from(&random, &mut memory, "work");
    let mut registry = UnreadableOnceChanged {
        registry: memory,
        changed: false,
    };
    let issued = Admin::new(&mut registry, SERVER_KEY, Mode::Serving, &random)
        .answer(issue("laptop", Some("work"), &[], false), STAMP);
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(issued.identity.key, PublicKey::of(&issued.private_key));
    registry.changed = false;
    let key = PublicKey::of(&[7; 32]);
    let granted = Admin::new(&mut registry, SERVER_KEY, Mode::Serving, &random).answer(
        grant("agent", key, &[("work", Capabilities::READ)], true),
        STAMP,
    );
    let Ok(AdminAnswer::Granted(granted)) = granted else {
        panic!("{granted:?}");
    };
    let snapshot = registry.registry.registry().unwrap();
    assert_eq!(
        snapshot.identity_by_key(&issued.identity.key),
        Some(&issued.identity)
    );
    assert_eq!(snapshot.identity_by_key(&key), Some(&granted.identity));
}

/// A random source that always fails.
struct Failing;

impl taipe_wire::Random for Failing {
    fn fill(&self, _: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
        Err(taipe_wire::RandomError("no entropy".to_owned()))
    }
}

#[test]
fn a_request_that_draws_an_id_or_a_key_is_answered_unavailable_without_randomness() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    create(&mut registry, "old");
    let mut archiving = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
    begun(archiving.answer(AdminRequest::BeginArchiving { name: "old".into() }, STAMP));
    archiving
        .answer(AdminRequest::CompleteArchiving { end: END }, STAMP)
        .unwrap();
    drop(archiving);
    let mut admin = Admin::new(&mut registry, SERVER_KEY, Mode::Serving, &Failing);
    for drawing in [
        AdminRequest::CreateTopic { name: "new".into() },
        issue("laptop", Some("work"), &[], false),
        grant(
            "agent",
            PublicKey([7; 32]),
            &[("work", Capabilities::READ)],
            false,
        ),
        AdminRequest::BeginBackup,
        AdminRequest::BeginArchiving {
            name: "work".into(),
        },
        AdminRequest::BeginUnarchiving { name: "old".into() },
    ] {
        assert_eq!(admin.answer(drawing, STAMP), Err(Failure::Unavailable));
        assert!(!admin.holds_operation());
    }
    drop(admin);
    let mut restoring = MemoryRegistry::new();
    assert_eq!(
        Admin::new(&mut restoring, SERVER_KEY, Mode::Restore, &Failing)
            .answer(AdminRequest::BeginRestore, STAMP),
        Err(Failure::Unavailable)
    );
}

#[test]
fn the_audit_is_paged_by_bytes_as_well_as_by_count() {
    let mut registry = MemoryRegistry::new();
    let topics: Vec<TopicId> = (0..MAX_FIRST_ALLOWANCES)
        .map(|n| {
            let mut id = [0; 16];
            id[..8].copy_from_slice(&u64::try_from(n).unwrap().to_be_bytes());
            TopicId(id)
        })
        .collect();
    for (n, topic) in topics.iter().enumerate() {
        let created = Change::CreateTopic {
            id: *topic,
            name: format!("t{n}"),
        };
        registry.apply(created, Timestamp(0)).unwrap();
    }
    let adds: u8 = 10;
    for n in 0..adds {
        let added = Change::AddIdentity {
            id: IdentityId([n; 16]),
            name: format!("agent-{n}"),
            key: PublicKey::of(&[n + 1; 32]),
            write_topic: None,
            allowances: topics
                .iter()
                .map(|topic| (*topic, Capabilities::ALL))
                .collect(),
            list: true,
        };
        registry.apply(added, Timestamp(0)).unwrap();
    }
    let page = |registry: &mut MemoryRegistry, after| match answer(
        registry,
        AdminRequest::ReadAudit { after },
    ) {
        Ok(AdminAnswer::Audit(listed)) => listed,
        other => panic!("{other:?}"),
    };
    let created = u64::try_from(MAX_FIRST_ALLOWANCES).unwrap();
    let first = page(&mut registry, created);
    assert!(first.more);
    assert!(first.items.len() < usize::from(adds));
    assert_eq!(first.items[0].seq, created + 1);
    let mut seen = first.items.len();
    let mut last = first.items.last().unwrap().seq;
    loop {
        let next = page(&mut registry, last);
        assert_eq!(next.items[0].seq, last + 1);
        seen += next.items.len();
        last = next.items.last().unwrap().seq;
        if !next.more {
            break;
        }
    }
    assert_eq!(seen, usize::from(adds));
    assert_eq!(last, created + u64::from(adds));
}

#[test]
fn an_allow_the_registry_refuses_is_answered_with_its_refusal() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    answer(&mut registry, issue("laptop", Some("work"), &[], false)).unwrap();
    answer(&mut registry, issue("agent", None, &[], true)).unwrap();
    let allow = |name: &str, allowance: Option<Capabilities>| AdminRequest::Allow {
        name: name.into(),
        allowance: allowance.map(|capabilities| ("work".into(), capabilities)),
    };
    for (request, refusal) in [
        (
            allow("laptop", Some(Capabilities::READ)),
            Refusal::WriteIdentity,
        ),
        (allow("laptop", None), Refusal::WriteIdentity),
        (
            allow("agent", Some(Capabilities::NONE)),
            Refusal::NoCapabilities,
        ),
    ] {
        assert_eq!(answer(&mut registry, request), refused(refusal));
    }
}

/// Returns the identity an issue or a grant answered with.
fn added(answer: Result<AdminAnswer, Failure>) -> taipe_core::registry::Identity {
    match answer {
        Ok(AdminAnswer::Issued(issued)) => issued.identity,
        Ok(AdminAnswer::Granted(granted)) => granted.identity,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_replace_revokes_the_live_identity_of_the_name_and_adds_the_new_one_in_one_request() {
    let stamp = Stamp {
        uid: Some(7),
        at: Timestamp(9),
    };
    for kind in ["issue", "grant"] {
        let mut registry = MemoryRegistry::new();
        let random = seeded();
        create_from(&random, &mut registry, "work");
        let old = added(answer_from(
            &random,
            &mut registry,
            issue("laptop", Some("work"), &[], false),
        ));
        answer_from(
            &random,
            &mut registry,
            issue("other", Some("work"), &[], false),
        )
        .unwrap();
        let before = registry.audit(0, 100).unwrap();
        let request = match kind {
            "issue" => issue("laptop", None, &[("work", Capabilities::READ)], false),
            _ => grant(
                "laptop",
                PublicKey::of(&[7; 32]),
                &[("work", Capabilities::READ)],
                false,
            ),
        };
        let new = added(
            Admin::new(&mut registry, SERVER_KEY, Mode::Serving, &random)
                .answer(replacing(request), stamp),
        );
        assert_ne!(new.id, old.id, "{kind}");
        let snapshot = registry.registry().unwrap();
        assert!(snapshot.identity(old.id).unwrap().revoked, "{kind}");
        assert_eq!(snapshot.live_identity("laptop"), Some(&new), "{kind}");
        let audit = registry.audit(0, 100).unwrap();
        assert_eq!(audit[..before.len()], before[..], "{kind}");
        let next = before.last().unwrap().seq + 1;
        let records: Vec<_> = audit[before.len()..]
            .iter()
            .map(|record| (record.seq, record.at, record.uid))
            .collect();
        assert_eq!(
            records,
            [(next, stamp.at, stamp.uid), (next + 1, stamp.at, stamp.uid)],
            "{kind}"
        );
        assert_eq!(
            audit[before.len()].change,
            Change::RevokeIdentity { id: old.id },
            "{kind}"
        );
        let Change::AddIdentity { id, name, .. } = &audit[before.len() + 1].change else {
            panic!("{audit:?}");
        };
        assert_eq!((*id, name.as_str()), (new.id, "laptop"), "{kind}");
    }
}

#[test]
fn a_replace_with_no_live_identity_of_the_name_is_a_plain_add() {
    let mut registry = MemoryRegistry::new();
    let random = seeded();
    create_from(&random, &mut registry, "work");
    let revoked = added(answer_from(
        &random,
        &mut registry,
        issue("laptop", Some("work"), &[], false),
    ));
    answer_from(
        &random,
        &mut registry,
        AdminRequest::RevokeIdentity {
            name: "laptop".into(),
        },
    )
    .unwrap();
    for (name, request) in [
        ("laptop", issue("laptop", Some("work"), &[], false)),
        ("agent", grant("agent", PublicKey::of(&[7; 32]), &[], true)),
    ] {
        let before = registry.audit(0, 100).unwrap();
        let new = added(answer_from(&random, &mut registry, replacing(request)));
        let audit = registry.audit(0, 100).unwrap();
        assert_eq!(audit.len(), before.len() + 1, "{name}");
        assert!(
            matches!(&audit[before.len()].change, Change::AddIdentity { id, .. } if *id == new.id),
            "{audit:?}"
        );
        assert_eq!(registry.registry().unwrap().live_identity(name), Some(&new));
    }
    assert!(
        registry
            .registry()
            .unwrap()
            .identity(revoked.id)
            .unwrap()
            .revoked
    );
}

#[test]
fn a_replace_whose_add_is_refused_leaves_the_live_identity_and_the_audit_log() {
    let mut registry = MemoryRegistry::new();
    let random = seeded();
    create_from(&random, &mut registry, "work");
    let key = PublicKey::of(&[7; 32]);
    let old = added(answer_from(
        &random,
        &mut registry,
        grant("agent", key, &[("work", Capabilities::READ)], false),
    ));
    let before = (
        registry.registry().unwrap(),
        registry.audit(0, 100).unwrap(),
    );
    for (request, refusal) in [
        (
            grant("agent", key, &[("work", Capabilities::READ)], false),
            Refusal::KeyTaken,
        ),
        (
            grant(
                "agent",
                PublicKey([0; 32]),
                &[("work", Capabilities::READ)],
                false,
            ),
            Refusal::SmallOrderKey,
        ),
        (issue("agent", None, &[], false), Refusal::NoCapabilities),
        (
            issue("agent", Some("work"), &[], true),
            Refusal::WriteIdentity,
        ),
        (
            issue("agent", Some("nowhere"), &[], false),
            Refusal::UnknownTopic,
        ),
    ] {
        assert_eq!(
            answer_from(&random, &mut registry, replacing(request)),
            refused(refusal)
        );
        assert_eq!(
            (
                registry.registry().unwrap(),
                registry.audit(0, 100).unwrap()
            ),
            before,
            "{refusal:?}"
        );
    }
    assert_eq!(
        registry.registry().unwrap().live_identity("agent"),
        Some(&old)
    );
}

#[test]
fn without_replace_a_name_a_live_identity_has_is_refused() {
    let mut registry = MemoryRegistry::new();
    let random = seeded();
    create_from(&random, &mut registry, "work");
    answer_from(
        &random,
        &mut registry,
        issue("laptop", Some("work"), &[], false),
    )
    .unwrap();
    let before = registry.audit(0, 100).unwrap();
    for request in [
        issue("laptop", Some("work"), &[], false),
        grant(
            "laptop",
            PublicKey::of(&[7; 32]),
            &[("work", Capabilities::READ)],
            false,
        ),
    ] {
        assert_eq!(
            answer_from(&random, &mut registry, request),
            refused(Refusal::IdentityNameTaken)
        );
    }
    assert_eq!(registry.audit(0, 100).unwrap(), before);
}

#[test]
fn a_replace_that_cannot_read_the_registry_is_answered_unavailable_and_changes_nothing() {
    let random = seeded();
    let mut memory = MemoryRegistry::new();
    answer_from(&random, &mut memory, issue("agent", None, &[], true)).unwrap();
    let before = memory.audit(0, 100).unwrap();
    let mut registry = UnreadableOnceChanged {
        registry: memory,
        changed: true,
    };
    let answered = Admin::new(&mut registry, SERVER_KEY, Mode::Serving, &random)
        .answer(replacing(issue("agent", None, &[], true)), STAMP);
    assert_eq!(answered, Err(Failure::Unavailable));
    assert_eq!(registry.registry.audit(0, 100).unwrap(), before);
}

struct FailingEnd {
    registry: MemoryRegistry,
    fail_end: bool,
    hide_after_apply: bool,
    hidden: bool,
}

impl RegistryWrite for FailingEnd {
    fn registry(&self) -> Result<Registry, StorageError> {
        if self.hidden {
            return Ok(Registry::default());
        }
        self.registry.registry()
    }

    fn apply_all_by(
        &mut self,
        changes: &[Change],
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        self.registry.apply_all_by(changes, at, uid)?;
        if self.hide_after_apply {
            self.hidden = true;
        }
        Ok(())
    }

    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError> {
        self.registry.audit(after, limit)
    }

    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError> {
        self.registry.replay(records)
    }

    fn end_replay(&mut self) -> Result<u64, StorageError> {
        self.registry.end_replay()
    }

    fn begin(&mut self, operation: Operation) -> Result<(), BeginError> {
        self.registry.begin(operation)
    }

    fn end_operation(&mut self) -> Result<(), StorageError> {
        if self.fail_end {
            return Err(StorageError::new("cannot end"));
        }
        self.registry.end_operation()
    }
}

#[test]
fn operation_reports_use_flat_fields() {
    let mut registry = MemoryRegistry::new();
    let topic = create(&mut registry, "work");

    let log = Log::start();
    let op = {
        let mut admin = Admin::new(
            &mut registry,
            SERVER_KEY,
            Mode::Serving,
            &taipe_wire::OsRandom,
        );
        let Ok(AdminAnswer::Begun(Begun { operation, .. })) =
            admin.answer(AdminRequest::BeginBackup, STAMP)
        else {
            panic!("backup did not begin");
        };
        operation
    };
    let logged = log.take();
    let began = logged
        .lines()
        .find(|line| line.contains("began an operation"))
        .unwrap_or_else(|| panic!("{logged}"));
    assert!(
        began.contains(&format!("operation={op} kind=\"backup\"")),
        "{began}"
    );
    assert!(!began.contains("topic="), "{began}");
    assert!(!began.contains("Backup {"), "{began}");
    let ended = logged
        .lines()
        .find(|line| line.contains("ended the operation with its connection"))
        .unwrap_or_else(|| panic!("{logged}"));
    assert!(
        ended.contains(&format!("operation={op} kind=\"backup\"")),
        "{ended}"
    );
    assert!(!ended.contains("topic="), "{ended}");

    let mut failing = FailingEnd {
        registry,
        fail_end: true,
        hide_after_apply: false,
        hidden: false,
    };
    let log = Log::start();
    let op = {
        let mut admin = Admin::new(
            &mut failing,
            SERVER_KEY,
            Mode::Serving,
            &taipe_wire::OsRandom,
        );
        let Ok(AdminAnswer::Begun(Begun { operation, .. })) = admin.answer(
            AdminRequest::BeginArchiving {
                name: "work".into(),
            },
            STAMP,
        ) else {
            panic!("archiving did not begin");
        };
        operation
    };
    let logged = log.take();
    let began = logged
        .lines()
        .find(|line| line.contains("began an operation"))
        .unwrap_or_else(|| panic!("{logged}"));
    assert!(
        began.contains(&format!("operation={op} kind=\"archiving\" topic={topic}")),
        "{began}"
    );
    let failed = logged
        .lines()
        .find(|line| line.contains("cannot end the operation"))
        .unwrap_or_else(|| panic!("{logged}"));
    assert!(
        failed.contains(&format!("operation={op} kind=\"archiving\" topic={topic}")),
        "{failed}"
    );
}

#[test]
fn missing_row_reports_name_topic_and_identity_in_hex() {
    let mut registry = MemoryRegistry::new();
    let topic = create(&mut registry, "work");
    let issued = match answer(&mut registry, issue("agent", None, &[], true)) {
        Ok(AdminAnswer::Issued(issued)) => issued.identity,
        other => panic!("{other:?}"),
    };
    let mut failing = FailingEnd {
        registry,
        fail_end: false,
        hide_after_apply: true,
        hidden: false,
    };

    let log = Log::start();
    assert_eq!(
        Admin::new(
            &mut failing,
            SERVER_KEY,
            Mode::Serving,
            &taipe_wire::OsRandom,
        )
        .answer(
            AdminRequest::RenameTopic {
                name: "work".into(),
                new_name: "jobs".into(),
            },
            STAMP,
        ),
        Err(Failure::Unavailable)
    );
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "the topic just changed is gone from the registry topic={topic}"
        )),
        "{logged}"
    );
    assert!(!logged.contains(" id="), "{logged}");
    assert!(!logged.contains("TopicId("), "{logged}");

    failing.hidden = false;
    let log = Log::start();
    assert_eq!(
        Admin::new(
            &mut failing,
            SERVER_KEY,
            Mode::Serving,
            &taipe_wire::OsRandom,
        )
        .answer(
            AdminRequest::Disallow {
                name: "agent".into(),
                topic: None,
            },
            STAMP,
        ),
        Err(Failure::Unavailable)
    );
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "the identity just changed is gone from the registry identity={}",
            issued.id
        )),
        "{logged}"
    );
    assert!(!logged.contains(" id="), "{logged}");
    assert!(!logged.contains("IdentityId("), "{logged}");
}
