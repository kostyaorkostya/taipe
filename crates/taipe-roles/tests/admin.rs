use taipe_core::index::Timestamp;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Access, Capabilities, Change, MemoryRegistry, PublicKey, Refusal, RegistryWrite,
};
use taipe_roles::admin::{Admin, Stamp};
use taipe_wire::admin::{AdminAnswer, AdminRequest, Failure, Listed, PAGE};
use taipe_wire::noise::public_key;

const SERVER_KEY: [u8; 32] = [42; 32];
const STAMP: Stamp = Stamp {
    uid: Some(1000),
    at: Timestamp(1_700_000_000_000),
};

fn answer(registry: &mut MemoryRegistry, request: AdminRequest) -> Result<AdminAnswer, Failure> {
    Admin::new(registry, SERVER_KEY).answer(request, STAMP)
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
    assert!(matches!(deleted, Ok(AdminAnswer::Topic(topic)) if topic.id == id && topic.deleted));
    let snapshot = registry.registry().unwrap();
    assert!(snapshot.topic(id).unwrap().deleted);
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
    assert_eq!(
        issued.identity.key,
        PublicKey(public_key(&issued.private_key))
    );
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
    let key = PublicKey(public_key(&[7; 32]));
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
        answer(
            &mut registry,
            grant("agent", PublicKey(public_key(&[8; 32])))
        ),
        refused(Refusal::IdentityNameTaken)
    );
}

#[test]
fn capabilities_change_and_a_revoked_identity_is_gone_by_name() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, "work");
    let key = PublicKey(public_key(&[7; 32]));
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
    Admin::new(&mut registry, SERVER_KEY)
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
