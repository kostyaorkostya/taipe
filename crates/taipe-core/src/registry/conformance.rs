//! Conformance suite for [`RegistryWrite`] and [`RegistryRead`]
//! implementations.
//!
//! Instantiate it with [`registry_conformance!`](crate::registry_conformance),
//! passing an expression that returns empty [`Registries`].

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use super::{
    Access, Audited, BeginError, Capabilities, Change, ChangeError, Denied, Identity,
    MAX_NAME_BYTES, Operation, OperationId, PublicKey, Refusal, Registry, RegistryRead,
    RegistryWrite, RestoreRecord, Topic, TopicState,
};
use crate::index::Timestamp;
use crate::log::{Digest, End, IdentityId, Lsn, TopicId};

#[macro_export]
macro_rules! registry_conformance {
    ($new:expr) => {
        $crate::registry_conformance!(@tests $new;
            empty_registry_holds_nothing,
            created_topic_is_listed,
            topic_ids_are_never_reused,
            live_topic_names_are_unique,
            deleted_topic_frees_its_name,
            renamed_topic_keeps_its_id,
            rename_to_its_own_name_is_admitted,
            rename_of_unknown_or_deleted_topic_is_refused,
            empty_names_are_refused,
            names_past_the_cap_are_refused,
            deleted_topic_keeps_its_row_and_revokes_its_identities,
            deleted_topic_cannot_be_deleted_again,
            added_identity_is_found_by_id_name_and_key,
            identity_ids_are_never_reused,
            identity_keys_are_never_reused,
            small_order_keys_are_refused,
            live_identity_names_are_unique,
            revoked_identity_frees_its_name,
            identity_needs_a_capability,
            reading_searching_or_writing_needs_a_live_topic,
            search_and_read_are_granted_apart,
            capabilities_can_be_taken_away,
            revoked_identity_keeps_its_row,
            revoked_identity_cannot_be_changed,
            authorize_returns_the_identitys_topic,
            authorize_denies_a_topic_named_other_than_the_identitys,
            authorize_denies_missing_capability,
            authorize_denies_revoked_and_unknown_identities,
            refused_change_changes_nothing,
            audit_records_applied_changes_in_order,
            audit_respects_after_and_limit,
            reader_sees_the_registry_on_first_refresh,
            reader_sees_each_change_once,
            reader_ignores_refused_changes,
            archived_topic_holds_its_end_and_is_audited,
            archiving_is_refused_unless_the_topic_is_live,
            unarchived_topic_is_live_again,
            a_later_archiving_replaces_the_unarchived_end,
            no_other_change_alters_the_unarchived_end,
            unarchiving_is_refused_unless_the_topic_is_archived,
            archived_topic_keeps_its_name_and_is_renamed,
            archived_topic_is_deleted,
            identity_is_added_to_an_archived_topic,
            operation_is_seen_by_a_reader_and_not_audited,
            second_operation_is_refused_while_one_is_in_progress,
            operation_is_ended_by_the_change_that_completes_it,
            operation_is_ended_alone,
            an_operation_begins_only_on_a_topic_in_the_state_it_needs,
            a_topic_an_operation_names_is_not_deleted,
            replay_reproduces_the_unarchived_end,
            replay_applies_records_in_order_as_recorded,
            a_replay_with_a_record_refused_applies_none_of_its_records,
            replay_out_of_order_is_refused,
            replay_refused_by_check_changes_nothing,
            replay_leaves_the_operation,
            a_restore_is_recorded_beside_its_operation_and_outlives_it,
            a_second_restore_is_refused_once_one_has_begun,
            no_replay_is_applied_once_the_replay_ended,
            authorize_denies_writing_a_topic_being_archived,
            authorize_denies_every_access_to_an_archived_topic,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::registry::conformance::$name(&mut $new());
            }
        )*
    };
}

/// A registry's writer with a reader of it.
pub trait Registries {
    fn writer(&mut self) -> &mut dyn RegistryWrite;
    fn reader(&mut self) -> &mut dyn RegistryRead;
}

const AT: Timestamp = Timestamp(1_000);

/// A registry whose every read fails.
pub struct Unreadable;

impl super::RegistryRead for Unreadable {
    fn refresh(&mut self) -> Result<Option<super::Registry>, crate::log::StorageError> {
        Err(crate::log::StorageError::new("unreadable"))
    }
}

#[must_use]
pub fn topic_id(n: u8) -> TopicId {
    TopicId([n; 16])
}

#[must_use]
pub fn identity_id(n: u8) -> IdentityId {
    IdentityId([n; 16])
}

#[must_use]
pub fn key(n: u8) -> PublicKey {
    PublicKey([n; 32])
}

#[must_use]
pub fn create_topic(n: u8, name: &str) -> Change {
    Change::CreateTopic {
        id: topic_id(n),
        name: name.to_owned(),
    }
}

/// Returns the change that adds identity `n` with key `n` under `name`.
#[must_use]
pub fn add_identity(n: u8, name: &str, capabilities: Capabilities, topic: TopicId) -> Change {
    Change::AddIdentity {
        id: identity_id(n),
        name: name.to_owned(),
        key: key(n),
        capabilities,
        topic,
    }
}

fn apply(registries: &mut dyn Registries, change: Change) {
    registries.writer().apply(change, AT).expect("apply");
}

fn refused(registries: &mut dyn Registries, change: Change) -> Refusal {
    match registries.writer().apply(change, AT) {
        Err(ChangeError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn registry(registries: &mut dyn Registries) -> Registry {
    registries.writer().registry().expect("registry")
}

fn read(registries: &mut dyn Registries) -> Option<Registry> {
    registries.reader().refresh().expect("refresh")
}

/// Applies a topic, `1` named `a`, and a writer of it, identity `1` named
/// `w`.
fn topic_with_writer(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        add_identity(1, "w", Capabilities::WRITE, topic_id(1)),
    );
}

pub fn empty_registry_holds_nothing(registries: &mut dyn Registries) {
    let registry = registry(registries);
    assert_eq!(registry, Registry::default());
    assert_eq!(registry.topics().count(), 0);
    assert_eq!(registry.identities().count(), 0);
    assert_eq!(registries.writer().audit(0, 10).unwrap(), []);
}

pub fn created_topic_is_listed(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    let registry = registry(registries);
    let topic = Topic {
        id: topic_id(1),
        name: "a".into(),
        state: TopicState::Live { unarchived: None },
    };
    assert_eq!(registry.topic(topic_id(1)), Some(&topic));
    assert_eq!(registry.topic_named("a"), Some(&topic));
    assert_eq!(registry.topics().collect::<Vec<_>>(), [&topic]);
}

pub fn topic_ids_are_never_reused(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    assert_eq!(
        refused(registries, create_topic(1, "b")),
        Refusal::TopicExists
    );
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(
        refused(registries, create_topic(1, "b")),
        Refusal::TopicExists
    );
}

pub fn live_topic_names_are_unique(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    assert_eq!(
        refused(registries, create_topic(3, "a")),
        Refusal::TopicNameTaken
    );
    assert_eq!(
        refused(
            registries,
            Change::RenameTopic {
                id: topic_id(2),
                name: "a".into(),
            }
        ),
        Refusal::TopicNameTaken
    );
}

pub fn deleted_topic_frees_its_name(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    apply(registries, create_topic(2, "a"));
    let registry = registry(registries);
    assert_eq!(
        registry.topic_named("a").map(|topic| topic.id),
        Some(topic_id(2))
    );
    assert_eq!(
        registry.topic(topic_id(1)).map(|topic| topic.name.as_str()),
        Some("a")
    );
}

pub fn renamed_topic_keeps_its_id(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(
        registries,
        Change::RenameTopic {
            id: topic_id(1),
            name: "b".into(),
        },
    );
    let registry = registry(registries);
    assert_eq!(registry.topic_named("a"), None);
    assert_eq!(
        registry.topic_named("b").map(|topic| topic.id),
        Some(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Ok(topic_id(1))
    );
}

pub fn rename_to_its_own_name_is_admitted(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        Change::RenameTopic {
            id: topic_id(1),
            name: "a".into(),
        },
    );
    assert_eq!(
        registry(registries).topic_named("a").map(|topic| topic.id),
        Some(topic_id(1))
    );
}

pub fn rename_of_unknown_or_deleted_topic_is_refused(registries: &mut dyn Registries) {
    let rename = Change::RenameTopic {
        id: topic_id(1),
        name: "b".into(),
    };
    assert_eq!(refused(registries, rename.clone()), Refusal::UnknownTopic);
    apply(registries, create_topic(1, "a"));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(refused(registries, rename), Refusal::TopicDeleted);
}

pub fn empty_names_are_refused(registries: &mut dyn Registries) {
    assert_eq!(refused(registries, create_topic(1, "")), Refusal::EmptyName);
    apply(registries, create_topic(1, "a"));
    assert_eq!(
        refused(
            registries,
            Change::RenameTopic {
                id: topic_id(1),
                name: String::new(),
            }
        ),
        Refusal::EmptyName
    );
    assert_eq!(
        refused(
            registries,
            add_identity(1, "", Capabilities::WRITE, topic_id(1))
        ),
        Refusal::EmptyName
    );
}

pub fn names_past_the_cap_are_refused(registries: &mut dyn Registries) {
    let longest = "é".repeat(MAX_NAME_BYTES / 2);
    let longer = format!("{longest}x");
    assert_eq!(
        refused(registries, create_topic(1, &longer)),
        Refusal::NameTooLong
    );
    apply(registries, create_topic(1, &longest));
    assert_eq!(
        refused(
            registries,
            Change::RenameTopic {
                id: topic_id(1),
                name: longer.clone(),
            }
        ),
        Refusal::NameTooLong
    );
    assert_eq!(
        refused(
            registries,
            add_identity(1, &longer, Capabilities::WRITE, topic_id(1))
        ),
        Refusal::NameTooLong
    );
    apply(
        registries,
        add_identity(1, &longest, Capabilities::WRITE, topic_id(1)),
    );
}

pub fn deleted_topic_keeps_its_row_and_revokes_its_identities(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_identity(2, "r", Capabilities::READ, topic_id(2)),
    );
    apply(registries, Change::DeleteTopic { id: topic_id(1) });

    let registry = registry(registries);
    assert_eq!(
        registry.topic(topic_id(1)),
        Some(&Topic {
            id: topic_id(1),
            name: "a".into(),
            state: TopicState::Deleted,
        })
    );
    assert_eq!(registry.topic_named("a"), None);
    let revoked = |n| {
        registry
            .identity(identity_id(n))
            .map(|identity| identity.revoked)
    };
    assert_eq!(revoked(1), Some(true));
    assert_eq!(revoked(2), Some(false));
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Err(Denied::Revoked)
    );
}

pub fn deleted_topic_cannot_be_deleted_again(registries: &mut dyn Registries) {
    let delete = Change::DeleteTopic { id: topic_id(1) };
    assert_eq!(refused(registries, delete.clone()), Refusal::UnknownTopic);
    apply(registries, create_topic(1, "a"));
    apply(registries, delete.clone());
    assert_eq!(refused(registries, delete), Refusal::TopicDeleted);
}

pub fn added_identity_is_found_by_id_name_and_key(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    let identity = Identity {
        id: identity_id(1),
        name: "w".into(),
        key: key(1),
        capabilities: Capabilities::WRITE,
        topic: topic_id(1),
        revoked: false,
    };
    let registry = registry(registries);
    assert_eq!(registry.identity(identity_id(1)), Some(&identity));
    assert_eq!(registry.live_identity("w"), Some(&identity));
    assert_eq!(registry.identity_by_key(&key(1)), Some(&identity));
    assert_eq!(registry.identity_by_key(&key(2)), None);
    assert_eq!(registry.identities().collect::<Vec<_>>(), [&identity]);
}

pub fn identity_ids_are_never_reused(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    let again = Change::AddIdentity {
        id: identity_id(1),
        name: "other".into(),
        key: key(9),
        capabilities: Capabilities::WRITE,
        topic: topic_id(1),
    };
    assert_eq!(refused(registries, again.clone()), Refusal::IdentityExists);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    assert_eq!(refused(registries, again), Refusal::IdentityExists);
}

pub fn identity_keys_are_never_reused(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    let again = Change::AddIdentity {
        id: identity_id(2),
        name: "other".into(),
        key: key(1),
        capabilities: Capabilities::WRITE,
        topic: topic_id(1),
    };
    assert_eq!(refused(registries, again.clone()), Refusal::KeyTaken);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    assert_eq!(refused(registries, again), Refusal::KeyTaken);
}

pub fn small_order_keys_are_refused(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "topic"));
    let p_minus_one = {
        let mut bytes = [0xff; 32];
        bytes[0] = 0xec;
        bytes[31] = 0x7f;
        bytes
    };
    let offset = |by: u8| {
        let mut bytes = p_minus_one;
        bytes[0] += by;
        bytes
    };
    let mut one = [0; 32];
    one[0] = 1;
    for canonical in [[0; 32], one, p_minus_one, offset(1), offset(2)] {
        let mut high_bit = canonical;
        high_bit[31] |= 0x80;
        for bytes in [canonical, high_bit] {
            let key = PublicKey(bytes);
            assert!(key.has_small_order(), "{bytes:02x?}");
            let change = Change::AddIdentity {
                id: identity_id(1),
                name: "writer".into(),
                key,
                capabilities: Capabilities::WRITE,
                topic: topic_id(1),
            };
            assert_eq!(refused(registries, change), Refusal::SmallOrderKey);
        }
    }
    assert!(!key(1).has_small_order());
}

pub fn live_identity_names_are_unique(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    assert_eq!(
        refused(
            registries,
            add_identity(2, "w", Capabilities::READ, topic_id(1))
        ),
        Refusal::IdentityNameTaken
    );
}

pub fn revoked_identity_frees_its_name(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    apply(
        registries,
        add_identity(2, "w", Capabilities::WRITE, topic_id(1)),
    );
    let registry = registry(registries);
    assert_eq!(
        registry.live_identity("w").map(|identity| identity.id),
        Some(identity_id(2))
    );
}

pub fn identity_needs_a_capability(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    assert_eq!(
        refused(
            registries,
            add_identity(1, "w", Capabilities::NONE, topic_id(1))
        ),
        Refusal::NoCapabilities
    );
}

pub fn reading_searching_or_writing_needs_a_live_topic(registries: &mut dyn Registries) {
    assert_eq!(
        refused(
            registries,
            add_identity(1, "w", Capabilities::WRITE, topic_id(1))
        ),
        Refusal::UnknownTopic
    );
    apply(registries, create_topic(1, "a"));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(
        refused(
            registries,
            add_identity(1, "w", Capabilities::WRITE, topic_id(1))
        ),
        Refusal::TopicDeleted
    );
}

pub fn search_and_read_are_granted_apart(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        add_identity(1, "r", Capabilities::READ, topic_id(1)),
    );
    apply(
        registries,
        add_identity(2, "s", Capabilities::SEARCH, topic_id(1)),
    );
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Ok(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(1), Access::Search, Some(topic_id(1))),
        Err(Denied::Lacks(Access::Search))
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Search, Some(topic_id(1))),
        Ok(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Read, Some(topic_id(1))),
        Err(Denied::Lacks(Access::Read))
    );
}

pub fn capabilities_can_be_taken_away(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    let both = Capabilities {
        read: true,
        ..Capabilities::WRITE
    };
    apply(registries, add_identity(1, "rw", both, topic_id(1)));
    apply(
        registries,
        Change::SetCapabilities {
            id: identity_id(1),
            capabilities: Capabilities::READ,
        },
    );
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Ok(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Err(Denied::Lacks(Access::Write))
    );
    assert_eq!(
        refused(
            registries,
            Change::SetCapabilities {
                id: identity_id(1),
                capabilities: Capabilities::NONE,
            }
        ),
        Refusal::NoCapabilities
    );
}

pub fn revoked_identity_keeps_its_row(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    let registry = registry(registries);
    let identity = registry.identity(identity_id(1)).expect("identity");
    assert!(identity.revoked);
    assert_eq!(identity.name, "w");
    assert_eq!(
        registry
            .identity_by_key(&key(1))
            .map(|identity| identity.id),
        Some(identity_id(1))
    );
    assert_eq!(registry.live_identity("w"), None);
}

pub fn revoked_identity_cannot_be_changed(registries: &mut dyn Registries) {
    let revoke = Change::RevokeIdentity { id: identity_id(1) };
    let set = Change::SetCapabilities {
        id: identity_id(1),
        capabilities: Capabilities::READ,
    };
    assert_eq!(
        refused(registries, revoke.clone()),
        Refusal::UnknownIdentity
    );
    assert_eq!(refused(registries, set.clone()), Refusal::UnknownIdentity);
    topic_with_writer(registries);
    apply(registries, revoke.clone());
    assert_eq!(refused(registries, revoke), Refusal::IdentityRevoked);
    assert_eq!(refused(registries, set), Refusal::IdentityRevoked);
}

pub fn authorize_returns_the_identitys_topic(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_identity(2, "r", Capabilities::READ, topic_id(2)),
    );
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Ok(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Read, Some(topic_id(2))),
        Ok(topic_id(2))
    );
}

pub fn authorize_denies_a_topic_named_other_than_the_identitys(registries: &mut dyn Registries) {
    topic_with_user(registries);
    apply(registries, create_topic(2, "b"));
    apply(registries, create_topic(3, "c"));
    apply(registries, Change::DeleteTopic { id: topic_id(3) });
    let registry = registry(registries);
    for access in [Access::Read, Access::Search] {
        assert_eq!(
            registry.authorize(identity_id(1), access, Some(topic_id(1))),
            Ok(topic_id(1))
        );
        for named in [
            Some(topic_id(2)),
            Some(topic_id(3)),
            Some(topic_id(9)),
            None,
        ] {
            assert_eq!(
                registry.authorize(identity_id(1), access, named),
                Err(Denied::NoUsableTopic),
                "{access:?} {named:?}"
            );
        }
    }
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, Some(topic_id(2))),
        Ok(topic_id(1))
    );
}

pub fn authorize_denies_missing_capability(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(
        registries,
        add_identity(2, "r", Capabilities::READ, topic_id(1)),
    );
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Err(Denied::Lacks(Access::Read))
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Write, None),
        Err(Denied::Lacks(Access::Write))
    );
}

pub fn authorize_denies_revoked_and_unknown_identities(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Err(Denied::Revoked)
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Write, None),
        Err(Denied::UnknownIdentity)
    );
}

pub fn refused_change_changes_nothing(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    let before = registry(registries);
    let audit = registries.writer().audit(0, 10).unwrap();
    refused(registries, create_topic(1, "c"));
    refused(
        registries,
        add_identity(1, "x", Capabilities::READ, topic_id(1)),
    );
    assert_eq!(registry(registries), before);
    assert_eq!(registries.writer().audit(0, 10).unwrap(), audit);
}

pub fn audit_records_applied_changes_in_order(registries: &mut dyn Registries) {
    let changes = [
        create_topic(1, "a"),
        Change::RenameTopic {
            id: topic_id(1),
            name: "b".into(),
        },
        add_identity(
            1,
            "rsw",
            Capabilities {
                read: true,
                search: true,
                ..Capabilities::WRITE
            },
            topic_id(1),
        ),
        add_identity(2, "s", Capabilities::SEARCH, topic_id(1)),
        Change::SetCapabilities {
            id: identity_id(1),
            capabilities: Capabilities::READ,
        },
        Change::RevokeIdentity { id: identity_id(2) },
        Change::DeleteTopic { id: topic_id(1) },
    ];
    let uid = |n: u64| {
        n.is_multiple_of(2)
            .then_some(u32::MAX - u32::try_from(n).unwrap())
    };
    for (n, change) in (0u64..).zip(&changes) {
        registries
            .writer()
            .apply_by(change.clone(), Timestamp(n.cast_signed() * 10), uid(n))
            .expect("apply");
    }
    refused(registries, create_topic(1, "c"));
    let expected: Vec<_> = (1u64..)
        .zip(changes)
        .map(|(seq, change)| Audited {
            seq,
            at: Timestamp((seq.cast_signed() - 1) * 10),
            uid: uid(seq - 1),
            change,
        })
        .collect();
    assert_eq!(registries.writer().audit(0, 100).unwrap(), expected);
}

pub fn audit_respects_after_and_limit(registries: &mut dyn Registries) {
    for n in 1..=5 {
        apply(registries, create_topic(n, &n.to_string()));
    }
    let seqs = |audit: Vec<Audited>| audit.iter().map(|audited| audited.seq).collect::<Vec<_>>();
    let writer = registries.writer();
    assert_eq!(seqs(writer.audit(0, 2).unwrap()), [1, 2]);
    assert_eq!(seqs(writer.audit(2, 2).unwrap()), [3, 4]);
    assert_eq!(seqs(writer.audit(4, 10).unwrap()), [5]);
    assert_eq!(seqs(writer.audit(5, 10).unwrap()), Vec::<u64>::new());
    assert_eq!(seqs(writer.audit(0, 0).unwrap()), Vec::<u64>::new());
}

pub fn reader_sees_the_registry_on_first_refresh(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    assert_eq!(read(registries), Some(registry(registries)));
    assert_eq!(read(registries), None);
}

pub fn reader_sees_each_change_once(registries: &mut dyn Registries) {
    assert_eq!(read(registries), Some(Registry::default()));
    assert_eq!(read(registries), None);
    topic_with_writer(registries);
    let seen = read(registries).expect("changed");
    assert_eq!(seen, registry(registries));
    assert_eq!(read(registries), None);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    let seen = read(registries).expect("changed");
    assert_eq!(
        seen.authorize(identity_id(1), Access::Write, None),
        Err(Denied::Revoked)
    );
    assert_eq!(read(registries), None);
}

pub fn reader_ignores_refused_changes(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    read(registries);
    refused(registries, create_topic(1, "b"));
    assert_eq!(read(registries), None);
}

/// Returns where the log of topic `n` ended when it was archived.
#[must_use]
pub fn end(n: u8) -> End {
    End {
        lsn: Lsn(u64::from(n) * 10),
        topic_chain: Digest::from_bytes([n; 32]),
    }
}

#[must_use]
pub fn archive_topic(n: u8) -> Change {
    Change::ArchiveTopic {
        id: topic_id(n),
        end: end(n),
    }
}

#[must_use]
pub fn unarchive_topic(n: u8) -> Change {
    Change::UnarchiveTopic { id: topic_id(n) }
}

fn state(registries: &mut dyn Registries, n: u8) -> TopicState {
    registry(registries)
        .topic(topic_id(n))
        .expect("topic")
        .state
}

pub fn archived_topic_holds_its_end_and_is_audited(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    read(registries);
    apply(registries, archive_topic(1));

    assert_eq!(state(registries, 1), TopicState::Archived(end(1)));
    let seen = read(registries).expect("changed");
    assert_eq!(
        seen.topic(topic_id(1)).expect("topic").state,
        TopicState::Archived(end(1))
    );
    let audit = registries.writer().audit(1, 10).expect("audit");
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].change, archive_topic(1));
}

pub fn archiving_is_refused_unless_the_topic_is_live(registries: &mut dyn Registries) {
    assert_eq!(refused(registries, archive_topic(1)), Refusal::UnknownTopic);
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    assert_eq!(
        refused(registries, archive_topic(1)),
        Refusal::TopicArchived
    );
    apply(registries, create_topic(2, "b"));
    apply(registries, Change::DeleteTopic { id: topic_id(2) });
    assert_eq!(refused(registries, archive_topic(2)), Refusal::TopicDeleted);
}

pub fn unarchived_topic_is_live_again(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    apply(registries, unarchive_topic(1));
    let unarchived = TopicState::Live {
        unarchived: Some(end(1)),
    };
    assert_eq!(state(registries, 1), unarchived);
    let seen = read(registries).expect("changed");
    assert_eq!(seen.topic(topic_id(1)).expect("topic").state, unarchived);
    let audit = registries.writer().audit(2, 10).expect("audit");
    assert_eq!(audit[0].change, unarchive_topic(1));
    apply(registries, archive_topic(1));
    assert_eq!(state(registries, 1), TopicState::Archived(end(1)));
}

pub fn a_later_archiving_replaces_the_unarchived_end(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    apply(registries, unarchive_topic(1));
    apply(
        registries,
        Change::ArchiveTopic {
            id: topic_id(1),
            end: end(2),
        },
    );
    assert_eq!(state(registries, 1), TopicState::Archived(end(2)));
    assert_eq!(
        registry(registries)
            .topic(topic_id(1))
            .expect("topic")
            .unarchived(),
        None
    );
    apply(registries, unarchive_topic(1));
    let unarchived = TopicState::Live {
        unarchived: Some(end(2)),
    };
    assert_eq!(state(registries, 1), unarchived);
    assert_eq!(
        read(registries)
            .expect("changed")
            .topic(topic_id(1))
            .expect("topic")
            .state,
        unarchived
    );
}

pub fn no_other_change_alters_the_unarchived_end(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    apply(registries, unarchive_topic(1));
    apply(
        registries,
        Change::RenameTopic {
            id: topic_id(1),
            name: "b".to_owned(),
        },
    );
    apply(
        registries,
        add_identity(1, "w", Capabilities::WRITE, topic_id(1)),
    );
    apply(
        registries,
        Change::SetCapabilities {
            id: identity_id(1),
            capabilities: Capabilities::READ,
        },
    );
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    apply(registries, create_topic(2, "c"));
    apply(registries, archive_topic(2));
    apply(registries, unarchive_topic(2));
    let registry = read(registries).expect("changed");
    assert_eq!(
        registry.topic(topic_id(1)).expect("topic").unarchived(),
        Some(end(1))
    );
    assert_eq!(registry, self::registry(registries));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(state(registries, 1), TopicState::Deleted);
    assert_eq!(
        self::registry(registries)
            .topic(topic_id(1))
            .expect("topic")
            .unarchived(),
        None
    );
}

pub fn unarchiving_is_refused_unless_the_topic_is_archived(registries: &mut dyn Registries) {
    assert_eq!(
        refused(registries, unarchive_topic(1)),
        Refusal::UnknownTopic
    );
    apply(registries, create_topic(1, "a"));
    assert_eq!(
        refused(registries, unarchive_topic(1)),
        Refusal::TopicNotArchived
    );
    apply(registries, archive_topic(1));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(
        refused(registries, unarchive_topic(1)),
        Refusal::TopicDeleted
    );
}

pub fn archived_topic_keeps_its_name_and_is_renamed(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    assert_eq!(
        refused(registries, create_topic(2, "a")),
        Refusal::TopicNameTaken
    );
    apply(
        registries,
        Change::RenameTopic {
            id: topic_id(1),
            name: "b".to_owned(),
        },
    );
    let registry = registry(registries);
    let renamed = registry.topic_named("b").expect("renamed");
    assert_eq!(renamed.id, topic_id(1));
    assert_eq!(renamed.state, TopicState::Archived(end(1)));
}

pub fn archived_topic_is_deleted(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, archive_topic(1));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(state(registries, 1), TopicState::Deleted);
    let registry = registry(registries);
    assert!(registry.identity(identity_id(1)).expect("identity").revoked);
    assert_eq!(registry.topic_named("a"), None);
}

pub fn identity_is_added_to_an_archived_topic(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    apply(
        registries,
        add_identity(1, "w", Capabilities::WRITE, topic_id(1)),
    );
    let registry = registry(registries);
    let identity = registry.identity(identity_id(1)).expect("identity");
    assert_eq!(identity.topic, topic_id(1));
}

#[must_use]
pub fn operation_id(n: u8) -> OperationId {
    OperationId([n; 16])
}

fn begin(registries: &mut dyn Registries, operation: Operation) {
    registries.writer().begin(operation).expect("begin");
}

fn operation(registries: &mut dyn Registries) -> Option<Operation> {
    registry(registries).operation()
}

pub fn operation_is_seen_by_a_reader_and_not_audited(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    read(registries);
    let backup = Operation::Backup {
        id: operation_id(1),
    };
    begin(registries, backup);

    assert_eq!(operation(registries), Some(backup));
    let seen = read(registries).expect("changed");
    assert_eq!(seen.operation(), Some(backup));
    assert_eq!(read(registries), None);
    assert_eq!(registries.writer().audit(0, 10).expect("audit").len(), 1);

    registries.writer().end_operation().expect("end_operation");
    assert_eq!(read(registries).expect("changed").operation(), None);
    assert_eq!(registries.writer().audit(0, 10).expect("audit").len(), 1);
}

pub fn second_operation_is_refused_while_one_is_in_progress(registries: &mut dyn Registries) {
    let first = Operation::Restore {
        id: operation_id(1),
    };
    begin(registries, first);
    let second = Operation::Backup {
        id: operation_id(2),
    };
    assert!(matches!(
        registries.writer().begin(second),
        Err(BeginError::Busy(busy)) if busy == first
    ));
    assert_eq!(operation(registries), Some(first));
}

pub fn operation_is_ended_by_the_change_that_completes_it(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    let archiving = Operation::Archiving {
        id: operation_id(1),
        topic: topic_id(1),
    };
    begin(registries, archiving);
    apply(registries, archive_topic(2));
    assert_eq!(operation(registries), Some(archiving));
    apply(registries, archive_topic(1));
    assert_eq!(operation(registries), None);

    let unarchiving = Operation::Unarchiving {
        id: operation_id(2),
        topic: topic_id(1),
        end: end(1),
    };
    begin(registries, unarchiving);
    assert_eq!(
        read(registries).expect("changed").operation(),
        Some(unarchiving)
    );
    apply(registries, unarchive_topic(2));
    assert_eq!(operation(registries), Some(unarchiving));
    apply(registries, unarchive_topic(1));
    assert_eq!(operation(registries), None);
    assert_eq!(read(registries).expect("changed").operation(), None);
}

pub fn operation_is_ended_alone(registries: &mut dyn Registries) {
    registries.writer().end_operation().expect("end_operation");
    apply(registries, create_topic(1, "a"));
    begin(
        registries,
        Operation::Archiving {
            id: operation_id(1),
            topic: topic_id(1),
        },
    );
    registries.writer().end_operation().expect("end_operation");
    let registry = registry(registries);
    assert_eq!(registry.operation(), None);
    assert_eq!(
        registry.topic(topic_id(1)).expect("topic").state,
        TopicState::Live { unarchived: None }
    );
    begin(
        registries,
        Operation::Backup {
            id: operation_id(2),
        },
    );
}

fn refused_begin(registries: &mut dyn Registries, operation: Operation) -> Refusal {
    match registries.writer().begin(operation) {
        Err(BeginError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

pub fn an_operation_begins_only_on_a_topic_in_the_state_it_needs(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(registries, archive_topic(2));
    apply(registries, create_topic(3, "c"));
    apply(registries, Change::DeleteTopic { id: topic_id(3) });
    let archiving = |n| Operation::Archiving {
        id: operation_id(1),
        topic: topic_id(n),
    };
    let unarchiving = |n, at| Operation::Unarchiving {
        id: operation_id(1),
        topic: topic_id(n),
        end: end(at),
    };
    let before = registry(registries);
    for (operation, refusal) in [
        (archiving(2), Refusal::TopicArchived),
        (archiving(3), Refusal::TopicDeleted),
        (archiving(4), Refusal::UnknownTopic),
        (unarchiving(1, 1), Refusal::TopicNotArchived),
        (unarchiving(2, 1), Refusal::TopicNotArchived),
        (unarchiving(3, 3), Refusal::TopicDeleted),
        (unarchiving(4, 4), Refusal::UnknownTopic),
    ] {
        assert_eq!(
            refused_begin(registries, operation),
            refusal,
            "{operation:?}"
        );
    }
    assert_eq!(registry(registries), before);
    begin(registries, unarchiving(2, 2));
    registries.writer().end_operation().expect("end_operation");
    begin(registries, archiving(1));
}

pub fn a_topic_an_operation_names_is_not_deleted(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(registries, create_topic(3, "c"));
    apply(registries, archive_topic(2));
    let delete = |n| Change::DeleteTopic { id: topic_id(n) };
    begin(
        registries,
        Operation::Archiving {
            id: operation_id(1),
            topic: topic_id(1),
        },
    );
    assert_eq!(refused(registries, delete(1)), Refusal::TopicInOperation);
    registries.writer().end_operation().expect("end_operation");
    begin(
        registries,
        Operation::Unarchiving {
            id: operation_id(2),
            topic: topic_id(2),
            end: end(2),
        },
    );
    assert_eq!(refused(registries, delete(2)), Refusal::TopicInOperation);
    assert_eq!(state(registries, 2), TopicState::Archived(end(2)));
    apply(registries, delete(3));
    registries.writer().end_operation().expect("end_operation");
    apply(registries, delete(1));
    apply(registries, delete(2));
}

fn audited(seq: u64, change: Change) -> Audited {
    Audited {
        seq,
        at: Timestamp(-7 * i64::try_from(seq).expect("small")),
        uid: seq.is_multiple_of(2).then_some(1000),
        change,
    }
}

fn replay(registries: &mut dyn Registries, record: Audited) -> Result<(), Refusal> {
    match registries.writer().replay(&[record]) {
        Ok(_) => Ok(()),
        Err(ChangeError::Refused(refusal)) => Err(refusal),
        Err(error) => panic!("replay failed: {error}"),
    }
}

pub fn replay_reproduces_the_unarchived_end(registries: &mut dyn Registries) {
    read(registries);
    for record in [
        audited(1, create_topic(1, "a")),
        audited(2, archive_topic(1)),
        audited(3, unarchive_topic(1)),
    ] {
        replay(registries, record).expect("replayed");
    }
    let unarchived = TopicState::Live {
        unarchived: Some(end(1)),
    };
    assert_eq!(state(registries, 1), unarchived);
    let seen = read(registries).expect("changed");
    assert_eq!(seen.topic(topic_id(1)).expect("topic").state, unarchived);
}

pub fn replay_applies_records_in_order_as_recorded(registries: &mut dyn Registries) {
    read(registries);
    let records = [
        audited(1, create_topic(1, "a")),
        audited(2, add_identity(1, "w", Capabilities::WRITE, topic_id(1))),
        audited(3, archive_topic(1)),
    ];
    for record in &records {
        replay(registries, record.clone()).expect("replayed");
    }
    assert_eq!(registries.writer().audit(0, 10).expect("audit"), records);
    assert_eq!(state(registries, 1), TopicState::Archived(end(1)));
    let seen = read(registries).expect("changed");
    assert_eq!(seen, registry(registries));

    apply(registries, unarchive_topic(1));
    assert_eq!(registries.writer().audit(3, 10).expect("audit")[0].seq, 4);
}

pub fn a_replay_with_a_record_refused_applies_none_of_its_records(registries: &mut dyn Registries) {
    assert_eq!(registries.writer().replay(&[]).expect("replayed"), 0);
    let batch = [
        audited(1, create_topic(1, "a")),
        audited(2, create_topic(2, "a")),
    ];
    assert!(matches!(
        registries.writer().replay(&batch),
        Err(ChangeError::Refused(_))
    ));
    assert_eq!(registries.writer().audit(0, 10).expect("audit"), []);
    let batch = [
        audited(1, create_topic(1, "a")),
        audited(2, create_topic(2, "b")),
    ];
    assert_eq!(registries.writer().replay(&batch).expect("replayed"), 2);
    assert_eq!(registries.writer().replay(&[]).expect("replayed"), 2);
    assert_eq!(registries.writer().audit(0, 10).expect("audit"), batch);
}

pub fn replay_out_of_order_is_refused(registries: &mut dyn Registries) {
    assert_eq!(
        replay(registries, audited(2, create_topic(1, "a"))),
        Err(Refusal::OutOfOrder)
    );
    replay(registries, audited(1, create_topic(1, "a"))).expect("replayed");
    assert_eq!(
        replay(registries, audited(1, create_topic(2, "b"))),
        Err(Refusal::OutOfOrder)
    );
    assert_eq!(
        replay(registries, audited(3, create_topic(2, "b"))),
        Err(Refusal::OutOfOrder)
    );
    assert_eq!(registries.writer().audit(0, 10).expect("audit").len(), 1);
    assert_eq!(registry(registries).topic(topic_id(2)), None);
}

pub fn replay_refused_by_check_changes_nothing(registries: &mut dyn Registries) {
    replay(registries, audited(1, create_topic(1, "a"))).expect("replayed");
    let before = registry(registries);
    assert_eq!(
        replay(registries, audited(2, create_topic(2, "a"))),
        Err(Refusal::TopicNameTaken)
    );
    assert_eq!(
        replay(registries, audited(2, unarchive_topic(1))),
        Err(Refusal::TopicNotArchived)
    );
    assert_eq!(registry(registries), before);
    assert_eq!(registries.writer().audit(0, 10).expect("audit").len(), 1);
}

pub fn replay_leaves_the_operation(registries: &mut dyn Registries) {
    replay(registries, audited(1, create_topic(1, "a"))).expect("replayed");
    let archiving = Operation::Archiving {
        id: operation_id(1),
        topic: topic_id(1),
    };
    begin(registries, archiving);
    replay(registries, audited(2, archive_topic(1))).expect("replayed");
    assert_eq!(operation(registries), Some(archiving));
}

/// Applies topic `1` and identity `1`, which reads, searches and writes it.
fn topic_with_user(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    let all = Capabilities {
        read: true,
        search: true,
        write: true,
    };
    apply(registries, add_identity(1, "u", all, topic_id(1)));
}

fn authorized(registries: &mut dyn Registries, access: Access) -> Result<TopicId, Denied> {
    registry(registries).authorize(identity_id(1), access, Some(topic_id(1)))
}

pub fn authorize_denies_writing_a_topic_being_archived(registries: &mut dyn Registries) {
    topic_with_user(registries);
    apply(registries, create_topic(2, "b"));
    begin(
        registries,
        Operation::Archiving {
            id: operation_id(1),
            topic: topic_id(2),
        },
    );
    assert_eq!(authorized(registries, Access::Write), Ok(topic_id(1)));
    registries.writer().end_operation().expect("end_operation");

    begin(
        registries,
        Operation::Archiving {
            id: operation_id(2),
            topic: topic_id(1),
        },
    );
    assert_eq!(
        authorized(registries, Access::Write),
        Err(Denied::BeingArchived)
    );
    assert_eq!(authorized(registries, Access::Read), Ok(topic_id(1)));
    assert_eq!(authorized(registries, Access::Search), Ok(topic_id(1)));
    registries.writer().end_operation().expect("end_operation");
    assert_eq!(authorized(registries, Access::Write), Ok(topic_id(1)));
}

pub fn authorize_denies_every_access_to_an_archived_topic(registries: &mut dyn Registries) {
    topic_with_user(registries);
    apply(registries, archive_topic(1));
    for access in [Access::Read, Access::Search, Access::Write] {
        assert_eq!(authorized(registries, access), Err(Denied::TopicArchived));
    }
    begin(
        registries,
        Operation::Unarchiving {
            id: operation_id(1),
            topic: topic_id(1),
            end: end(1),
        },
    );
    for access in [Access::Read, Access::Search, Access::Write] {
        assert_eq!(authorized(registries, access), Err(Denied::TopicArchived));
    }
    apply(registries, unarchive_topic(1));
    for access in [Access::Read, Access::Search, Access::Write] {
        assert_eq!(authorized(registries, access), Ok(topic_id(1)));
    }
}

pub fn a_restore_is_recorded_beside_its_operation_and_outlives_it(registries: &mut dyn Registries) {
    read(registries);
    let restore = Operation::Restore {
        id: operation_id(1),
    };
    begin(registries, restore);
    let begun = Some(RestoreRecord {
        id: operation_id(1),
        replay_ended: false,
    });
    assert_eq!(registry(registries).restore(), begun);
    let seen = read(registries).expect("changed");
    assert_eq!((seen.operation(), seen.restore()), (Some(restore), begun));
    assert_eq!(registries.writer().audit(0, 10).expect("audit"), []);

    registries.writer().end_operation().expect("end_operation");
    let seen = read(registries).expect("changed");
    assert_eq!((seen.operation(), seen.restore()), (None, begun));
    assert_eq!(registry(registries).restore(), begun);
}

pub fn a_second_restore_is_refused_once_one_has_begun(registries: &mut dyn Registries) {
    begin(
        registries,
        Operation::Backup {
            id: operation_id(1),
        },
    );
    registries.writer().end_operation().expect("end_operation");
    assert_eq!(registry(registries).restore(), None);
    begin(
        registries,
        Operation::Restore {
            id: operation_id(2),
        },
    );
    registries.writer().end_operation().expect("end_operation");
    let before = registry(registries);
    assert_eq!(
        refused_begin(
            registries,
            Operation::Restore {
                id: operation_id(3),
            }
        ),
        Refusal::RestoreBegun
    );
    assert_eq!(registry(registries), before);
    begin(
        registries,
        Operation::Backup {
            id: operation_id(4),
        },
    );
}

pub fn no_replay_is_applied_once_the_replay_ended(registries: &mut dyn Registries) {
    assert!(registries.writer().end_replay().is_err());
    assert_eq!(registry(registries).restore(), None);
    begin(
        registries,
        Operation::Restore {
            id: operation_id(1),
        },
    );
    replay(registries, audited(1, create_topic(1, "a"))).expect("replayed");
    read(registries);
    assert_eq!(registries.writer().end_replay().expect("end_replay"), 1);
    let ended = Some(RestoreRecord {
        id: operation_id(1),
        replay_ended: true,
    });
    assert_eq!(read(registries).expect("changed").restore(), ended);
    let before = registry(registries);

    assert_eq!(
        replay(registries, audited(2, create_topic(2, "b"))),
        Err(Refusal::ReplayEnded)
    );
    assert!(matches!(
        registries.writer().replay(&[]),
        Err(ChangeError::Refused(Refusal::ReplayEnded))
    ));
    assert_eq!(registries.writer().end_replay().expect("end_replay"), 1);
    assert_eq!(read(registries), None);
    assert_eq!(registry(registries), before);
    assert_eq!(registries.writer().audit(0, 10).expect("audit").len(), 1);

    registries.writer().end_operation().expect("end_operation");
    assert_eq!(
        replay(registries, audited(2, create_topic(2, "b"))),
        Err(Refusal::ReplayEnded)
    );
}
