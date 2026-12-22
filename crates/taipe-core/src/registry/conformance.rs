//! Conformance suite for [`RegistryWrite`] and [`RegistryRead`]
//! implementations.
//!
//! Instantiate it with [`registry_conformance!`](crate::registry_conformance),
//! passing an expression that returns empty [`Registries`].

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use std::collections::BTreeMap;

use super::{
    Access, Audited, BeginError, Capabilities, Capability, Change, ChangeError, Denied, Identity,
    ListedTopic, MAX_FIRST_ALLOWANCES, MAX_NAME_BYTES, Operation, OperationId, PublicKey, Refusal,
    Registry, RegistryRead, RegistryWrite, RestoreRecord, Topic, TopicPage, TopicState,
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
            deleted_topic_keeps_its_row_and_its_identities,
            deleted_topic_cannot_be_deleted_again,
            added_identity_is_found_by_id_name_and_key,
            identity_ids_are_never_reused,
            identity_keys_are_never_reused,
            small_order_keys_are_refused,
            live_identity_names_are_unique,
            revoked_identity_frees_its_name,
            identity_needs_a_capability,
            reading_searching_or_writing_needs_a_live_topic,
            identity_is_added_with_allowances_and_list,
            identity_is_added_with_a_write_topic_or_allowances_not_both,
            identity_is_added_with_at_most_the_first_allowances_bound,
            search_and_read_are_granted_apart,
            allow_sets_an_allowance_in_full_or_gives_list,
            allow_is_refused_unless_the_identity_reads_and_the_topic_is_not_deleted,
            disallow_takes_what_the_identity_holds,
            a_write_identity_holds_nothing_else_through_every_change,
            capabilities_can_be_taken_away,
            revoked_identity_keeps_its_row,
            revoked_identity_cannot_be_changed,
            authorize_returns_the_identitys_topic,
            authorize_denies_a_topic_named_other_than_the_identitys,
            authorize_per_topic_allows_only_an_allowed_live_topic,
            authorize_naming_no_topic_takes_the_only_live_allowed_topic,
            authorize_naming_no_topic_denies_none_or_several_live_allowed_topics,
            authorize_denies_missing_capability,
            holds_counts_topics_not_deleted_and_list,
            authorize_denies_revoked_and_unknown_identities,
            refused_change_changes_nothing,
            audit_records_applied_changes_in_order,
            changes_applied_together_are_audited_under_consecutive_seqs,
            changes_applied_together_with_one_refused_change_nothing,
            changes_applied_together_end_the_operation_one_of_them_completes,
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
            list_pages_the_allowed_topics_in_id_order,
            list_says_more_only_past_a_full_page,
            list_leaves_out_archived_and_deleted_topics,
            list_keeps_a_topic_being_archived,
            list_depends_only_on_the_topics_the_identity_may_use,
            list_of_an_identity_holding_only_list_is_empty,
            list_denies_without_list_revoked_and_unknown_identities,
            list_shows_a_topics_current_name,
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

/// A registry that fails its first `failing` reads.
pub struct Unready<'a> {
    pub registry: &'a mut dyn RegistryRead,
    pub failing: u32,
}

impl RegistryRead for Unready<'_> {
    fn refresh(&mut self) -> Result<Option<Registry>, crate::log::StorageError> {
        if self.failing > 0 {
            self.failing -= 1;
            return Err(crate::log::StorageError::new("unreadable"));
        }
        self.registry.refresh()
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

/// Returns the change that adds identity `n` with key `n` under `name`,
/// writing `topic`.
#[must_use]
pub fn add_writer(n: u8, name: &str, topic: TopicId) -> Change {
    Change::AddIdentity {
        id: identity_id(n),
        name: name.to_owned(),
        key: key(n),
        write_topic: Some(topic),
        allowances: BTreeMap::new(),
        list: false,
    }
}

/// Returns the change that adds identity `n` with key `n` under `name`,
/// allowed `allowances`, and holding `list` if `list`.
#[must_use]
pub fn add_reader(n: u8, name: &str, allowances: &[(TopicId, Capabilities)], list: bool) -> Change {
    Change::AddIdentity {
        id: identity_id(n),
        name: name.to_owned(),
        key: key(n),
        write_topic: None,
        allowances: allowances.iter().copied().collect(),
        list,
    }
}

#[must_use]
pub fn allow(n: u8, topic: TopicId, capabilities: Capabilities) -> Change {
    Change::Allow {
        id: identity_id(n),
        allowance: Some((topic, capabilities)),
    }
}

#[must_use]
pub fn disallow(n: u8, topic: TopicId) -> Change {
    Change::Disallow {
        id: identity_id(n),
        topic: Some(topic),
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
    apply(registries, add_writer(1, "w", topic_id(1)));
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
        refused(registries, add_writer(1, "", topic_id(1))),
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
        refused(registries, add_writer(1, &longer, topic_id(1))),
        Refusal::NameTooLong
    );
    apply(registries, add_writer(1, &longest, topic_id(1)));
}

pub fn deleted_topic_keeps_its_row_and_its_identities(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_reader(
            2,
            "r",
            &[
                (topic_id(1), Capabilities::ALL),
                (topic_id(2), Capabilities::READ),
            ],
            false,
        ),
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
    assert_eq!(revoked(1), Some(false));
    assert_eq!(revoked(2), Some(false));
    assert_eq!(
        registry
            .identity(identity_id(2))
            .map(|identity| identity.allowances.len()),
        Some(2)
    );
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, None),
        Err(Denied::TopicDeleted)
    );
    for access in [Access::Read, Access::Search] {
        assert_eq!(
            registry.authorize(identity_id(2), access, Some(topic_id(1))),
            Err(Denied::TopicDeleted)
        );
    }
    assert_eq!(
        registry.authorize(identity_id(2), Access::Read, Some(topic_id(2))),
        Ok(topic_id(2))
    );
    assert_eq!(
        refused(registries, Change::RevokeIdentity { id: identity_id(3) }),
        Refusal::UnknownIdentity
    );
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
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
        write_topic: Some(topic_id(1)),
        allowances: BTreeMap::new(),
        list: false,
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
        write_topic: Some(topic_id(1)),
        allowances: BTreeMap::new(),
        list: false,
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
        write_topic: Some(topic_id(1)),
        allowances: BTreeMap::new(),
        list: false,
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
                write_topic: Some(topic_id(1)),
                allowances: BTreeMap::new(),
                list: false,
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
            add_reader(2, "w", &[(topic_id(1), Capabilities::READ)], false)
        ),
        Refusal::IdentityNameTaken
    );
}

pub fn revoked_identity_frees_its_name(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    apply(registries, add_writer(2, "w", topic_id(1)));
    let registry = registry(registries);
    assert_eq!(
        registry.live_identity("w").map(|identity| identity.id),
        Some(identity_id(2))
    );
}

pub fn identity_needs_a_capability(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    assert_eq!(
        refused(registries, add_reader(1, "r", &[], false)),
        Refusal::NoCapabilities
    );
    assert_eq!(
        refused(
            registries,
            add_reader(1, "r", &[(topic_id(1), Capabilities::NONE)], false)
        ),
        Refusal::NoCapabilities
    );
    assert_eq!(
        refused(
            registries,
            add_reader(
                1,
                "r",
                &[
                    (topic_id(1), Capabilities::READ),
                    (topic_id(2), Capabilities::NONE)
                ],
                true
            )
        ),
        Refusal::NoCapabilities
    );
}

pub fn reading_searching_or_writing_needs_a_live_topic(registries: &mut dyn Registries) {
    assert_eq!(
        refused(registries, add_writer(1, "w", topic_id(1))),
        Refusal::UnknownTopic
    );
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    assert_eq!(
        refused(registries, add_writer(1, "w", topic_id(1))),
        Refusal::TopicDeleted
    );
    for allowances in [
        [
            (topic_id(2), Capabilities::READ),
            (topic_id(1), Capabilities::READ),
        ],
        [
            (topic_id(2), Capabilities::READ),
            (topic_id(9), Capabilities::SEARCH),
        ],
    ] {
        let refusal = refused(registries, add_reader(1, "r", &allowances, false));
        let expected = if allowances[1].0 == topic_id(1) {
            Refusal::TopicDeleted
        } else {
            Refusal::UnknownTopic
        };
        assert_eq!(refusal, expected);
    }
    assert_eq!(registry(registries).identities().count(), 0);
}

pub fn identity_is_added_with_allowances_and_list(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_reader(
            1,
            "r",
            &[
                (topic_id(1), Capabilities::READ),
                (topic_id(2), Capabilities::SEARCH),
            ],
            true,
        ),
    );
    apply(registries, add_reader(2, "l", &[], true));
    let registry = registry(registries);
    let reader = registry.identity(identity_id(1)).expect("reader");
    assert_eq!(reader.write_topic, None);
    assert_eq!(
        reader.allowances,
        BTreeMap::from([
            (topic_id(1), Capabilities::READ),
            (topic_id(2), Capabilities::SEARCH)
        ])
    );
    assert!(reader.list);
    let lister = registry.identity(identity_id(2)).expect("lister");
    assert!(lister.allowances.is_empty());
    assert!(lister.list);
    assert_eq!(read(registries), Some(registry));
}

pub fn identity_is_added_with_a_write_topic_or_allowances_not_both(
    registries: &mut dyn Registries,
) {
    apply(registries, create_topic(1, "a"));
    let both = |allowances: &[(TopicId, Capabilities)], list| Change::AddIdentity {
        id: identity_id(1),
        name: "wr".into(),
        key: key(1),
        write_topic: Some(topic_id(1)),
        allowances: allowances.iter().copied().collect(),
        list,
    };
    for change in [
        both(&[(topic_id(1), Capabilities::READ)], false),
        both(&[], true),
        both(&[(topic_id(1), Capabilities::NONE)], true),
    ] {
        assert_eq!(refused(registries, change), Refusal::WriteIdentity);
    }
    assert_eq!(registry(registries).identities().count(), 0);
}

pub fn identity_is_added_with_at_most_the_first_allowances_bound(registries: &mut dyn Registries) {
    let topics: Vec<_> = (0..=MAX_FIRST_ALLOWANCES)
        .map(|n| {
            let mut id = [0; 16];
            id[..8].copy_from_slice(&(n as u64).to_be_bytes());
            TopicId(id)
        })
        .collect();
    for (n, topic) in topics.iter().enumerate() {
        apply(
            registries,
            Change::CreateTopic {
                id: *topic,
                name: format!("t{n}"),
            },
        );
    }
    let allowances: Vec<_> = topics
        .iter()
        .map(|topic| (*topic, Capabilities::SEARCH))
        .collect();
    assert_eq!(
        refused(registries, add_reader(1, "r", &allowances, false)),
        Refusal::TooManyAllowances
    );
    let first = &allowances[..MAX_FIRST_ALLOWANCES];
    apply(registries, add_reader(1, "r", first, false));
    apply(
        registries,
        allow(1, topics[MAX_FIRST_ALLOWANCES], Capabilities::SEARCH),
    );
    let registry = registry(registries);
    let reader = registry.identity(identity_id(1)).expect("reader");
    assert_eq!(reader.allowances.len(), MAX_FIRST_ALLOWANCES + 1);
    let audit = registries.writer().audit(0, 1000).expect("audit");
    assert_eq!(
        audit[MAX_FIRST_ALLOWANCES + 1].change,
        add_reader(1, "r", first, false)
    );
}

pub fn search_and_read_are_granted_apart(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        add_reader(1, "r", &[(topic_id(1), Capabilities::READ)], false),
    );
    apply(
        registries,
        add_reader(2, "s", &[(topic_id(1), Capabilities::SEARCH)], false),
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

fn allowances(registries: &mut dyn Registries, n: u8) -> (BTreeMap<TopicId, Capabilities>, bool) {
    let registry = registry(registries);
    let identity = registry.identity(identity_id(n)).expect("identity");
    (identity.allowances.clone(), identity.list)
}

pub fn allow_sets_an_allowance_in_full_or_gives_list(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_reader(1, "r", &[(topic_id(1), Capabilities::ALL)], false),
    );
    apply(registries, allow(1, topic_id(1), Capabilities::SEARCH));
    apply(registries, allow(1, topic_id(2), Capabilities::READ));
    assert_eq!(
        allowances(registries, 1),
        (
            BTreeMap::from([
                (topic_id(1), Capabilities::SEARCH),
                (topic_id(2), Capabilities::READ)
            ]),
            false
        )
    );
    let audited = registries.writer().audit(0, 10).expect("audit").len();
    apply(registries, allow(1, topic_id(2), Capabilities::READ));
    assert_eq!(
        registries.writer().audit(0, 10).expect("audit").len(),
        audited + 1
    );
    let give_list = Change::Allow {
        id: identity_id(1),
        allowance: None,
    };
    apply(registries, give_list.clone());
    assert!(allowances(registries, 1).1);
    apply(registries, give_list);
    assert!(allowances(registries, 1).1);
    assert_eq!(read(registries), Some(registry(registries)));
}

pub fn allow_is_refused_unless_the_identity_reads_and_the_topic_is_not_deleted(
    registries: &mut dyn Registries,
) {
    let give_list = |n| Change::Allow {
        id: identity_id(n),
        allowance: None,
    };
    assert_eq!(
        refused(registries, allow(1, topic_id(1), Capabilities::READ)),
        Refusal::UnknownIdentity
    );
    assert_eq!(refused(registries, give_list(1)), Refusal::UnknownIdentity);
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(registries, add_reader(1, "r", &[], true));
    assert_eq!(
        refused(registries, allow(1, topic_id(1), Capabilities::NONE)),
        Refusal::NoCapabilities
    );
    assert_eq!(
        refused(registries, allow(1, topic_id(9), Capabilities::READ)),
        Refusal::UnknownTopic
    );
    apply(registries, Change::DeleteTopic { id: topic_id(2) });
    assert_eq!(
        refused(registries, allow(1, topic_id(2), Capabilities::READ)),
        Refusal::TopicDeleted
    );
    apply(registries, archive_topic(1));
    apply(registries, allow(1, topic_id(1), Capabilities::READ));
    assert_eq!(
        registry(registries).authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Err(Denied::TopicArchived)
    );
    apply(registries, unarchive_topic(1));
    assert_eq!(
        registry(registries).authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Ok(topic_id(1))
    );
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    assert_eq!(
        refused(registries, allow(1, topic_id(1), Capabilities::READ)),
        Refusal::IdentityRevoked
    );
    assert_eq!(refused(registries, give_list(1)), Refusal::IdentityRevoked);
}

pub fn disallow_takes_what_the_identity_holds(registries: &mut dyn Registries) {
    let take_list = |n| Change::Disallow {
        id: identity_id(n),
        topic: None,
    };
    assert_eq!(
        refused(registries, disallow(1, topic_id(1))),
        Refusal::UnknownIdentity
    );
    assert_eq!(refused(registries, take_list(1)), Refusal::UnknownIdentity);
    apply(registries, create_topic(1, "a"));
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_reader(1, "r", &[(topic_id(1), Capabilities::READ)], false),
    );
    assert_eq!(
        refused(registries, disallow(1, topic_id(2))),
        Refusal::NotHeld
    );
    assert_eq!(refused(registries, take_list(1)), Refusal::NotHeld);
    apply(
        registries,
        Change::Allow {
            id: identity_id(1),
            allowance: None,
        },
    );
    apply(registries, take_list(1));
    apply(registries, disallow(1, topic_id(1)));
    assert_eq!(allowances(registries, 1), (BTreeMap::new(), false));
    assert_eq!(
        refused(registries, disallow(1, topic_id(1))),
        Refusal::NotHeld
    );
    let registry = registry(registries);
    assert!(!registry.identity(identity_id(1)).expect("identity").revoked);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Err(Denied::NoUsableTopic)
    );
    apply(registries, allow(1, topic_id(2), Capabilities::SEARCH));
    apply(registries, Change::DeleteTopic { id: topic_id(2) });
    apply(registries, disallow(1, topic_id(2)));
    apply(registries, Change::RevokeIdentity { id: identity_id(1) });
    assert_eq!(
        refused(registries, disallow(1, topic_id(1))),
        Refusal::IdentityRevoked
    );
    assert_eq!(refused(registries, take_list(1)), Refusal::IdentityRevoked);
}

/// Asserts that every identity with a write topic holds nothing else.
fn assert_write_identities_hold_nothing_else(registries: &mut dyn Registries) {
    for identity in registry(registries).identities() {
        if identity.write_topic.is_some() {
            assert!(identity.allowances.is_empty(), "{identity:?}");
            assert!(!identity.list, "{identity:?}");
        }
    }
}

pub fn a_write_identity_holds_nothing_else_through_every_change(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    let refusals = [
        (
            allow(1, topic_id(1), Capabilities::READ),
            Refusal::WriteIdentity,
        ),
        (
            allow(1, topic_id(2), Capabilities::ALL),
            Refusal::WriteIdentity,
        ),
        (
            Change::Allow {
                id: identity_id(1),
                allowance: None,
            },
            Refusal::WriteIdentity,
        ),
        (disallow(1, topic_id(1)), Refusal::NotHeld),
        (
            Change::Disallow {
                id: identity_id(1),
                topic: None,
            },
            Refusal::NotHeld,
        ),
    ];
    let changes = [
        Change::RenameTopic {
            id: topic_id(1),
            name: "c".into(),
        },
        archive_topic(1),
        unarchive_topic(1),
        Change::DeleteTopic { id: topic_id(1) },
        Change::RevokeIdentity { id: identity_id(1) },
    ];
    for change in changes {
        for (refused_change, refusal) in &refusals {
            assert_eq!(refused(registries, refused_change.clone()), *refusal);
            assert_write_identities_hold_nothing_else(registries);
        }
        apply(registries, change);
        assert_write_identities_hold_nothing_else(registries);
    }
    for (refused_change, _) in refusals {
        assert_eq!(
            refused(registries, refused_change),
            Refusal::IdentityRevoked
        );
    }
    let registry = registry(registries);
    assert_eq!(
        registry
            .identity(identity_id(1))
            .map(|identity| identity.write_topic),
        Some(Some(topic_id(1)))
    );
}

pub fn capabilities_can_be_taken_away(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        add_reader(1, "rs", &[(topic_id(1), Capabilities::ALL)], false),
    );
    apply(registries, allow(1, topic_id(1), Capabilities::READ));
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
        registry.authorize(identity_id(1), Access::Write, None),
        Err(Denied::Lacks(Access::Write))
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
    let set = Change::Allow {
        id: identity_id(1),
        allowance: None,
    };
    assert_eq!(
        refused(registries, revoke.clone()),
        Refusal::UnknownIdentity
    );
    assert_eq!(refused(registries, set.clone()), Refusal::UnknownIdentity);
    apply(registries, create_topic(1, "a"));
    apply(
        registries,
        add_reader(1, "r", &[(topic_id(1), Capabilities::READ)], false),
    );
    apply(registries, revoke.clone());
    assert_eq!(refused(registries, revoke), Refusal::IdentityRevoked);
    assert_eq!(refused(registries, set), Refusal::IdentityRevoked);
}

pub fn authorize_returns_the_identitys_topic(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    apply(
        registries,
        add_reader(2, "r", &[(topic_id(2), Capabilities::READ)], false),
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
            registry.authorize(identity_id(2), access, Some(topic_id(1))),
            Ok(topic_id(1))
        );
        for named in [Some(topic_id(2)), Some(topic_id(3)), Some(topic_id(9))] {
            assert_eq!(
                registry.authorize(identity_id(2), access, named),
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

pub fn authorize_per_topic_allows_only_an_allowed_live_topic(registries: &mut dyn Registries) {
    for n in 1..=5 {
        apply(registries, create_topic(n, &n.to_string()));
    }
    apply(
        registries,
        add_reader(
            1,
            "r",
            &[
                (topic_id(1), Capabilities::READ),
                (topic_id(2), Capabilities::ALL),
                (topic_id(4), Capabilities::ALL),
                (topic_id(5), Capabilities::ALL),
            ],
            false,
        ),
    );
    apply(registries, archive_topic(4));
    apply(registries, Change::DeleteTopic { id: topic_id(5) });
    let registry = registry(registries);
    let authorize = |access, n| registry.authorize(identity_id(1), access, Some(topic_id(n)));
    assert_eq!(authorize(Access::Read, 1), Ok(topic_id(1)));
    assert_eq!(authorize(Access::Search, 2), Ok(topic_id(2)));
    assert_eq!(authorize(Access::Read, 2), Ok(topic_id(2)));
    assert_eq!(
        authorize(Access::Search, 1),
        Err(Denied::Lacks(Access::Search))
    );
    for access in [Access::Read, Access::Search] {
        assert_eq!(authorize(access, 3), Err(Denied::NoUsableTopic));
        assert_eq!(authorize(access, 9), Err(Denied::NoUsableTopic));
        assert_eq!(authorize(access, 4), Err(Denied::TopicArchived));
        assert_eq!(authorize(access, 5), Err(Denied::TopicDeleted));
    }
    assert_eq!(
        registry.authorize(identity_id(1), Access::Write, Some(topic_id(1))),
        Err(Denied::Lacks(Access::Write))
    );
}

pub fn authorize_naming_no_topic_takes_the_only_live_allowed_topic(
    registries: &mut dyn Registries,
) {
    for n in 1..=3 {
        apply(registries, create_topic(n, &n.to_string()));
    }
    apply(
        registries,
        add_reader(
            1,
            "r",
            &[
                (topic_id(1), Capabilities::READ),
                (topic_id(2), Capabilities::ALL),
                (topic_id(3), Capabilities::ALL),
            ],
            false,
        ),
    );
    apply(registries, archive_topic(2));
    apply(registries, Change::DeleteTopic { id: topic_id(3) });
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, None),
        Ok(topic_id(1))
    );
    assert_eq!(
        registry.authorize(identity_id(1), Access::Search, None),
        Err(Denied::Lacks(Access::Search))
    );
}

pub fn authorize_naming_no_topic_denies_none_or_several_live_allowed_topics(
    registries: &mut dyn Registries,
) {
    for n in 1..=3 {
        apply(registries, create_topic(n, &n.to_string()));
    }
    apply(
        registries,
        add_reader(
            1,
            "several",
            &[
                (topic_id(1), Capabilities::ALL),
                (topic_id(2), Capabilities::ALL),
            ],
            false,
        ),
    );
    apply(
        registries,
        add_reader(2, "archived", &[(topic_id(3), Capabilities::ALL)], false),
    );
    apply(registries, add_reader(3, "listing", &[], true));
    apply(registries, archive_topic(3));
    let authorize = |registries: &mut dyn Registries, identity, access| {
        registry(registries).authorize(identity_id(identity), access, None)
    };
    for access in [Access::Read, Access::Search] {
        for identity in [1, 2, 3] {
            assert_eq!(
                authorize(registries, identity, access),
                Err(Denied::NoUsableTopic),
                "{access:?} {identity}"
            );
        }
    }
    apply(registries, archive_topic(2));
    for access in [Access::Read, Access::Search] {
        assert_eq!(authorize(registries, 1, access), Ok(topic_id(1)));
    }
}

pub fn authorize_denies_missing_capability(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(
        registries,
        add_reader(2, "r", &[(topic_id(1), Capabilities::READ)], false),
    );
    let registry = registry(registries);
    assert_eq!(
        registry.authorize(identity_id(1), Access::Read, Some(topic_id(1))),
        Err(Denied::NoUsableTopic)
    );
    assert_eq!(
        registry.authorize(identity_id(2), Access::Write, None),
        Err(Denied::Lacks(Access::Write))
    );
}

pub fn holds_counts_topics_not_deleted_and_list(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "b"));
    apply(registries, create_topic(3, "c"));
    apply(
        registries,
        add_reader(
            2,
            "r",
            &[
                (topic_id(2), Capabilities::READ),
                (topic_id(3), Capabilities::SEARCH),
            ],
            false,
        ),
    );
    apply(registries, add_reader(3, "l", &[], true));
    let holds = |registries: &mut dyn Registries, n| {
        let registry = registry(registries);
        let identity = registry.identity(identity_id(n)).expect("identity");
        [
            Capability::Write,
            Capability::Read,
            Capability::Search,
            Capability::List,
        ]
        .map(|capability| registry.holds(identity, capability))
    };
    assert_eq!(holds(registries, 1), [true, false, false, false]);
    assert_eq!(holds(registries, 2), [false, true, true, false]);
    assert_eq!(holds(registries, 3), [false, false, false, true]);
    apply(registries, archive_topic(1));
    apply(registries, archive_topic(2));
    assert_eq!(holds(registries, 1), [true, false, false, false]);
    assert_eq!(holds(registries, 2), [false, true, true, false]);
    apply(registries, Change::DeleteTopic { id: topic_id(1) });
    apply(registries, Change::DeleteTopic { id: topic_id(3) });
    assert_eq!(holds(registries, 1), [false; 4]);
    assert_eq!(holds(registries, 2), [false, true, false, false]);
    apply(registries, disallow(2, topic_id(2)));
    assert_eq!(holds(registries, 2), [false; 4]);
    apply(
        registries,
        Change::Disallow {
            id: identity_id(3),
            topic: None,
        },
    );
    assert_eq!(holds(registries, 3), [false; 4]);
    let registry = registry(registries);
    assert!(registry.identities().all(|identity| !identity.revoked));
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
        add_reader(1, "x", &[(topic_id(1), Capabilities::READ)], false),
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
        create_topic(2, "c"),
        add_writer(1, "w", topic_id(1)),
        add_reader(
            2,
            "rs",
            &[
                (topic_id(1), Capabilities::ALL),
                (topic_id(2), Capabilities::SEARCH),
            ],
            true,
        ),
        add_reader(3, "l", &[], true),
        allow(2, topic_id(1), Capabilities::READ),
        Change::Allow {
            id: identity_id(3),
            allowance: None,
        },
        disallow(2, topic_id(2)),
        Change::Disallow {
            id: identity_id(2),
            topic: None,
        },
        Change::RevokeIdentity { id: identity_id(3) },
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

const REQUEST_AT: Timestamp = Timestamp(2_000);
const REQUEST_UID: Option<u32> = Some(1000);

fn apply_all(registries: &mut dyn Registries, changes: &[Change]) -> Result<(), ChangeError> {
    registries
        .writer()
        .apply_all_by(changes, REQUEST_AT, REQUEST_UID)
}

/// The two changes that replace identity `1`, named `w`, with identity `2`
/// of the same name, writing topic `1`.
fn replace_writer() -> [Change; 2] {
    [
        Change::RevokeIdentity { id: identity_id(1) },
        add_writer(2, "w", topic_id(1)),
    ]
}

pub fn changes_applied_together_are_audited_under_consecutive_seqs(
    registries: &mut dyn Registries,
) {
    topic_with_writer(registries);
    read(registries);
    apply_all(registries, &replace_writer()).expect("applied");
    let registry = registry(registries);
    assert!(registry.identity(identity_id(1)).expect("kept").revoked);
    assert_eq!(
        registry.live_identity("w").map(|identity| identity.id),
        Some(identity_id(2))
    );
    let expected: Vec<_> = (3..)
        .zip(replace_writer())
        .map(|(seq, change)| Audited {
            seq,
            at: REQUEST_AT,
            uid: REQUEST_UID,
            change,
        })
        .collect();
    assert_eq!(registries.writer().audit(2, 10).unwrap(), expected);
    assert_eq!(read(registries), Some(registry));
    assert_eq!(read(registries), None);
    apply(registries, create_topic(2, "b"));
    assert_eq!(registries.writer().audit(4, 10).unwrap()[0].seq, 5);
}

pub fn changes_applied_together_with_one_refused_change_nothing(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, create_topic(2, "gone"));
    apply(registries, Change::DeleteTopic { id: topic_id(2) });
    let before = registry(registries);
    let audit = registries.writer().audit(0, 10).unwrap();
    read(registries);
    let add = |key: PublicKey, write_topic, allowances: BTreeMap<_, _>, list| Change::AddIdentity {
        id: identity_id(2),
        name: "w".into(),
        key,
        write_topic,
        allowances,
        list,
    };
    let too_many = (0..=MAX_FIRST_ALLOWANCES)
        .map(|n| {
            let mut id = [3; 16];
            id[..8].copy_from_slice(&u64::try_from(n).unwrap().to_be_bytes());
            (TopicId(id), Capabilities::READ)
        })
        .collect();
    let revoke = Change::RevokeIdentity { id: identity_id(1) };
    for (added, refusal) in [
        (
            add(key(1), Some(topic_id(1)), BTreeMap::new(), false),
            Refusal::KeyTaken,
        ),
        (
            Change::AddIdentity {
                id: identity_id(1),
                name: "w".into(),
                key: key(2),
                write_topic: Some(topic_id(1)),
                allowances: BTreeMap::new(),
                list: false,
            },
            Refusal::IdentityExists,
        ),
        (
            add(
                PublicKey([0; 32]),
                Some(topic_id(1)),
                BTreeMap::new(),
                false,
            ),
            Refusal::SmallOrderKey,
        ),
        (
            add(key(2), None, BTreeMap::new(), false),
            Refusal::NoCapabilities,
        ),
        (
            add(
                key(2),
                None,
                [(topic_id(1), Capabilities::NONE)].into(),
                false,
            ),
            Refusal::NoCapabilities,
        ),
        (
            add(key(2), Some(topic_id(1)), BTreeMap::new(), true),
            Refusal::WriteIdentity,
        ),
        (
            add(key(2), None, too_many, false),
            Refusal::TooManyAllowances,
        ),
        (
            add(key(2), Some(topic_id(9)), BTreeMap::new(), false),
            Refusal::UnknownTopic,
        ),
        (
            add(key(2), Some(topic_id(2)), BTreeMap::new(), false),
            Refusal::TopicDeleted,
        ),
    ] {
        assert!(
            matches!(
                apply_all(registries, &[revoke.clone(), added]),
                Err(ChangeError::Refused(refused)) if refused == refusal
            ),
            "{refusal:?}"
        );
        assert_eq!(registry(registries), before, "{refusal:?}");
        assert_eq!(registries.writer().audit(0, 10).unwrap(), audit);
        assert_eq!(read(registries), None, "{refusal:?}");
    }
    assert!(matches!(
        apply_all(
            registries,
            &[
                Change::RevokeIdentity { id: identity_id(9) },
                add(key(2), Some(topic_id(1)), BTreeMap::new(), false),
            ]
        ),
        Err(ChangeError::Refused(Refusal::UnknownIdentity))
    ));
    assert_eq!(registry(registries), before);
    assert_eq!(registries.writer().audit(0, 10).unwrap(), audit);
}

pub fn changes_applied_together_end_the_operation_one_of_them_completes(
    registries: &mut dyn Registries,
) {
    topic_with_writer(registries);
    begin(
        registries,
        Operation::Archiving {
            id: operation_id(1),
            topic: topic_id(1),
        },
    );
    apply_all(registries, &[create_topic(2, "b"), archive_topic(1)]).expect("applied");
    assert_eq!(operation(registries), None);
    assert_eq!(state(registries, 1), TopicState::Archived(end(1)));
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
    apply(registries, add_writer(1, "w", topic_id(1)));
    apply(
        registries,
        add_reader(2, "r", &[(topic_id(1), Capabilities::ALL)], true),
    );
    apply(registries, allow(2, topic_id(1), Capabilities::READ));
    apply(registries, disallow(2, topic_id(1)));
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
    assert!(!registry.identity(identity_id(1)).expect("identity").revoked);
    assert_eq!(registry.topic_named("a"), None);
}

pub fn identity_is_added_to_an_archived_topic(registries: &mut dyn Registries) {
    apply(registries, create_topic(1, "a"));
    apply(registries, archive_topic(1));
    apply(registries, add_writer(1, "w", topic_id(1)));
    apply(
        registries,
        add_reader(2, "r", &[(topic_id(1), Capabilities::READ)], false),
    );
    let registry = registry(registries);
    let identity = registry.identity(identity_id(1)).expect("identity");
    assert_eq!(identity.write_topic, Some(topic_id(1)));
    let identity = registry.identity(identity_id(2)).expect("identity");
    assert_eq!(
        identity.allowances.keys().collect::<Vec<_>>(),
        [&topic_id(1)]
    );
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
        audited(2, add_writer(1, "w", topic_id(1))),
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

/// Applies topic `1`, identity `1`, which writes it, and identity `2`,
/// which reads and searches it.
fn topic_with_user(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(
        registries,
        add_reader(2, "u", &[(topic_id(1), Capabilities::ALL)], false),
    );
}

/// Authorizes `access` to topic `1` for identity `1` writing, `2` reading.
fn authorized(registries: &mut dyn Registries, access: Access) -> Result<TopicId, Denied> {
    let identity = if access == Access::Write { 1 } else { 2 };
    registry(registries).authorize(identity_id(identity), access, Some(topic_id(1)))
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

/// Returns the capabilities identity `1` of the list cases holds on topic
/// `n`: read on odd topics, read and search on even ones.
fn listed_capabilities(n: u8) -> Capabilities {
    if n.is_multiple_of(2) {
        Capabilities::ALL
    } else {
        Capabilities::READ
    }
}

fn listed(n: u8) -> ListedTopic {
    ListedTopic {
        id: topic_id(n),
        name: n.to_string(),
        capabilities: listed_capabilities(n),
    }
}

/// Applies topics `1` to `count`, each named its number, and identity `1`,
/// which holds `list` and an allowance of each.
fn lister_of(registries: &mut dyn Registries, count: u8) {
    for n in 1..=count {
        apply(registries, create_topic(n, &n.to_string()));
    }
    let allowances: Vec<_> = (1..=count)
        .map(|n| (topic_id(n), listed_capabilities(n)))
        .collect();
    apply(registries, add_reader(1, "l", &allowances, true));
}

fn page(registries: &mut dyn Registries, after: Option<u8>) -> TopicPage {
    registry(registries)
        .list(identity_id(1), after.map(topic_id))
        .expect("list")
}

pub fn list_pages_the_allowed_topics_in_id_order(registries: &mut dyn Registries) {
    lister_of(registries, 70);
    assert_eq!(
        page(registries, None),
        TopicPage {
            topics: (1..=64).map(listed).collect(),
            more: true,
        }
    );
    assert_eq!(
        page(registries, Some(64)),
        TopicPage {
            topics: (65..=70).map(listed).collect(),
            more: false,
        }
    );
    assert_eq!(
        page(registries, Some(70)),
        TopicPage {
            topics: Vec::new(),
            more: false,
        }
    );
    let mut after_two = [2; 16];
    after_two[15] = 3;
    assert!(TopicId(after_two) > topic_id(2) && TopicId(after_two) < topic_id(3));
    let from_unknown = registry(registries)
        .list(identity_id(1), Some(TopicId(after_two)))
        .expect("list");
    assert_eq!(from_unknown.topics.first(), Some(&listed(3)));
    assert_eq!(from_unknown.topics.len(), TopicPage::MOST);
    assert!(from_unknown.more);
}

pub fn list_says_more_only_past_a_full_page(registries: &mut dyn Registries) {
    lister_of(registries, 65);
    let first = page(registries, None);
    assert_eq!(first.topics.len(), TopicPage::MOST);
    assert!(first.more);
    assert_eq!(page(registries, Some(1)).topics.len(), TopicPage::MOST);
    assert!(!page(registries, Some(1)).more);
    apply(registries, disallow(1, topic_id(65)));
    let first = page(registries, None);
    assert_eq!(first.topics, (1..=64).map(listed).collect::<Vec<_>>());
    assert!(!first.more);
}

pub fn list_leaves_out_archived_and_deleted_topics(registries: &mut dyn Registries) {
    lister_of(registries, 68);
    apply(registries, archive_topic(3));
    apply(registries, Change::DeleteTopic { id: topic_id(5) });
    let expected = |range: std::ops::RangeInclusive<u8>| {
        range
            .filter(|n| ![3, 5].contains(n))
            .map(listed)
            .collect::<Vec<_>>()
    };
    let first = page(registries, None);
    assert_eq!(first.topics, expected(1..=66));
    assert!(first.more);
    apply(registries, archive_topic(67));
    apply(registries, Change::DeleteTopic { id: topic_id(68) });
    let first = page(registries, None);
    assert_eq!(first.topics, expected(1..=66));
    assert!(!first.more);
    apply(registries, unarchive_topic(3));
    assert_eq!(page(registries, None).topics.get(2), Some(&listed(3)));
}

pub fn list_keeps_a_topic_being_archived(registries: &mut dyn Registries) {
    lister_of(registries, 3);
    begin(
        registries,
        Operation::Archiving {
            id: operation_id(1),
            topic: topic_id(2),
        },
    );
    assert_eq!(
        page(registries, None).topics,
        (1..=3).map(listed).collect::<Vec<_>>()
    );
}

pub fn list_depends_only_on_the_topics_the_identity_may_use(registries: &mut dyn Registries) {
    lister_of(registries, 66);
    let afters = [None, Some(0), Some(1), Some(64), Some(66), Some(200)];
    let pages = |registries: &mut dyn Registries| afters.map(|after| page(registries, after));
    let before = pages(registries);
    for n in 100..=110 {
        apply(registries, create_topic(n, &n.to_string()));
    }
    apply(registries, allow(1, topic_id(100), Capabilities::ALL));
    apply(registries, allow(1, topic_id(101), Capabilities::READ));
    apply(registries, archive_topic(100));
    apply(registries, Change::DeleteTopic { id: topic_id(101) });
    apply(registries, archive_topic(102));
    apply(
        registries,
        add_reader(2, "other", &[(topic_id(103), Capabilities::ALL)], true),
    );
    assert_eq!(pages(registries), before);
}

pub fn list_of_an_identity_holding_only_list_is_empty(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(registries, add_reader(2, "l", &[], true));
    assert_eq!(
        registry(registries).list(identity_id(2), None),
        Ok(TopicPage::default())
    );
}

pub fn list_denies_without_list_revoked_and_unknown_identities(registries: &mut dyn Registries) {
    topic_with_writer(registries);
    apply(
        registries,
        add_reader(2, "r", &[(topic_id(1), Capabilities::ALL)], false),
    );
    apply(
        registries,
        add_reader(3, "l", &[(topic_id(1), Capabilities::ALL)], true),
    );
    let list = |registries: &mut dyn Registries, n| registry(registries).list(identity_id(n), None);
    assert_eq!(list(registries, 1), Err(Denied::NoList));
    assert_eq!(list(registries, 2), Err(Denied::NoList));
    assert_eq!(list(registries, 9), Err(Denied::UnknownIdentity));
    assert!(list(registries, 3).is_ok());
    apply(
        registries,
        Change::Disallow {
            id: identity_id(3),
            topic: None,
        },
    );
    assert_eq!(list(registries, 3), Err(Denied::NoList));
    apply(
        registries,
        Change::Allow {
            id: identity_id(3),
            allowance: None,
        },
    );
    assert!(list(registries, 3).is_ok());
    apply(registries, Change::RevokeIdentity { id: identity_id(3) });
    assert_eq!(list(registries, 3), Err(Denied::Revoked));
}

pub fn list_shows_a_topics_current_name(registries: &mut dyn Registries) {
    lister_of(registries, 2);
    apply(
        registries,
        Change::RenameTopic {
            id: topic_id(2),
            name: "renamed".to_owned(),
        },
    );
    assert_eq!(
        page(registries, None).topics,
        [
            listed(1),
            ListedTopic {
                name: "renamed".to_owned(),
                ..listed(2)
            }
        ]
    );
}
