use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use taipe_core::index;
use taipe_core::log::{IdentityId, StorageError, TopicId};
use taipe_core::registry::{
    Access, Capabilities, Change, Denied, MemoryRegistry, Operation, OperationId, PublicKey,
    Registry, RegistryRead, RegistryWrite,
};
use taipe_roles::acl::{AclError, Authorize, Config, Hello, Refused, Server, Service};

const TOPIC: TopicId = TopicId([1; 16]);
const WRITER: IdentityId = IdentityId([7; 16]);
const READER: IdentityId = IdentityId([8; 16]);
const WRITER_KEY: PublicKey = PublicKey([7; 32]);
const READER_KEY: PublicKey = PublicKey([8; 32]);

fn started() -> Timestamp {
    Timestamp::from_second(1_800_000_000).unwrap()
}

fn after_start(seconds: i64) -> Timestamp {
    started() + SignedDuration::from_secs(seconds)
}

fn ingest() -> Config {
    Config {
        accesses: vec![Access::Write],
        freshness: Duration::from_secs(120),
        recorded: 256,
    }
}

fn apply(registry: &mut MemoryRegistry, change: Change) {
    registry.apply(change, index::Timestamp(0)).unwrap();
}

/// Returns a registry with `TOPIC`, a writer of it and a reader of it.
fn registry() -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    apply(
        &mut registry,
        Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        },
    );
    for (id, name, key, capabilities) in [
        (
            WRITER,
            "writer",
            WRITER_KEY,
            Capabilities {
                write: true,
                ..Capabilities::default()
            },
        ),
        (
            READER,
            "reader",
            READER_KEY,
            Capabilities {
                read: true,
                search: true,
                ..Capabilities::default()
            },
        ),
    ] {
        apply(
            &mut registry,
            Change::AddIdentity {
                id,
                name: name.into(),
                key,
                capabilities,
                topic: Some(TOPIC),
            },
        );
    }
    registry
}

fn hello(key: PublicKey, timestamp: Timestamp) -> Hello {
    other_hello(key, timestamp, 0)
}

/// Returns the `n`-th of distinct hellos from `key` at `timestamp`; the same
/// `n` is a replay.
fn other_hello(key: PublicKey, timestamp: Timestamp, n: u8) -> Hello {
    let mut hash = [n; 32];
    hash[..8].copy_from_slice(&timestamp.as_nanosecond().to_le_bytes()[..8]);
    hash[8..16].copy_from_slice(&key.0[..8]);
    Hello {
        key,
        timestamp,
        hash,
    }
}

fn write(identity: IdentityId) -> Authorize {
    Authorize {
        identity,
        access: Access::Write,
    }
}

#[test]
fn a_fresh_handshake_of_a_live_identity_is_accepted() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    let now = after_start(10);
    assert_eq!(server.hello_at(hello(WRITER_KEY, now), now), Ok(WRITER));
}

#[test]
fn a_handshake_is_refused_for_a_key_that_cannot_use_this_listener() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    let now = after_start(10);
    assert_eq!(
        server.hello_at(hello(PublicKey([9; 32]), now), now),
        Err(Refused::UnknownKey)
    );
    assert_eq!(
        server.hello_at(hello(READER_KEY, now), now),
        Err(Refused::NoAccess)
    );
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, now), now),
        Err(Refused::Revoked)
    );
}

#[test]
fn a_handshake_outside_the_freshness_window_is_stale() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    let now = after_start(1000);
    for timestamp in [after_start(1000 - 121), after_start(1000 + 121)] {
        assert_eq!(
            server.hello_at(hello(WRITER_KEY, timestamp), now),
            Err(Refused::Stale)
        );
    }
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, after_start(1000 + 120)), now),
        Ok(WRITER)
    );
}

#[test]
fn a_hello_answered_before_is_a_replay_whatever_the_order() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        accesses: vec![Access::Read, Access::Search, Access::Write],
        ..ingest()
    };
    let mut server = Server::new(&mut reader, config, started());
    let now = after_start(60);
    let first = after_start(30);
    assert_eq!(server.hello_at(hello(WRITER_KEY, first), now), Ok(WRITER));
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, first), now),
        Err(Refused::Replayed)
    );
    for accepted in [
        hello(WRITER_KEY, after_start(29)),
        other_hello(WRITER_KEY, first, 1),
        hello(READER_KEY, first),
    ] {
        assert!(server.hello_at(accepted, now).is_ok(), "{accepted:?}");
    }
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, after_start(29)), now),
        Err(Refused::Replayed)
    );
}

#[test]
fn a_full_record_refuses_hellos_as_old_as_those_it_forgot() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        recorded: 2,
        ..ingest()
    };
    let mut server = Server::new(&mut reader, config, started());
    let now = after_start(60);
    for second in [10, 20, 30] {
        let at = after_start(second);
        assert_eq!(server.hello_at(hello(WRITER_KEY, at), now), Ok(WRITER));
    }
    assert_eq!(
        server.hello_at(other_hello(WRITER_KEY, after_start(10), 1), now),
        Err(Refused::Replayed)
    );
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, after_start(15)), now),
        Ok(WRITER)
    );
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, after_start(20)), now),
        Err(Refused::Replayed)
    );
}

#[test]
fn a_hello_forgotten_as_it_left_the_window_stays_refused_if_the_clock_steps_back() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    let at = after_start(10);
    assert_eq!(server.hello_at(hello(WRITER_KEY, at), at), Ok(WRITER));
    let later = after_start(10 + 121);
    assert_eq!(server.hello_at(hello(WRITER_KEY, later), later), Ok(WRITER));
    assert_eq!(
        server.hello_at(hello(WRITER_KEY, at), after_start(20)),
        Err(Refused::Replayed)
    );
}

#[test]
fn a_handshake_from_before_the_start_is_a_replay() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    let now = after_start(1);
    for timestamp in [after_start(-1), started()] {
        assert_eq!(
            server.hello_at(hello(WRITER_KEY, timestamp), now),
            Err(Refused::Replayed)
        );
    }
}

#[test]
fn only_the_configured_accesses_are_authorized() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    assert_eq!(server.authorize(write(WRITER)), Ok(TOPIC));
    assert_eq!(
        server.authorize(Authorize {
            identity: READER,
            access: Access::Read,
        }),
        Err(AclError::Denied(Denied::Lacks(Access::Read)))
    );
    assert_eq!(
        server.authorize(write(READER)),
        Err(AclError::Denied(Denied::Lacks(Access::Write)))
    );
}

#[test]
fn a_change_to_the_registry_applies_to_the_next_request() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    assert_eq!(server.authorize(write(WRITER)), Ok(TOPIC));
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    assert_eq!(
        server.authorize(write(WRITER)),
        Err(AclError::Denied(Denied::Revoked))
    );
}

#[test]
fn writes_are_denied_while_the_topic_is_being_archived() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    assert_eq!(server.authorize(write(WRITER)), Ok(TOPIC));
    registry
        .begin(Operation::Archiving {
            id: OperationId([1; 16]),
            topic: TOPIC,
        })
        .unwrap();
    assert_eq!(
        server.authorize(write(WRITER)),
        Err(AclError::Denied(Denied::BeingArchived))
    );
    registry.end_operation().unwrap();
    assert_eq!(server.authorize(write(WRITER)), Ok(TOPIC));
}

#[test]
fn a_missing_registry_denies_everything() {
    let mut reader = MemoryRegistry::new().reader();
    let mut server = Server::new(&mut reader, ingest(), started());
    assert_eq!(
        server.authorize(write(WRITER)),
        Err(AclError::Denied(Denied::UnknownIdentity))
    );
}

struct Unreadable;

impl RegistryRead for Unreadable {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        Err(StorageError::new("disk on fire"))
    }
}

#[test]
fn a_registry_that_cannot_be_read_fails_the_request() {
    let mut reader = Unreadable;
    let mut server = Server::new(&mut reader, ingest(), started());
    assert!(matches!(
        server.authorize(write(WRITER)),
        Err(AclError::Storage(_))
    ));
    let now = after_start(1);
    assert!(matches!(
        server.hello_at(hello(WRITER_KEY, now), now),
        Err(Refused::Storage(_))
    ));
}
