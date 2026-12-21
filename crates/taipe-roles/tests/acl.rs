use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use bytes::Bytes;
use jiff::{SignedDuration, Timestamp};
use proptest::prelude::*;
use taipe_core::index;
use taipe_core::log::{IdentityId, StorageError, TopicId};
use taipe_core::registry::conformance::Unreadable;
use taipe_core::registry::{
    Capabilities, Capability, Change, ListedTopic, MemoryRegistry, Operation, OperationId,
    PublicKey, RegistryRead, RegistryWrite, TopicPage,
};
use taipe_ipc::{Client, IncarnationId};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_roles::acl::{
    Acl, Admit, Admitted, Authorize, AuthorizeList, Caps, Closed, Config, Refused, Request, Server,
    Service, Tickets, Unauthorized, Vouchers,
};
use taipe_wire::auth::{
    Authorized, ConnectionId, Listener, MAC_LEN, Method, Ticket, TicketKey, Voucher, WorkerKeys,
};
use taipe_wire::message::write_message;
use taipe_wire::noise::Hello;
use taipe_wire::query::{self as wire, QueryServer};
use zeroize::Zeroizing;

mod counted;
pub mod keys;
mod reported;

use keys::{connection_key_root, ticket_key, voucher_key};
use reported::Log;

const TOPIC: TopicId = TopicId([1; 16]);
const WRITER: IdentityId = IdentityId([7; 16]);
const READER: IdentityId = IdentityId([8; 16]);
const OTHER_WRITER: IdentityId = IdentityId([10; 16]);
const THIRD_WRITER: IdentityId = IdentityId([11; 16]);
const WRITER_KEY: PublicKey = PublicKey([7; 32]);
const OTHER_WRITER_KEY: PublicKey = PublicKey([10; 32]);
const THIRD_WRITER_KEY: PublicKey = PublicKey([11; 32]);
const READER_KEY: PublicKey = PublicKey([8; 32]);
const PRIMARY: [u8; 32] = [11; 32];
const PREVIOUS: [u8; 32] = [12; 32];
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(90);
/// When the tickets of these tests are minted, on the shared clock.
const MINTED: u64 = 1 << 40;
/// The lifetime of the tickets' connections, past every time the tests
/// authorize at, the shared clock's included.
const LIFETIME: u64 = 1 << 62;

fn started() -> Timestamp {
    Timestamp::from_second(1_800_000_000).unwrap()
}

fn after_start(seconds: i64) -> Timestamp {
    started() + SignedDuration::from_secs(seconds)
}

fn ingest() -> Config {
    Config {
        capabilities: vec![Capability::Write],
        freshness: Duration::from_secs(120),
        recorded: 256,
    }
}

/// A ticket key other than the one the tests' key holder and ACL server
/// share.
fn other_ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([6; TicketKey::LEN]))
}

fn tickets() -> Tickets {
    Tickets {
        key: ticket_key(),
        listener: Listener::Ingest,
        handshake_timeout: HANDSHAKE_TIMEOUT,
        primary: PRIMARY,
    }
}

/// Returns caps of `connections` in all and `per_identity` for each
/// identity.
fn caps(connections: usize, per_identity: usize) -> Caps {
    Caps {
        connections: NonZeroUsize::new(connections).unwrap(),
        per_identity: NonZeroUsize::new(per_identity).unwrap(),
    }
}

/// Caps that the tests which do not test them never reach.
fn roomy() -> Caps {
    caps(64, 64)
}

fn server(registry: &mut dyn RegistryRead, config: Config) -> Server<'_> {
    capped(registry, config, roomy())
}

fn capped(registry: &mut dyn RegistryRead, config: Config, caps: Caps) -> Server<'_> {
    Server::new(
        registry,
        config,
        tickets(),
        vouchers(),
        caps,
        started(),
        &taipe_core::clock::SystemClock,
    )
}

const SEARCH_VOUCHER: Duration = Duration::from_secs(5);
const SHOW_VOUCHER: Duration = Duration::from_secs(1);
const DRAIN: Duration = Duration::from_secs(10);

fn vouchers() -> Vouchers {
    Vouchers {
        key: voucher_key(),
        search: SEARCH_VOUCHER,
        show: SHOW_VOUCHER,
        drain: DRAIN,
    }
}

fn apply(registry: &mut MemoryRegistry, change: Change) {
    registry.apply(change, index::Timestamp(0)).unwrap();
}

/// Returns a registry with `TOPIC`, three writers of it and a reader of it.
fn registry() -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    apply(
        &mut registry,
        Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        },
    );
    for (id, name, key, allowance) in [
        (WRITER, "writer", WRITER_KEY, None),
        (OTHER_WRITER, "other writer", OTHER_WRITER_KEY, None),
        (THIRD_WRITER, "third writer", THIRD_WRITER_KEY, None),
        (READER, "reader", READER_KEY, Some(Capabilities::ALL)),
    ] {
        add(&mut registry, id, name, key, allowance);
    }
    registry
}

/// Adds an identity allowed `TOPIC` with `allowance`, or writing it if
/// `None`.
fn add(
    registry: &mut MemoryRegistry,
    id: IdentityId,
    name: &str,
    key: PublicKey,
    allowance: Option<Capabilities>,
) {
    apply(
        registry,
        Change::AddIdentity {
            id,
            name: name.into(),
            key,
            write_topic: allowance.is_none().then_some(TOPIC),
            allowances: allowance
                .map(|capabilities| (TOPIC, capabilities))
                .into_iter()
                .collect(),
            list: false,
        },
    );
}

/// Returns the `n`-th of distinct hellos from `key` at `timestamp` to the
/// primary key; the same `n` is a replay.
fn other_hello(key: PublicKey, timestamp: Timestamp, n: u8) -> Hello {
    let mut hash = [n; 32];
    hash[..8].copy_from_slice(&timestamp.as_nanosecond().to_le_bytes()[..8]);
    hash[8..16].copy_from_slice(&key.0[..8]);
    Hello {
        key,
        timestamp,
        hash,
        server: PRIMARY,
    }
}

fn hello(key: PublicKey, timestamp: Timestamp) -> Hello {
    other_hello(key, timestamp, 0)
}

/// Returns the ticket of `hello` as the key holder mints it at `MINTED`.
fn ticket(hello: &Hello) -> Admit {
    minted(hello, Listener::Ingest, &ticket_key())
}

/// Returns a connection id of its own for each of the hellos these tests
/// make.
fn connection_of(hello: &Hello) -> ConnectionId {
    ConnectionId(std::array::from_fn(|i| hello.hash[i] ^ hello.hash[i + 16]))
}

fn minted(hello: &Hello, listener: Listener, key: &TicketKey) -> Admit {
    sealed(hello, listener, key, connection_of(hello))
}

/// Returns the ticket of `hello` minted for `connection`, as a key holder
/// mints one for a hello sent again.
fn ticket_for(hello: &Hello, connection: ConnectionId) -> Admit {
    sealed(hello, Listener::Ingest, &ticket_key(), connection)
}

fn sealed(hello: &Hello, listener: Listener, key: &TicketKey, connection: ConnectionId) -> Admit {
    lasting(hello, listener, key, connection, LIFETIME)
}

/// Returns the ticket of `hello` minted at `MINTED` for `connection`,
/// lasting `lifetime`.
fn lasting(
    hello: &Hello,
    listener: Listener,
    key: &TicketKey,
    connection: ConnectionId,
    lifetime: u64,
) -> Admit {
    let n = hello.hash[0];
    Admit {
        ticket: Ticket::seal(
            key,
            [n; Ticket::NONCE_LEN],
            connection,
            lifetime,
            listener,
            MINTED,
            hello,
        ),
    }
}

/// What an answer to a ticket says: the connections it fences, each by
/// the fence voucher that names it.
#[derive(Debug, PartialEq)]
enum Answer {
    Accepted {
        identity: IdentityId,
        fenced: Vec<ConnectionId>,
    },
    Busy,
}

/// Returns what `admitted` says, once each fence voucher it carries
/// verifies under the voucher key, all for one fencing hello.
fn seen(admitted: Result<Admitted, Refused>) -> Result<Answer, Refused> {
    let keys = WorkerKeys::new(voucher_key(), connection_key_root());
    Ok(match admitted? {
        Admitted::Accepted { identity, fences } => {
            for fence in &fences {
                assert!(keys.open_fence(fence).is_ok(), "{fence:?}");
                assert_eq!(fence.hello, fences[0].hello);
            }
            Answer::Accepted {
                identity,
                fenced: fences.iter().map(|fence| fence.connection).collect(),
            }
        }
        Admitted::Busy => Answer::Busy,
    })
}

/// Admits `admit` at `now`, a second after the tickets are minted.
fn admit(server: &mut Server<'_>, admit: &Admit, now: Timestamp) -> Result<Answer, Refused> {
    seen(server.admit_at(admit, now, Instant::from_nanos(MINTED + 1_000_000_000)))
}

/// Admits `admit` as [`admit`] does, and returns the identity it is accepted
/// as, failing the test if it is busy.
fn accepted(server: &mut Server<'_>, admit: &Admit, now: Timestamp) -> Result<IdentityId, Refused> {
    match self::admit(server, admit, now) {
        Ok(Answer::Accepted { identity, .. }) => Ok(identity),
        Ok(Answer::Busy) => panic!("the connection is busy"),
        Err(refused) => Err(refused),
    }
}

/// Returns the answer to a ticket accepted as `identity`'s, fencing
/// `fenced`.
fn fencing(identity: IdentityId, fenced: &[&Admit]) -> Answer {
    Answer::Accepted {
        identity,
        fenced: fenced.iter().map(|admit| admit.ticket.connection).collect(),
    }
}

fn close(server: &mut Server<'_>, admit: &Admit) {
    server.closed(Closed {
        connection: admit.ticket.connection,
    });
}

/// Admits `ticket` at `now` as [`admit`] does, and returns the reason the ACL
/// server logs for refusing it, failing the test if it admits it.
fn refusal(server: &mut Server<'_>, ticket: &Admit, now: Timestamp) -> String {
    let log = Log::start();
    let admitted = accepted(server, ticket, now);
    let logged = log.take();
    assert_eq!(admitted, Err(Refused), "{logged}");
    logged
}

#[test]
fn a_fresh_ticket_of_a_live_identity_is_admitted() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    assert_eq!(
        accepted(&mut server, &ticket(&hello(WRITER_KEY, now)), now),
        Ok(WRITER)
    );
}

#[test]
fn a_ticket_is_refused_for_a_key_that_cannot_use_this_listener() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let unknown = refusal(&mut server, &ticket(&hello(PublicKey([9; 32]), now)), now);
    assert!(unknown.contains("no identity has this key"), "{unknown}");
    let reader = refusal(&mut server, &ticket(&hello(READER_KEY, now)), now);
    assert!(
        reader.contains("holds none of the capabilities"),
        "{reader}"
    );
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let revoked = refusal(&mut server, &ticket(&hello(WRITER_KEY, now)), now);
    assert!(revoked.contains("the identity is revoked"), "{revoked}");
}

#[test]
fn a_ticket_of_a_hello_outside_the_freshness_window_is_stale() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(1000);
    for timestamp in [after_start(1000 - 121), after_start(1000 + 121)] {
        let stale = refusal(&mut server, &ticket(&hello(WRITER_KEY, timestamp)), now);
        assert!(stale.contains("outside the freshness window"), "{stale}");
    }
    let edge = ticket(&hello(WRITER_KEY, after_start(1000 + 120)));
    assert_eq!(accepted(&mut server, &edge, now), Ok(WRITER));
}

#[test]
fn a_ticket_that_does_not_open_under_the_ticket_key_is_refused() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let hello = hello(WRITER_KEY, now);
    let other = minted(&hello, Listener::Ingest, &other_ticket_key());
    let refused = refusal(&mut server, &other, now);
    assert!(refused.contains("does not open"), "{refused}");
    let mut altered = ticket(&hello);
    altered.ticket.connection.0[0] ^= 1;
    let refused = refusal(&mut server, &altered, now);
    assert!(refused.contains("does not open"), "{refused}");
    assert_eq!(accepted(&mut server, &ticket(&hello), now), Ok(WRITER));
}

#[test]
fn a_ticket_minted_longer_ago_than_a_handshake_may_take_is_refused() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let last = MINTED + u64::try_from(HANDSHAKE_TIMEOUT.as_nanos()).unwrap();
    let log = Log::start();
    let late = seen(server.admit_at(
        &ticket(&other_hello(WRITER_KEY, now, 1)),
        now,
        Instant::from_nanos(last + 1),
    ));
    let logged = log.take();
    assert_eq!(late, Err(Refused));
    assert!(logged.contains("minted longer ago"), "{logged}");
    let on_time = seen(server.admit_at(
        &ticket(&hello(WRITER_KEY, now)),
        now,
        Instant::from_nanos(last),
    ));
    assert_eq!(on_time, Ok(fencing(WRITER, &[])));
}

#[test]
fn a_ticket_for_another_listener_is_refused() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let query = minted(&hello(WRITER_KEY, now), Listener::Query, &ticket_key());
    let refused = refusal(&mut server, &query, now);
    assert!(refused.contains("another listener"), "{refused}");
}

#[test]
fn a_ticket_is_checked_in_order_opened_minted_recorded_listener_freshness_registry_replay() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(1000);
    let late =
        Instant::from_nanos(MINTED + u64::try_from(HANDSHAKE_TIMEOUT.as_nanos()).unwrap() + 1);
    let stale = hello(PublicKey([9; 32]), after_start(0));
    let other_key_late = minted(&stale, Listener::Query, &other_ticket_key());
    let log = Log::start();
    let _ = server.admit_at(&other_key_late, now, late);
    let logged = log.take();
    assert!(logged.contains("does not open"), "{logged}");
    let query_late = minted(&stale, Listener::Query, &ticket_key());
    let log = Log::start();
    let _ = server.admit_at(&query_late, now, late);
    let logged = log.take();
    assert!(logged.contains("minted longer ago"), "{logged}");
    let live = ticket(&hello(WRITER_KEY, now));
    assert_eq!(accepted(&mut server, &live, now), Ok(WRITER));
    let query_recorded = sealed(
        &stale,
        Listener::Query,
        &ticket_key(),
        live.ticket.connection,
    );
    let log = Log::start();
    let _ = server.admit_at(&query_recorded, now, late);
    let logged = log.take();
    assert!(logged.contains("minted longer ago"), "{logged}");
    let logged = refusal(&mut server, &query_recorded, now);
    assert!(logged.contains("recorded already"), "{logged}");
    let logged = refusal(&mut server, &query_late, now);
    assert!(logged.contains("another listener"), "{logged}");
    let logged = refusal(&mut server, &ticket(&stale), now);
    assert!(logged.contains("outside the freshness window"), "{logged}");

    let unknown = ticket(&hello(PublicKey([9; 32]), now));
    let logged = refusal(&mut server, &unknown, now);
    assert!(logged.contains("no identity has this key"), "{logged}");
    add(
        &mut registry,
        IdentityId([9; 16]),
        "late",
        PublicKey([9; 32]),
        None,
    );
    assert_eq!(
        accepted(&mut server, &unknown, now),
        Ok(IdentityId([9; 16]))
    );
    close(&mut server, &unknown);
    apply(
        &mut registry,
        Change::RevokeIdentity {
            id: IdentityId([9; 16]),
        },
    );
    let logged = refusal(&mut server, &unknown, now);
    assert!(logged.contains("the identity is revoked"), "{logged}");
}

#[test]
fn a_refusal_is_logged_with_its_reason_and_a_storage_error_as_an_error() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let logged = refusal(&mut server, &ticket(&hello(READER_KEY, now)), now);
    assert!(logged.contains("DEBUG"), "{logged}");
    assert!(logged.contains("method=\"admit\""), "{logged}");
    let mut unreadable = Unreadable;
    let mut failing = self::server(&mut unreadable, ingest());
    let logged = refusal(&mut failing, &ticket(&hello(WRITER_KEY, now)), now);
    assert!(logged.contains("ERROR"), "{logged}");
    assert!(logged.contains("cannot read the registry"), "{logged}");
}

#[test]
fn the_registry_is_read_before_any_check_of_a_ticket() {
    let mut unreadable = Unreadable;
    let mut server = server(&mut unreadable, ingest());
    let now = after_start(10);
    let unopened = minted(
        &hello(WRITER_KEY, now),
        Listener::Ingest,
        &other_ticket_key(),
    );
    let logged = refusal(&mut server, &unopened, now);
    assert!(logged.contains("cannot read the registry"), "{logged}");
}

#[test]
fn a_ticket_admitted_before_is_a_replay_whatever_the_order() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        capabilities: vec![Capability::Read, Capability::Search, Capability::Write],
        ..ingest()
    };
    let mut server = server(&mut reader, config);
    let now = after_start(60);
    let first = after_start(30);
    let once = hello(WRITER_KEY, first);
    assert_eq!(accepted(&mut server, &ticket(&once), now), Ok(WRITER));
    let again = ticket_for(&once, ConnectionId([1; 16]));
    let replayed = refusal(&mut server, &again, now);
    assert!(replayed.contains("recorded before"), "{replayed}");
    for admitted in [
        hello(WRITER_KEY, after_start(29)),
        other_hello(WRITER_KEY, first, 1),
        hello(READER_KEY, first),
    ] {
        assert!(
            admit(&mut server, &ticket(&admitted), now).is_ok(),
            "{admitted:?}"
        );
    }
    let replayed = refusal(
        &mut server,
        &ticket_for(&hello(WRITER_KEY, after_start(29)), ConnectionId([2; 16])),
        now,
    );
    assert!(replayed.contains("recorded before"), "{replayed}");
}

#[test]
fn a_ticket_refused_once_admits_nothing_when_presented_again() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let now = after_start(10);
    let revoked = ticket(&hello(WRITER_KEY, now));
    for _ in 0..2 {
        assert_eq!(admit(&mut server, &revoked, now), Err(Refused));
    }
}

#[test]
fn a_full_record_refuses_hellos_as_old_as_those_it_forgot() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        recorded: 2,
        ..ingest()
    };
    let mut server = server(&mut reader, config);
    let now = after_start(60);
    for second in [10, 20, 30] {
        let at = after_start(second);
        assert_eq!(
            accepted(&mut server, &ticket(&hello(WRITER_KEY, at)), now),
            Ok(WRITER)
        );
    }
    let forgotten = ticket(&other_hello(WRITER_KEY, after_start(10), 1));
    assert_eq!(admit(&mut server, &forgotten, now), Err(Refused));
    let between = ticket(&hello(WRITER_KEY, after_start(15)));
    assert_eq!(accepted(&mut server, &between, now), Ok(WRITER));
    let recorded = ticket_for(&hello(WRITER_KEY, after_start(20)), ConnectionId([1; 16]));
    assert_eq!(admit(&mut server, &recorded, now), Err(Refused));
}

#[test]
fn a_hello_forgotten_as_it_left_the_window_stays_refused_if_the_clock_steps_back() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let at = after_start(10);
    assert_eq!(
        accepted(&mut server, &ticket(&hello(WRITER_KEY, at)), at),
        Ok(WRITER)
    );
    let later = after_start(10 + 121);
    assert_eq!(
        accepted(&mut server, &ticket(&hello(WRITER_KEY, later)), later),
        Ok(WRITER)
    );
    assert_eq!(
        admit(
            &mut server,
            &ticket_for(&hello(WRITER_KEY, at), ConnectionId([1; 16])),
            after_start(20)
        ),
        Err(Refused)
    );
}

#[test]
fn a_hello_from_before_the_start_is_a_replay() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(1);
    for timestamp in [after_start(-1), started()] {
        let replayed = refusal(&mut server, &ticket(&hello(WRITER_KEY, timestamp)), now);
        assert!(replayed.contains("recorded before"), "{replayed}");
    }
}

#[test]
fn an_identity_admitted_through_a_previous_key_is_reported_once() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        capabilities: vec![Capability::Read, Capability::Write],
        ..ingest()
    };
    let mut server = server(&mut reader, config);
    let now = after_start(10);
    let to = |key, n, server| Hello {
        server,
        ..other_hello(key, now, n)
    };
    let log = Log::start();
    for (n, (key, to_server)) in [
        (WRITER_KEY, PRIMARY),
        (WRITER_KEY, PREVIOUS),
        (WRITER_KEY, PREVIOUS),
        (READER_KEY, PRIMARY),
        (READER_KEY, PREVIOUS),
    ]
    .into_iter()
    .enumerate()
    {
        let n = u8::try_from(n).unwrap() + 1;
        assert!(admit(&mut server, &ticket(&to(key, n, to_server)), now).is_ok());
    }
    let logged = log.take();
    let reports: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("an identity pins a previous key"))
        .collect();
    assert_eq!(reports.len(), 2, "{logged}");
    for (report, identity) in reports.iter().zip([WRITER, READER]) {
        assert!(report.contains(&format!("{identity:?}")), "{report}");
        assert!(report.contains(&hex::encode(PREVIOUS)), "{report}");
    }
}

/// The time on the shared clock the tests authorize at.
const AUTHORIZED: u64 = 1 << 41;

/// Admits a fresh hello of `key` at `listener`, and returns its connection.
fn connected(server: &mut Server<'_>, key: PublicKey, listener: Listener) -> ConnectionId {
    let hello = hello(key, after_start(10));
    let admit = minted(&hello, listener, &ticket_key());
    assert!(matches!(
        self::admit(server, &admit, after_start(60)),
        Ok(Answer::Accepted { .. })
    ));
    admit.ticket.connection
}

/// Returns a request of `method` and `id` on `connection`, its messages
/// hashing to `[id; 32]`, a search or a show naming [`TOPIC`].
fn request(connection: ConnectionId, method: Method, id: u8) -> Authorize {
    let topic = match method {
        Method::Search | Method::Show => Some(TOPIC),
        Method::Head | Method::Append | Method::List => None,
    };
    Authorize {
        connection,
        method,
        id: id.into(),
        hash: [id; 32],
        topic,
    }
}

/// Why the ACL server gives no voucher, a denial voucher once it names the
/// request and its tag is the one the voucher key gives.
#[derive(Debug, PartialEq)]
enum Unvouched {
    Denied,
    Unavailable,
    Refused,
}

fn authorize(server: &mut Server<'_>, request: &Authorize) -> Result<Vouched, Unvouched> {
    match server.authorize_at(request, Instant::from_nanos(AUTHORIZED)) {
        Ok(voucher) => Ok(vouched(voucher)),
        Err(Unauthorized::Denied(denial)) => {
            let expected = voucher_key().deny(
                request.connection,
                request.topic,
                request.method,
                request.id,
                request.hash,
            );
            assert_eq!(
                (
                    denial.connection,
                    denial.topic,
                    denial.method,
                    denial.id,
                    denial.hash,
                    denial.tag
                ),
                (
                    expected.connection,
                    expected.topic,
                    expected.method,
                    expected.id,
                    expected.hash,
                    expected.tag
                )
            );
            Err(Unvouched::Denied)
        }
        Err(Unauthorized::Unavailable) => Err(Unvouched::Unavailable),
        Err(Unauthorized::Refused) => Err(Unvouched::Refused),
    }
}

/// A voucher as its fields, to compare whole.
type Vouched = (Authorized, [u8; MAC_LEN]);

fn vouched(voucher: Voucher) -> Vouched {
    (voucher.authorized, voucher.tag)
}

/// Returns the voucher the ACL server issues for `request` as `identity`'s,
/// expiring at `expiry`.
fn voucher(request: &Authorize, identity: IdentityId, expiry: u64) -> Vouched {
    vouched(voucher_key().issue(Authorized {
        connection: request.connection,
        identity,
        topic: TOPIC,
        named: request.topic.is_some() && matches!(request.method, Method::Search | Method::Show),
        method: request.method,
        id: request.id,
        hash: request.hash,
        expiry,
    }))
}

/// A query server reading `reader`, its tickets and capabilities the query
/// listener's.
fn query_server(reader: &mut dyn RegistryRead) -> Server<'_> {
    let config = Config {
        capabilities: vec![Capability::Read, Capability::Search, Capability::List],
        ..ingest()
    };
    let tickets = Tickets {
        listener: Listener::Query,
        ..tickets()
    };
    Server::new(
        reader,
        config,
        tickets,
        vouchers(),
        roomy(),
        started(),
        &taipe_core::clock::SystemClock,
    )
}

#[test]
fn a_request_on_a_recorded_connection_gets_a_voucher_naming_its_identity_and_topic() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    let expiry = MINTED + LIFETIME + u64::try_from(DRAIN.as_nanos()).unwrap();
    for (method, id) in [(Method::Head, 1), (Method::Append, 2)] {
        let request = request(connection, method, id);
        assert_eq!(
            authorize(&mut server, &request),
            Ok(voucher(&request, WRITER, expiry))
        );
    }
}

#[test]
fn a_head_or_append_voucher_expires_the_drain_timeout_after_its_lifetime_ends() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let hello = hello(WRITER_KEY, after_start(10));
    let lifetime = 1_000_000_000;
    let admit = lasting(
        &hello,
        Listener::Ingest,
        &ticket_key(),
        connection_of(&hello),
        lifetime,
    );
    let admitted = server.admit_at(&admit, after_start(10), Instant::from_nanos(MINTED));
    assert!(matches!(admitted, Ok(Admitted::Accepted { .. })));
    let connection = admit.ticket.connection;
    let expiry = MINTED + lifetime + u64::try_from(DRAIN.as_nanos()).unwrap();
    for (method, id, at) in [(Method::Head, 1, MINTED), (Method::Append, 2, MINTED + 5)] {
        let request = request(connection, method, id);
        let given = server
            .authorize_at(&request, Instant::from_nanos(at))
            .unwrap();
        assert_eq!(vouched(given), voucher(&request, WRITER, expiry));
    }
}

/// Admits at `MINTED` a ticket of a fresh hello of `key` at `listener`,
/// lasting `lifetime`, and returns its connection.
fn connected_for(
    server: &mut Server<'_>,
    key: PublicKey,
    listener: Listener,
    lifetime: u64,
    sent: i64,
) -> ConnectionId {
    let hello = hello(key, after_start(sent));
    let admit = lasting(
        &hello,
        listener,
        &ticket_key(),
        connection_of(&hello),
        lifetime,
    );
    let admitted = server.admit_at(&admit, after_start(60), Instant::from_nanos(MINTED));
    assert!(
        matches!(admitted, Ok(Admitted::Accepted { .. })),
        "{admitted:?}"
    );
    admit.ticket.connection
}

#[test]
fn a_request_once_its_connections_lifetime_has_ended_is_refused() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let lifetime_end = MINTED + 1_000_000_000;
    let connection = connected_for(&mut server, WRITER_KEY, Listener::Ingest, 1_000_000_000, 10);
    let before = request(connection, Method::Append, 1);
    assert!(
        server
            .authorize_at(&before, Instant::from_nanos(lifetime_end - 1))
            .is_ok()
    );
    let past = request(connection, Method::Append, 2);
    let log = Log::start();
    let refused = server.authorize_at(&past, Instant::from_nanos(lifetime_end));
    let logged = log.take();
    assert!(matches!(refused, Err(Unauthorized::Refused)), "{refused:?}");
    assert!(logged.contains("not recorded"), "{logged}");
}

#[test]
fn an_admit_once_a_connections_lifetime_has_ended_no_longer_counts_or_fences_it() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    let lifetime_end = MINTED + 1_000_000_000;
    let ended = connected_for(&mut server, WRITER_KEY, Listener::Ingest, 1_000_000_000, 10);
    let newer = hello(WRITER_KEY, after_start(20));
    let admit = sealed(
        &newer,
        Listener::Ingest,
        &ticket_key(),
        connection_of(&newer),
    );
    assert_eq!(
        seen(server.admit_at(
            &admit,
            after_start(60),
            Instant::from_nanos(lifetime_end - 1)
        )),
        Ok(Answer::Accepted {
            identity: WRITER,
            fenced: vec![ended]
        })
    );
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    connected_for(&mut server, WRITER_KEY, Listener::Ingest, 1_000_000_000, 10);
    assert_eq!(
        seen(server.admit_at(&admit, after_start(60), Instant::from_nanos(lifetime_end))),
        Ok(Answer::Accepted {
            identity: WRITER,
            fenced: Vec::new()
        })
    );
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    connected_for(&mut server, WRITER_KEY, Listener::Ingest, 1_000_000_000, 10);
    let other = |n| {
        let hello = other_hello(OTHER_WRITER_KEY, after_start(20), n);
        sealed(
            &hello,
            Listener::Ingest,
            &ticket_key(),
            connection_of(&hello),
        )
    };
    assert_eq!(
        seen(server.admit_at(
            &other(1),
            after_start(60),
            Instant::from_nanos(lifetime_end - 1)
        )),
        Ok(Answer::Busy)
    );
    assert_eq!(
        seen(server.admit_at(
            &other(2),
            after_start(60),
            Instant::from_nanos(lifetime_end)
        )),
        Ok(Answer::Accepted {
            identity: OTHER_WRITER,
            fenced: Vec::new()
        })
    );
}

#[test]
fn a_ticket_whose_connection_has_ended_is_refused_after_the_mint_check_and_before_the_table() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let lifetime = 1_000_000_000;
    let lifetime_end = MINTED + lifetime;
    let now = after_start(10);
    let live = connected_for(&mut server, WRITER_KEY, Listener::Ingest, LIFETIME, 5);
    let ended = lasting(
        &other_hello(WRITER_KEY, now, 1),
        Listener::Ingest,
        &ticket_key(),
        live,
        lifetime,
    );
    let log = Log::start();
    let refused = seen(server.admit_at(&ended, now, Instant::from_nanos(lifetime_end)));
    let logged = log.take();
    assert_eq!(refused, Err(Refused));
    assert!(logged.contains("past the end of its lifetime"), "{logged}");
    let late =
        Instant::from_nanos(MINTED + u64::try_from(HANDSHAKE_TIMEOUT.as_nanos()).unwrap() + 1);
    let log = Log::start();
    let _ = server.admit_at(&ended, now, late);
    let logged = log.take();
    assert!(logged.contains("minted longer ago"), "{logged}");
    let fresh = other_hello(WRITER_KEY, now, 2);
    let on_time = lasting(
        &fresh,
        Listener::Ingest,
        &ticket_key(),
        connection_of(&fresh),
        lifetime,
    );
    assert_eq!(
        seen(server.admit_at(&on_time, now, Instant::from_nanos(lifetime_end - 1))),
        Ok(Answer::Accepted {
            identity: WRITER,
            fenced: vec![live]
        })
    );
}

#[test]
fn a_query_voucher_expires_its_budget_after_it_is_issued() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    for (method, id, lifetime) in [
        (Method::Search, 1, SEARCH_VOUCHER),
        (Method::Show, 2, SHOW_VOUCHER),
    ] {
        let request = request(connection, method, id);
        let expiry = AUTHORIZED + u64::try_from(lifetime.as_nanos()).unwrap();
        assert_eq!(
            authorize(&mut server, &request),
            Ok(voucher(&request, READER, expiry))
        );
    }
}

#[test]
fn a_method_of_another_listener_is_refused_and_its_id_consumed() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    for (method, id) in [(Method::Search, 1), (Method::Show, 2)] {
        let log = Log::start();
        let refused = authorize(&mut server, &request(connection, method, id));
        let logged = log.take();
        assert_eq!(refused, Err(Unvouched::Refused));
        assert!(logged.contains("another listener's"), "{logged}");
    }
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 2)),
        Err(Unvouched::Refused)
    );

    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    for (method, id) in [(Method::Head, 1), (Method::Append, 2)] {
        assert_eq!(
            authorize(&mut server, &request(connection, method, id)),
            Err(Unvouched::Refused)
        );
    }
}

#[test]
fn a_capability_the_identity_lacks_is_denied() {
    let mut registry = registry();
    let searcher = PublicKey([20; 32]);
    add(
        &mut registry,
        IdentityId([20; 16]),
        "searcher",
        searcher,
        Some(Capabilities::SEARCH),
    );
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, searcher, Listener::Query);
    assert!(authorize(&mut server, &request(connection, Method::Search, 1)).is_ok());
    let log = Log::start();
    let denied = authorize(&mut server, &request(connection, Method::Show, 2));
    let logged = log.take();
    assert_eq!(denied, Err(Unvouched::Denied));
    assert!(logged.contains("lacks"), "{logged}");
}

#[test]
fn a_query_on_a_topic_not_its_identitys_is_denied_alike_whether_the_topic_exists_or_not() {
    let other = TopicId([2; 16]);
    let deleted = TopicId([3; 16]);
    let mut registry = registry();
    for (id, name) in [(other, "other"), (deleted, "deleted")] {
        apply(
            &mut registry,
            Change::CreateTopic {
                id,
                name: name.into(),
            },
        );
    }
    apply(&mut registry, Change::DeleteTopic { id: deleted });
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    let mut id = 0;
    for method in [Method::Search, Method::Show] {
        for named in [other, deleted, TopicId([4; 16])] {
            id += 1;
            let request = Authorize {
                topic: Some(named),
                ..request(connection, method, id)
            };
            let log = Log::start();
            let denied = authorize(&mut server, &request);
            let logged = log.take();
            assert_eq!(denied, Err(Unvouched::Denied), "{method:?} {named:?}");
            assert!(
                logged.contains("the identity may not use the topic named"),
                "{logged}"
            );
        }
        id += 1;
        let request = request(connection, method, id);
        assert_eq!(
            authorize(&mut server, &request),
            Ok(voucher(&request, READER, vouched_until(method)))
        );
    }
}

/// Returns when a query voucher of `method` issued at [`AUTHORIZED`]
/// expires.
fn vouched_until(method: Method) -> u64 {
    let budget = match method {
        Method::Search => SEARCH_VOUCHER,
        _ => SHOW_VOUCHER,
    };
    AUTHORIZED + u64::try_from(budget.as_nanos()).unwrap()
}

#[test]
fn a_query_naming_no_topic_runs_on_the_only_allowed_topic_once_the_registry_is_read() {
    let registry = registry();
    let mut reader = registry.reader();
    let failing = Cell::new(false);
    let mut failing_reader = Failing {
        registry: &mut reader,
        failing: &failing,
    };
    let mut server = query_server(&mut failing_reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    let unnamed = |method, id| Authorize {
        topic: None,
        ..request(connection, method, id)
    };
    for (method, id) in [(Method::Search, 1), (Method::Show, 2)] {
        let request = unnamed(method, id);
        let vouched = authorize(&mut server, &request);
        assert_eq!(
            vouched,
            Ok(voucher(&request, READER, vouched_until(method)))
        );
        assert!(vouched.is_ok_and(|(authorized, _)| !authorized.named));
    }
    failing.set(true);
    assert_eq!(
        authorize(&mut server, &unnamed(Method::Search, 3)),
        Err(Unvouched::Unavailable)
    );
}

/// Adds `topic`, live, and gives `READER` an allowance of it.
fn allow_reader(registry: &mut MemoryRegistry, topic: TopicId) {
    apply(
        registry,
        Change::CreateTopic {
            id: topic,
            name: format!("topic {}", topic.0[0]),
        },
    );
    apply(
        registry,
        Change::Allow {
            id: READER,
            allowance: Some((topic, Capabilities::ALL)),
        },
    );
}

#[test]
fn a_query_naming_no_topic_of_an_identity_allowed_none_or_several_gets_a_denial_naming_none() {
    let mut registry = registry();
    let lister = PublicKey([21; 32]);
    apply(
        &mut registry,
        Change::AddIdentity {
            id: IdentityId([21; 16]),
            name: "lister".into(),
            key: lister,
            write_topic: None,
            allowances: BTreeMap::new(),
            list: true,
        },
    );
    allow_reader(&mut registry, TopicId([2; 16]));
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    for key in [lister, READER_KEY] {
        let connection = connected(&mut server, key, Listener::Query);
        for (method, id) in [(Method::Search, 1), (Method::Show, 2)] {
            let request = Authorize {
                topic: None,
                ..request(connection, method, id)
            };
            let log = Log::start();
            let denied = authorize(&mut server, &request);
            let logged = log.take();
            assert_eq!(denied, Err(Unvouched::Denied), "{key:?} {method:?}");
            assert!(
                logged.contains("the identity may not use the topic named"),
                "{logged}"
            );
        }
    }
}

#[test]
fn a_topic_named_for_a_write_is_left_out_of_its_voucher_and_named_in_its_denial() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    let named = |id| Authorize {
        topic: Some(TopicId([2; 16])),
        ..request(connection, Method::Append, id)
    };
    let Ok((authorized, _)) = authorize(&mut server, &named(1)) else {
        panic!("not vouched for");
    };
    assert_eq!(authorized.topic, TOPIC);
    assert!(!authorized.named);
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    assert_eq!(authorize(&mut server, &named(2)), Err(Unvouched::Denied));
}

#[test]
fn a_change_to_the_registry_applies_to_the_next_request() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    assert!(authorize(&mut server, &request(connection, Method::Append, 1)).is_ok());
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 2)),
        Err(Unvouched::Denied)
    );
}

#[test]
fn writes_are_unavailable_while_the_topic_is_being_archived_and_their_ids_consumed() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    registry
        .begin(Operation::Archiving {
            id: OperationId([1; 16]),
            topic: TOPIC,
        })
        .unwrap();
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 1)),
        Err(Unvouched::Unavailable)
    );
    registry.end_operation().unwrap();
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 1)),
        Err(Unvouched::Refused)
    );
    assert!(authorize(&mut server, &request(connection, Method::Append, 2)).is_ok());
}

/// A registry that fails to be read once `failing` is set.
struct Failing<'a> {
    registry: &'a mut dyn RegistryRead,
    failing: &'a Cell<bool>,
}

impl RegistryRead for Failing<'_> {
    fn refresh(&mut self) -> Result<Option<taipe_core::registry::Registry>, StorageError> {
        if self.failing.get() {
            return Err(StorageError::new("unreadable"));
        }
        self.registry.refresh()
    }
}

#[test]
fn a_request_the_registry_cannot_be_read_for_is_unavailable_and_reported_as_an_error() {
    let registry = registry();
    let mut reader = registry.reader();
    let failing = Cell::new(false);
    let mut failing_reader = Failing {
        registry: &mut reader,
        failing: &failing,
    };
    let mut server = server(&mut failing_reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    failing.set(true);
    let log = Log::start();
    let unavailable = authorize(&mut server, &request(connection, Method::Append, 1));
    let logged = log.take();
    assert_eq!(unavailable, Err(Unvouched::Unavailable));
    assert!(logged.contains("ERROR"), "{logged}");
    failing.set(false);
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 1)),
        Err(Unvouched::Refused)
    );
}

#[test]
fn a_registry_that_cannot_be_read_admits_nothing() {
    let mut reader = Unreadable;
    let mut server = server(&mut reader, ingest());
    let now = after_start(1);
    assert_eq!(
        admit(&mut server, &ticket(&hello(WRITER_KEY, now)), now),
        Err(Refused)
    );
}

#[test]
fn ids_must_increase_on_a_connection_with_gaps_allowed() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    let other = connected(&mut server, OTHER_WRITER_KEY, Listener::Ingest);
    assert!(authorize(&mut server, &request(connection, Method::Head, 5)).is_ok());
    for id in [5, 3] {
        let log = Log::start();
        let refused = authorize(&mut server, &request(connection, Method::Append, id));
        let logged = log.take();
        assert_eq!(refused, Err(Unvouched::Refused));
        assert!(logged.contains("does not follow request 5"), "{logged}");
    }
    assert!(authorize(&mut server, &request(other, Method::Head, 3)).is_ok());
    assert!(authorize(&mut server, &request(connection, Method::Append, 9)).is_ok());
}

#[test]
fn a_connection_not_recorded_closed_or_fenced_gets_no_voucher() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let log = Log::start();
    let refused = authorize(
        &mut server,
        &request(ConnectionId([9; 16]), Method::Head, 1),
    );
    let logged = log.take();
    assert_eq!(refused, Err(Unvouched::Refused));
    assert!(logged.contains("not recorded"), "{logged}");

    let closed = connected(&mut server, WRITER_KEY, Listener::Ingest);
    server.closed(Closed { connection: closed });
    assert_eq!(
        authorize(&mut server, &request(closed, Method::Head, 1)),
        Err(Unvouched::Refused)
    );

    let older = ticket(&other_hello(OTHER_WRITER_KEY, after_start(10), 1));
    assert_eq!(
        admit(&mut server, &older, after_start(60)),
        Ok(fencing(OTHER_WRITER, &[]))
    );
    let newer = ticket(&other_hello(OTHER_WRITER_KEY, after_start(20), 2));
    assert_eq!(
        admit(&mut server, &newer, after_start(60)),
        Ok(fencing(OTHER_WRITER, &[&older]))
    );
    assert_eq!(
        authorize(
            &mut server,
            &request(older.ticket.connection, Method::Head, 1)
        ),
        Err(Unvouched::Refused)
    );
    assert!(
        authorize(
            &mut server,
            &request(newer.ticket.connection, Method::Head, 1)
        )
        .is_ok()
    );
}

#[test]
fn a_request_through_the_service_gets_a_voucher_expiring_from_the_clock_of_the_moment() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    let before = SystemClock.now().as_nanos();
    let voucher = server
        .authorize(request(connection, Method::Show, 1))
        .unwrap();
    let after = SystemClock.now().as_nanos();
    let lifetime = u64::try_from(SHOW_VOUCHER.as_nanos()).unwrap();
    assert!((before + lifetime..=after + lifetime).contains(&voucher.authorized.expiry));
}

#[test]
fn an_admit_through_the_service_uses_the_clocks_of_the_moment() {
    let registry = registry();
    let mut reader = registry.reader();
    let now = Timestamp::now();
    let mut server = Server::new(
        &mut reader,
        ingest(),
        tickets(),
        vouchers(),
        roomy(),
        now - SignedDuration::from_secs(60),
        &taipe_core::clock::SystemClock,
    );
    let minted = Admit {
        ticket: Ticket::seal(
            &ticket_key(),
            [1; Ticket::NONCE_LEN],
            ConnectionId([1; 16]),
            LIFETIME,
            Listener::Ingest,
            SystemClock.now().as_nanos(),
            &hello(WRITER_KEY, now),
        ),
    };
    assert_eq!(seen(server.admit(minted.clone())), Ok(fencing(WRITER, &[])));
    let old = Admit {
        ticket: Ticket::seal(
            &ticket_key(),
            [2; Ticket::NONCE_LEN],
            ConnectionId([2; 16]),
            LIFETIME,
            Listener::Ingest,
            0,
            &other_hello(WRITER_KEY, now, 2),
        ),
    };
    assert_eq!(seen(server.admit(old)), Err(Refused));
}

#[test]
fn a_ticket_whose_connection_is_recorded_is_refused_until_it_closes() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    let first = ticket(&hello(WRITER_KEY, now));
    assert_eq!(accepted(&mut server, &first, now), Ok(WRITER));
    let other = ticket_for(&hello(OTHER_WRITER_KEY, now), first.ticket.connection);
    let logged = refusal(&mut server, &other, now);
    assert!(logged.contains("recorded already"), "{logged}");
    close(&mut server, &first);
    let logged = refusal(&mut server, &first, now);
    assert!(logged.contains("recorded before"), "{logged}");
    assert_eq!(accepted(&mut server, &other, now), Ok(OTHER_WRITER));
}

#[test]
fn a_busy_hello_is_recorded_but_its_connection_is_not() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    let now = after_start(10);
    let first = ticket(&hello(WRITER_KEY, now));
    assert_eq!(accepted(&mut server, &first, now), Ok(WRITER));
    let busy = hello(OTHER_WRITER_KEY, now);
    assert_eq!(admit(&mut server, &ticket(&busy), now), Ok(Answer::Busy));
    let again = ticket_for(&busy, ConnectionId([1; 16]));
    let logged = refusal(&mut server, &again, now);
    assert!(logged.contains("recorded before"), "{logged}");

    close(&mut server, &first);
    let reusing = ticket_for(
        &hello(OTHER_WRITER_KEY, after_start(11)),
        connection_of(&busy),
    );
    assert_eq!(accepted(&mut server, &reusing, now), Ok(OTHER_WRITER));
}

#[test]
fn the_cap_in_all_counts_neither_closed_nor_fenced_connections_nor_those_a_hello_fences() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(2, 2));
    let now = after_start(60);
    let older = ticket(&hello(WRITER_KEY, after_start(10)));
    let newer = ticket(&hello(WRITER_KEY, after_start(20)));
    assert_eq!(admit(&mut server, &older, now), Ok(fencing(WRITER, &[])));
    assert_eq!(
        admit(&mut server, &newer, now),
        Ok(fencing(WRITER, &[&older]))
    );
    let other = ticket(&hello(OTHER_WRITER_KEY, after_start(10)));
    let other_newer = ticket(&hello(OTHER_WRITER_KEY, after_start(20)));
    assert_eq!(
        admit(&mut server, &other, now),
        Ok(fencing(OTHER_WRITER, &[]))
    );
    assert_eq!(
        admit(&mut server, &other_newer, now),
        Ok(fencing(OTHER_WRITER, &[&other]))
    );
    let third = ticket(&hello(THIRD_WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &third, now), Ok(Answer::Busy));
    close(&mut server, &newer);
    let third_again = ticket(&hello(THIRD_WRITER_KEY, after_start(11)));
    assert_eq!(
        admit(&mut server, &third_again, now),
        Ok(fencing(THIRD_WRITER, &[]))
    );
}

#[test]
fn a_reconnecting_collector_is_admitted_at_a_cap_of_one() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    let now = after_start(60);
    let mut previous: Option<Admit> = None;
    for second in [10, 20, 30] {
        let next = ticket(&hello(WRITER_KEY, after_start(second)));
        let fenced: Vec<&Admit> = previous.iter().collect();
        assert_eq!(admit(&mut server, &next, now), Ok(fencing(WRITER, &fenced)));
        previous = Some(next);
    }
}

#[test]
fn an_older_hello_after_a_newer_connection_is_busy_and_fences_nothing() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(4, 1));
    let now = after_start(60);
    let newer = ticket(&hello(WRITER_KEY, after_start(20)));
    assert_eq!(admit(&mut server, &newer, now), Ok(fencing(WRITER, &[])));
    let withheld = ticket(&hello(WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &withheld, now), Ok(Answer::Busy));
    let newest = ticket(&hello(WRITER_KEY, after_start(30)));
    assert_eq!(
        admit(&mut server, &newest, now),
        Ok(fencing(WRITER, &[&newer]))
    );
}

#[test]
fn the_cap_for_an_identity_counts_its_connections_alone() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(4, 2));
    let now = after_start(60);
    let at = after_start(10);
    let first = ticket(&other_hello(WRITER_KEY, at, 1));
    assert_eq!(admit(&mut server, &first, now), Ok(fencing(WRITER, &[])));
    let second = ticket(&other_hello(WRITER_KEY, at, 2));
    assert_eq!(admit(&mut server, &second, now), Ok(fencing(WRITER, &[])));
    let other = ticket(&hello(OTHER_WRITER_KEY, at));
    assert_eq!(
        admit(&mut server, &other, now),
        Ok(fencing(OTHER_WRITER, &[]))
    );
    let third = ticket(&other_hello(WRITER_KEY, at, 3));
    assert_eq!(admit(&mut server, &third, now), Ok(Answer::Busy));
    close(&mut server, &first);
    let fourth = ticket(&other_hello(WRITER_KEY, at, 4));
    assert_eq!(admit(&mut server, &fourth, now), Ok(fencing(WRITER, &[])));
}

#[test]
fn hellos_of_one_timestamp_do_not_fence_each_other() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(60);
    let at = after_start(10);
    for n in 1..=2 {
        let admit = ticket(&other_hello(WRITER_KEY, at, n));
        assert_eq!(
            self::admit(&mut server, &admit, now),
            Ok(fencing(WRITER, &[]))
        );
    }
}

#[test]
fn query_connections_are_never_fenced() {
    let registry = registry();
    let mut reader = registry.reader();
    let config = Config {
        capabilities: vec![Capability::Read, Capability::Search, Capability::List],
        ..ingest()
    };
    let tickets = Tickets {
        listener: Listener::Query,
        ..tickets()
    };
    let mut server = Server::new(
        &mut reader,
        config,
        tickets,
        vouchers(),
        roomy(),
        started(),
        &taipe_core::clock::SystemClock,
    );
    let now = after_start(60);
    for second in [10, 20] {
        let hello = hello(READER_KEY, after_start(second));
        let admit = minted(&hello, Listener::Query, &ticket_key());
        assert_eq!(
            self::admit(&mut server, &admit, now),
            Ok(fencing(READER, &[]))
        );
    }
}

#[test]
fn closing_a_connection_not_recorded_changes_nothing() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    let now = after_start(60);
    let first = ticket(&hello(WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &first, now), Ok(fencing(WRITER, &[])));
    server.closed(Closed {
        connection: ConnectionId([1; 16]),
    });
    let other = ticket(&hello(OTHER_WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &other, now), Ok(Answer::Busy));
}

#[test]
fn a_busy_hello_is_not_reported_as_pinning_a_previous_key() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(1, 1));
    let now = after_start(60);
    let first = ticket(&hello(WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &first, now), Ok(fencing(WRITER, &[])));
    let to_previous = Hello {
        server: PREVIOUS,
        ..hello(OTHER_WRITER_KEY, after_start(10))
    };
    let log = Log::start();
    let busy = admit(&mut server, &ticket(&to_previous), now);
    let logged = log.take();
    assert_eq!(busy, Ok(Answer::Busy));
    assert!(!logged.contains("previous key"), "{logged}");
}

#[test]
fn a_withheld_older_hello_under_a_cap_above_one_fences_nothing() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = capped(&mut reader, ingest(), caps(4, 2));
    let now = after_start(60);
    let newer = ticket(&hello(WRITER_KEY, after_start(20)));
    assert_eq!(admit(&mut server, &newer, now), Ok(fencing(WRITER, &[])));
    let withheld = ticket(&hello(WRITER_KEY, after_start(10)));
    assert_eq!(admit(&mut server, &withheld, now), Ok(fencing(WRITER, &[])));
    let newest = ticket(&hello(WRITER_KEY, after_start(30)));
    assert_eq!(
        admit(&mut server, &newest, now),
        Ok(fencing(WRITER, &[&newer, &withheld]))
    );
}

/// One step of a sequence the connection table is driven through.
#[derive(Clone, Debug)]
enum Step {
    /// A hello from the writer of this index, sent this many seconds after
    /// the start.
    Admit(usize, u8),
    /// `Closed` for the connection this many admissions back.
    Close(usize),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        (0..3_usize, 0..20_u8).prop_map(|(writer, second)| Step::Admit(writer, second)),
        (0..8_usize).prop_map(Step::Close),
    ]
}

proptest! {
    #[test]
    fn the_connection_table_keeps_its_caps_and_fences_exactly_the_connections_of_older_hellos(
        connections in 1..5_usize,
        per_identity in 1..4_usize,
        steps in proptest::collection::vec(step(), 1..48),
    ) {
        let registry = registry();
        let mut reader = registry.reader();
        let mut server = capped(&mut reader, ingest(), caps(connections, per_identity));
        let now = after_start(60);
        let writers = [
            (WRITER, WRITER_KEY),
            (OTHER_WRITER, OTHER_WRITER_KEY),
            (THIRD_WRITER, THIRD_WRITER_KEY),
        ];
        let mut recorded: HashMap<ConnectionId, (IdentityId, Timestamp)> = HashMap::new();
        let mut admitted: Vec<ConnectionId> = Vec::new();
        for (n, step) in steps.into_iter().enumerate() {
            match step {
                Step::Admit(writer, second) => {
                    let (identity, key) = writers[writer];
                    let at = after_start(10 + i64::from(second));
                    let hello = other_hello(key, at, u8::try_from(n).unwrap());
                    let ticket = ticket(&hello);
                    let mut older: Vec<ConnectionId> = recorded
                        .iter()
                        .filter(|&(_, &(of, sent))| of == identity && sent < at)
                        .map(|(&connection, _)| connection)
                        .collect();
                    older.sort_unstable_by_key(|connection| connection.0);
                    let of_identity = recorded.values().filter(|&&(of, _)| of == identity).count();
                    let busy = recorded.len() - older.len() >= connections
                        || of_identity - older.len() >= per_identity;
                    match admit(&mut server, &ticket, now) {
                        Ok(Answer::Busy) => {
                            prop_assert!(busy);
                            prop_assert!(older.is_empty());
                        }
                        Ok(Answer::Accepted { identity: of, mut fenced }) => {
                            prop_assert!(!busy);
                            prop_assert_eq!(of, identity);
                            fenced.sort_unstable_by_key(|connection| connection.0);
                            prop_assert_eq!(&fenced, &older);
                            for fenced in fenced {
                                recorded.remove(&fenced);
                            }
                            recorded.insert(ticket.ticket.connection, (identity, at));
                            admitted.push(ticket.ticket.connection);
                        }
                        Err(Refused) => prop_assert!(false, "a fresh hello is refused"),
                    }
                }
                Step::Close(back) => {
                    if let Some(&connection) = admitted.iter().rev().nth(back) {
                        server.closed(Closed { connection });
                        recorded.remove(&connection);
                    }
                }
            }
            prop_assert!(recorded.len() <= connections);
            for (identity, _) in writers {
                let of_identity = recorded.values().filter(|&&(of, _)| of == identity).count();
                prop_assert!(of_identity <= per_identity);
            }
        }
    }
}

#[test]
fn an_answer_takes_39_bytes_besides_58_for_each_fence_voucher() {
    assert_eq!(Admitted::most_fenced(39 + 58 - 1), 0);
    assert_eq!(Admitted::most_fenced(39 + 58), 1);
    assert_eq!(Admitted::most_fenced(39 + 2 * 58 - 1), 1);
    assert_eq!(Admitted::most_fenced(39 + 2 * 58), 2);
}

#[test]
fn an_answer_fencing_as_many_connections_as_a_frame_holds_fits_it() {
    for frame in [80, 4_800, 67_586] {
        let fenced = Admitted::most_fenced(frame);
        let fenced: Vec<ConnectionId> = (0..fenced)
            .map(|n| {
                let mut id = [0xff; ConnectionId::LEN];
                id[..8].copy_from_slice(&u64::try_from(n).unwrap().to_le_bytes());
                ConnectionId(id)
            })
            .collect();
        let answer = Admitted::Accepted {
            identity: WRITER,
            fences: fenced
                .iter()
                .map(|&connection| voucher_key().fence(connection, u64::MAX))
                .collect(),
        };
        let (ours, mut theirs) = std::os::unix::net::UnixStream::pair().unwrap();
        let answered = answer.clone();
        let server = std::thread::spawn(move || {
            taipe_ipc::serve::<Acl>(
                &mut theirs,
                None,
                INCARNATION,
                frame,
                &taipe_core::clock::SystemClock,
                |request, reply| {
                    let Request::Admit(admit) = request else {
                        panic!("only admits are sent");
                    };
                    reply.answer(admit, |_| Ok(answered.clone()))
                },
            )
        });
        let ticket = Ticket {
            sealed: Vec::new(),
            ..ticket(&hello(WRITER_KEY, after_start(10))).ticket
        };
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let stream = compio::net::UnixStream::from_std(ours).unwrap();
            let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, frame)
                .await
                .unwrap();
            let driver = compio::runtime::spawn(driver);
            assert_eq!(
                seen(client.call(Admit { ticket }).await.unwrap()),
                Ok(Answer::Accepted {
                    identity: WRITER,
                    fenced
                })
            );
            drop(client);
            driver.await.unwrap().unwrap();
        });
        server.join().unwrap().unwrap();
    }
}

#[test]
fn a_denied_request_gets_a_denial_voucher_its_worker_opens_with_the_request_its_client_sent() {
    use taipe_wire::auth::Forwarded;
    use taipe_wire::ingest::{self as wire, Budget, IngestClient, IngestServer};

    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let root = connection_key_root();
    let limits = wire::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 1,
    };
    let mut client = IngestClient::new(limits, root.keys(connection));
    client.head(b"a.jsonl").unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut front = IngestServer::new(
        limits,
        Budget::new(
            u64::MAX,
            Duration::from_secs(1),
            std::rc::Rc::new(taipe_wire::OsRandom),
        ),
    );
    front.push(&bytes);
    let request = front
        .next_request(taipe_core::clock::SystemClock.now())
        .unwrap()
        .unwrap();
    let sent = request.sent().clone();
    let authorize = Authorize {
        connection,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        topic: None,
    };
    let Err(Unauthorized::Denied(denial)) =
        server.authorize_at(&authorize, Instant::from_nanos(AUTHORIZED))
    else {
        panic!("the request is not denied");
    };
    assert_eq!(
        (
            denial.connection,
            denial.topic,
            denial.method,
            denial.id,
            denial.hash
        ),
        (connection, None, Method::Head, sent.id, sent.hash)
    );
    let keys = WorkerKeys::new(voucher_key(), root);
    let denied = Forwarded::new(denial, sent);
    assert!(wire::open_denied(&keys, &denied, limits.line_ceiling).is_ok());
}

/// Returns the search or show of `method` and `id` with the topic field
/// `topic` as its client on `connection` sends it, with its genuine `Mac`,
/// and the `Authorize` its front asks with.
fn client_query(
    connection: ConnectionId,
    method: Method,
    id: u64,
    topic: &[u8],
) -> (taipe_wire::auth::Sent, Authorize) {
    let body = match method {
        Method::Search => query_request::Body::Search(v1::SearchRequest::default()),
        Method::Show => query_request::Body::Show(v1::ShowRequest {
            entry: "zyx".to_owned(),
            ..v1::ShowRequest::default()
        }),
        Method::Head | Method::Append | Method::List => unreachable!("not a search or a show"),
    };
    let message = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id,
            topic: Bytes::copy_from_slice(topic),
            body: Some(body),
        })),
    };
    let mut bytes = Vec::new();
    write_message(&mut bytes, &message).unwrap();
    write_message(
        &mut bytes,
        &QueryClientMessage {
            body: Some(query_client_message::Body::Mac(v1::Mac {
                tag: Bytes::from_static(&[0; 32]),
            })),
        },
    )
    .unwrap();
    let mut front = QueryServer::new(wire::Limits { max_in_flight: 1 });
    front.push(&bytes);
    let request = front.next_request().unwrap().unwrap();
    let sent = request.sent().clone();
    let sent = taipe_wire::auth::Sent {
        mac: connection_key_root()
            .request_key(connection)
            .mac(method, id, &sent.hash),
        ..sent
    };
    let authorize = Authorize {
        connection,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        topic: request.topic(),
    };
    (sent, authorize)
}

/// What the query worker answers the search or show of `method` and `id`
/// with the topic field `topic` that a client on `connection` sent, once
/// `server` authorized it: the answer and the message it is sent as, or
/// `None` if the worker runs it.
fn worker_answer(
    server: &mut Server<'_>,
    connection: ConnectionId,
    method: Method,
    id: u64,
    topic: &[u8],
) -> Option<(wire::Answer, Vec<u8>)> {
    use taipe_wire::auth::Forwarded;

    let keys = WorkerKeys::new(voucher_key(), connection_key_root());
    let (sent, authorize) = client_query(connection, method, id, topic);
    let hash = sent.hash;
    let answer = match server.authorize_at(&authorize, Instant::from_nanos(AUTHORIZED)) {
        Ok(voucher) => {
            let forwarded = Forwarded::new(voucher, sent);
            let opened = match method {
                Method::Search => {
                    wire::open_search(&keys, &forwarded, AUTHORIZED).map(|args| args.map(drop))
                }
                _ => wire::open_show(&keys, &forwarded, AUTHORIZED).map(|args| args.map(drop)),
            };
            wire::Answer::Invalid(opened.unwrap().err()?)
        }
        Err(Unauthorized::Denied(denial)) => {
            wire::open_denied(&keys, &Forwarded::new(denial, sent)).unwrap()
        }
        Err(other) => panic!("neither vouched nor denied: {other:?}"),
    };
    let message = answer
        .clone()
        .authenticate(&connection_key_root().response_key(connection), id, &hash)
        .unwrap()
        .message()
        .to_vec();
    Some((answer, message))
}

#[test]
fn a_query_its_client_sent_is_answered_denied_or_invalid_by_its_worker_by_the_topic_it_names() {
    let mut registry = registry();
    allow_reader(&mut registry, TopicId([2; 16]));
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    let answers: Vec<_> = [(1, &[4; 16][..]), (2, &[]), (3, &[4; 3])]
        .into_iter()
        .map(|(id, topic)| {
            worker_answer(&mut server, connection, Method::Show, id, topic)
                .map(|(answer, _)| answer)
        })
        .collect();
    assert_eq!(
        answers,
        [
            Some(wire::Answer::Denied),
            Some(wire::Answer::Denied),
            Some(wire::Answer::Invalid(
                "the topic id is 3 bytes, not 16 or none".to_owned()
            )),
        ]
    );
}

#[test]
fn a_topic_field_neither_empty_nor_16_bytes_is_invalid_also_from_an_identity_with_one_topic() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    for (method, id) in [(Method::Search, 1), (Method::Show, 2)] {
        assert_eq!(
            worker_answer(&mut server, connection, method, id, &[4; 17]).map(|(answer, _)| answer),
            Some(wire::Answer::Invalid(
                "the topic id is 17 bytes, not 16 or none".to_owned()
            )),
            "{method:?}"
        );
    }
    assert_eq!(
        worker_answer(&mut server, connection, Method::Show, 3, &[]),
        None
    );
}

#[test]
fn every_refusal_of_a_query_naming_no_topic_is_the_message_a_disallowed_topic_gets() {
    let second = TopicId([2; 16]);
    let disallowed = TopicId([3; 16]);
    let mut registry = registry();
    for (id, name) in [(second, "second"), (disallowed, "disallowed")] {
        apply(
            &mut registry,
            Change::CreateTopic {
                id,
                name: name.into(),
            },
        );
    }
    let identities = [
        ("none", PublicKey([21; 32]), Vec::new()),
        (
            "several",
            PublicKey([22; 32]),
            vec![(TOPIC, Capabilities::ALL), (second, Capabilities::ALL)],
        ),
        (
            "lacking",
            PublicKey([23; 32]),
            vec![(TOPIC, Capabilities::READ)],
        ),
        (
            "named",
            PublicKey([24; 32]),
            vec![(TOPIC, Capabilities::ALL)],
        ),
    ];
    for (name, key, allowances) in &identities {
        apply(
            &mut registry,
            Change::AddIdentity {
                id: IdentityId([key.0[0]; 16]),
                name: (*name).into(),
                key: *key,
                write_topic: None,
                allowances: allowances.iter().copied().collect(),
                list: true,
            },
        );
    }
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let mut messages = Vec::new();
    for (name, key, _) in identities {
        let connection = connected(&mut server, key, Listener::Query);
        let topic: &[u8] = if name == "named" { &disallowed.0 } else { &[] };
        let Some((answer, message)) =
            worker_answer(&mut server, connection, Method::Search, 1, topic)
        else {
            panic!("{name}: runs");
        };
        assert_eq!(answer, wire::Answer::Denied, "{name}");
        messages.push(message);
    }
    assert!(
        messages.windows(2).all(|pair| pair[0] == pair[1]),
        "{messages:?}"
    );
}

#[test]
fn a_hello_that_fences_gives_a_fence_voucher_per_fenced_connection_with_its_timestamp() {
    let registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(60);
    let older = ticket(&hello(WRITER_KEY, after_start(10)));
    assert!(accepted(&mut server, &older, now).is_ok());
    let newer_hello = hello(WRITER_KEY, after_start(20));
    let newer = ticket(&newer_hello);
    let Ok(Admitted::Accepted { identity, fences }) =
        server.admit_at(&newer, now, Instant::from_nanos(MINTED + 1_000_000_000))
    else {
        panic!("the newer hello is not accepted");
    };
    assert_eq!(identity, WRITER);
    let [fence] = fences[..] else {
        panic!("not one fence voucher: {fences:?}");
    };
    assert_eq!(fence.connection, older.ticket.connection);
    assert_eq!(
        i128::from(fence.hello),
        newer_hello.timestamp.as_nanosecond()
    );
    let keys = WorkerKeys::new(voucher_key(), connection_key_root());
    assert!(keys.open_fence(&fence).is_ok());
}

#[test]
fn the_query_listener_admits_a_hello_of_an_identity_holding_list_or_an_allowance() {
    let mut registry = registry();
    let (lister, lister_key) = (IdentityId([21; 16]), PublicKey([21; 32]));
    apply(
        &mut registry,
        Change::AddIdentity {
            id: lister,
            name: "lister".into(),
            key: lister_key,
            write_topic: None,
            allowances: std::collections::BTreeMap::new(),
            list: true,
        },
    );
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let now = after_start(60);
    let mut n = 0;
    let mut ticket_of = |key| {
        n += 1;
        minted(
            &other_hello(key, after_start(10), n),
            Listener::Query,
            &ticket_key(),
        )
    };
    assert_eq!(
        accepted(&mut server, &ticket_of(lister_key), now),
        Ok(lister)
    );
    assert_eq!(
        accepted(&mut server, &ticket_of(READER_KEY), now),
        Ok(READER)
    );
    let writer = refusal(&mut server, &ticket_of(WRITER_KEY), now);
    assert!(
        writer.contains("holds none of the capabilities"),
        "{writer}"
    );

    apply(
        &mut registry,
        Change::Disallow {
            id: lister,
            topic: None,
        },
    );
    let lister_now = refusal(&mut server, &ticket_of(lister_key), now);
    assert!(
        lister_now.contains("holds none of the capabilities"),
        "{lister_now}"
    );
    apply(&mut registry, Change::DeleteTopic { id: TOPIC });
    let reader_now = refusal(&mut server, &ticket_of(READER_KEY), now);
    assert!(
        reader_now.contains("holds none of the capabilities"),
        "{reader_now}"
    );
    let registry = registry.registry().unwrap();
    for identity in [lister, READER] {
        assert!(!registry.identity(identity).unwrap().revoked);
    }
}

#[test]
fn the_ingest_listener_refuses_a_writer_whose_write_topic_is_deleted() {
    let mut registry = registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let now = after_start(10);
    assert_eq!(
        accepted(&mut server, &ticket(&hello(WRITER_KEY, now)), now),
        Ok(WRITER)
    );
    apply(&mut registry, Change::DeleteTopic { id: TOPIC });
    let deleted = refusal(&mut server, &ticket(&other_hello(WRITER_KEY, now, 1)), now);
    assert!(
        deleted.contains("holds none of the capabilities"),
        "{deleted}"
    );
    assert!(
        !registry
            .registry()
            .unwrap()
            .identity(WRITER)
            .unwrap()
            .revoked
    );
}

const LISTER: IdentityId = IdentityId([21; 16]);
const LISTER_KEY: PublicKey = PublicKey([21; 32]);

/// Returns `registry()` with topics `[2; 16]` and `[3; 16]` beside
/// [`TOPIC`], all allowed to [`LISTER`], which holds `list`.
fn listing_registry() -> MemoryRegistry {
    let mut registry = registry();
    for n in [2, 3] {
        apply(
            &mut registry,
            Change::CreateTopic {
                id: TopicId([n; 16]),
                name: format!("topic {n}"),
            },
        );
    }
    apply(
        &mut registry,
        Change::AddIdentity {
            id: LISTER,
            name: "lister".into(),
            key: LISTER_KEY,
            write_topic: None,
            allowances: [
                (TOPIC, Capabilities::ALL),
                (TopicId([2; 16]), Capabilities::READ),
                (TopicId([3; 16]), Capabilities::SEARCH),
            ]
            .into_iter()
            .collect(),
            list: true,
        },
    );
    registry
}

/// Returns `message` as its client sends it, length prefix included,
/// followed by no `Mac`, which the ACL server does not read.
fn sent_bytes(message: &QueryClientMessage) -> Bytes {
    let mut bytes = Vec::new();
    write_message(&mut bytes, message).unwrap();
    Bytes::from(bytes)
}

/// Returns the bytes of list `id` after `after`, whose topic field is
/// `topic`, as its client sends it.
fn list_bytes(id: u64, after: &[u8], topic: &[u8]) -> Bytes {
    sent_bytes(&QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id,
            topic: Bytes::copy_from_slice(topic),
            body: Some(query_request::Body::List(v1::ListRequest {
                after: Bytes::copy_from_slice(after),
            })),
        })),
    })
}

/// A list voucher as its id, hash, expiry, page and tag, to compare whole.
type ListVouched = (u64, [u8; 32], u64, TopicPage, [u8; MAC_LEN]);

/// Returns what the ACL server answers `bytes` sent on `connection` with:
/// the list voucher's fields, or why there is none, a denial voucher once it
/// names the list of `id`, no topic and the hash of `bytes`.
fn authorize_list(
    server: &mut Server<'_>,
    connection: ConnectionId,
    id: u64,
    bytes: &Bytes,
) -> Result<ListVouched, Unvouched> {
    let request = AuthorizeList {
        connection,
        request: bytes.clone(),
    };
    match server.authorize_list_at(&request, Instant::from_nanos(AUTHORIZED)) {
        Ok(voucher) => {
            assert_eq!(voucher.connection, connection);
            Ok((
                voucher.id,
                voucher.hash,
                voucher.expiry,
                voucher.page,
                voucher.tag,
            ))
        }
        Err(Unauthorized::Denied(denial)) => {
            let hash = blake3_of(bytes);
            let expected = voucher_key().deny(connection, None, Method::List, id, hash);
            assert_eq!(
                (
                    denial.connection,
                    denial.topic,
                    denial.method,
                    denial.id,
                    denial.hash,
                    denial.tag
                ),
                (
                    expected.connection,
                    expected.topic,
                    expected.method,
                    expected.id,
                    expected.hash,
                    expected.tag
                )
            );
            Err(Unvouched::Denied)
        }
        Err(Unauthorized::Unavailable) => Err(Unvouched::Unavailable),
        Err(Unauthorized::Refused) => Err(Unvouched::Refused),
    }
}

/// Returns the hash a front reads `bytes`, a request's message, with.
fn blake3_of(bytes: &Bytes) -> [u8; 32] {
    let mut message = bytes.to_vec();
    write_message(
        &mut message,
        &QueryClientMessage {
            body: Some(query_client_message::Body::Mac(v1::Mac {
                tag: Bytes::from_static(&[0; 32]),
            })),
        },
    )
    .unwrap();
    let mut server = QueryServer::new(wire::Limits { max_in_flight: 1 });
    server.push(&message);
    server.next_request().unwrap().unwrap().sent().hash
}

fn listed_topic(n: u8, name: &str, capabilities: Capabilities) -> ListedTopic {
    ListedTopic {
        id: TopicId([n; 16]),
        name: name.into(),
        capabilities,
    }
}

#[test]
fn a_list_gets_a_list_voucher_with_the_page_after_the_after_its_bytes_name() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, LISTER_KEY, Listener::Query);
    let all = vec![
        listed_topic(1, "topic", Capabilities::ALL),
        listed_topic(2, "topic 2", Capabilities::READ),
        listed_topic(3, "topic 3", Capabilities::SEARCH),
    ];
    let expiry = AUTHORIZED + u64::try_from(SHOW_VOUCHER.as_nanos()).unwrap();
    for (id, after, topics) in [
        (1, &[][..], all.clone()),
        (2, &[1; 16][..], all[1..].to_vec()),
        (3, &[2; 16][..], all[2..].to_vec()),
        (4, &[3; 16][..], Vec::new()),
    ] {
        let bytes = list_bytes(id, after, &[]);
        let hash = blake3_of(&bytes);
        let page = TopicPage {
            topics,
            more: false,
        };
        let tag = voucher_key()
            .list(connection, id, hash, expiry, page.clone())
            .tag;
        assert_eq!(
            authorize_list(&mut server, connection, id, &bytes),
            Ok((id, hash, expiry, page, tag)),
            "{id}"
        );
    }
}

#[test]
fn a_list_from_an_identity_without_list_is_denied_naming_no_topic() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, READER_KEY, Listener::Query);
    let log = Log::start();
    let denied = authorize_list(&mut server, connection, 1, &list_bytes(1, &[], &[]));
    let logged = log.take();
    assert_eq!(denied, Err(Unvouched::Denied));
    assert!(logged.contains("does not hold list"), "{logged}");
}

#[test]
fn a_malformed_list_is_denied_naming_no_topic_once_the_registry_is_read() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let failing = Cell::new(false);
    let mut failing_reader = Failing {
        registry: &mut reader,
        failing: &failing,
    };
    let mut server = query_server(&mut failing_reader);
    let connection = connected(&mut server, LISTER_KEY, Listener::Query);
    for (id, after, topic) in [
        (1, &[1; 3][..], &[][..]),
        (2, &[1; 17][..], &[][..]),
        (3, &[][..], &[1; 16][..]),
    ] {
        let bytes = list_bytes(id, after, topic);
        assert_eq!(
            authorize_list(&mut server, connection, id, &bytes),
            Err(Unvouched::Denied),
            "{id}"
        );
        assert_eq!(
            authorize_list(&mut server, connection, id, &list_bytes(id, &[], &[])),
            Err(Unvouched::Refused),
            "{id}"
        );
        assert_eq!(
            authorize(
                &mut server,
                &request(connection, Method::Search, id.try_into().unwrap())
            ),
            Err(Unvouched::Refused),
            "{id}"
        );
    }
    let unrecorded = ConnectionId([99; ConnectionId::LEN]);
    let bytes = list_bytes(5, &[1; 3], &[]);
    assert_eq!(
        authorize_list(&mut server, unrecorded, 5, &bytes),
        Err(Unvouched::Refused)
    );
    failing.set(true);
    let bytes = list_bytes(4, &[1; 3], &[]);
    assert_eq!(
        authorize_list(&mut server, connection, 4, &bytes),
        Err(Unvouched::Unavailable)
    );
}

#[test]
fn bytes_that_are_not_one_list_request_are_refused_and_record_no_id() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, LISTER_KEY, Listener::Query);
    let search = sent_bytes(&QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 1,
            topic: Bytes::copy_from_slice(&TOPIC.0),
            body: Some(query_request::Body::Search(v1::SearchRequest::default())),
        })),
    });
    let list = list_bytes(1, &[], &[]);
    let twice = Bytes::from([&list[..], &list[..]].concat());
    let trailing = Bytes::from([&list[..], &[0][..]].concat());
    let cut = list.slice(..list.len() - 1);
    let undecodable = Bytes::from_static(&[2, 0xff, 0xff]);
    for bytes in [search, twice, trailing, cut, undecodable, Bytes::new()] {
        let log = Log::start();
        let refused = authorize_list(&mut server, connection, 1, &bytes);
        let logged = log.take();
        assert_eq!(refused, Err(Unvouched::Refused), "{bytes:?}");
        assert!(logged.contains("not one list request"), "{logged}");
    }
    assert!(authorize_list(&mut server, connection, 1, &list).is_ok());
}

#[test]
fn a_list_asked_as_a_request_is_refused_and_ids_are_one_sequence_whichever_call_carries_them() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let connection = connected(&mut server, LISTER_KEY, Listener::Query);
    let log = Log::start();
    let refused = authorize(&mut server, &request(connection, Method::List, 1));
    let logged = log.take();
    assert_eq!(refused, Err(Unvouched::Refused));
    assert!(logged.contains("only as a list"), "{logged}");
    assert_eq!(
        authorize_list(&mut server, connection, 1, &list_bytes(1, &[], &[])),
        Err(Unvouched::Refused)
    );
    assert!(authorize_list(&mut server, connection, 2, &list_bytes(2, &[], &[])).is_ok());
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Search, 2)),
        Err(Unvouched::Refused)
    );
    assert!(authorize(&mut server, &request(connection, Method::Search, 3)).is_ok());
    assert_eq!(
        authorize_list(&mut server, connection, 3, &list_bytes(3, &[], &[])),
        Err(Unvouched::Refused)
    );
}

#[test]
fn a_list_once_its_connections_lifetime_has_ended_is_refused() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = query_server(&mut reader);
    let lifetime_end = MINTED + 1_000_000_000;
    let connection = connected_for(&mut server, LISTER_KEY, Listener::Query, 1_000_000_000, 10);
    let at = |server: &mut Server<'_>, id, now| {
        let request = AuthorizeList {
            connection,
            request: list_bytes(id, &[], &[]),
        };
        server.authorize_list_at(&request, Instant::from_nanos(now))
    };
    assert!(at(&mut server, 1, lifetime_end - 1).is_ok());
    let log = Log::start();
    let refused = at(&mut server, 2, lifetime_end);
    let logged = log.take();
    assert!(matches!(refused, Err(Unauthorized::Refused)), "{refused:?}");
    assert!(logged.contains("not recorded"), "{logged}");
}

#[test]
fn a_list_on_the_ingest_listener_is_refused_as_another_listeners_and_its_id_consumed() {
    let registry = listing_registry();
    let mut reader = registry.reader();
    let mut server = server(&mut reader, ingest());
    let connection = connected(&mut server, WRITER_KEY, Listener::Ingest);
    let log = Log::start();
    let refused = authorize_list(&mut server, connection, 1, &list_bytes(1, &[], &[]));
    let logged = log.take();
    assert_eq!(refused, Err(Unvouched::Refused));
    assert!(logged.contains("another listener's"), "{logged}");
    assert_eq!(
        authorize(&mut server, &request(connection, Method::Append, 1)),
        Err(Unvouched::Refused)
    );
    assert!(authorize(&mut server, &request(connection, Method::Append, 2)).is_ok());
}

/// A registry that fails to be read while `failing` holds.
struct Unready<'a> {
    registry: &'a mut dyn RegistryRead,
    failing: &'a std::sync::atomic::AtomicBool,
}

impl RegistryRead for Unready<'_> {
    fn refresh(&mut self) -> Result<Option<taipe_core::registry::Registry>, StorageError> {
        if self.failing.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(StorageError::new("unreadable"));
        }
        self.registry.refresh()
    }
}

#[test]
fn an_acl_server_beats_while_it_waits_and_serves_once_it_read_the_registry() {
    let registry = registry();
    let mut reader = registry.reader();
    let failing = std::sync::atomic::AtomicBool::new(true);
    let mut unready = Unready {
        registry: &mut reader,
        failing: &failing,
    };
    let (heartbeat, telling) = counted::Counted::new();
    let (ours, mut theirs) = std::os::unix::net::UnixStream::pair().unwrap();
    let telling = std::thread::scope(|scope| {
        let watching = scope.spawn(|| {
            assert_eq!(telling.take(3), [counted::Told::Beat; 3]);
            failing.store(false, std::sync::atomic::Ordering::Relaxed);
            let mut beats = 0;
            while telling.next() == counted::Told::Beat {
                beats += 1;
                assert!(beats < 1_000_000, "no serving once the registry reads");
            }
            drop(ours);
            telling
        });
        let _ = server(&mut unready, ingest()).serve(
            &mut theirs,
            INCARNATION,
            1 << 16,
            &heartbeat,
            Duration::ZERO,
        );
        watching.join().unwrap()
    });
    assert!(!telling.rest().contains(&counted::Told::Serving));
}
