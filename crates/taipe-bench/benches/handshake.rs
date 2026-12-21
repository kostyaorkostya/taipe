//! Hello cost: the key holder answering one hello with its reply and
//! ticket, with one server key and with two, in its own process and across
//! its channel to the front; and the ACL server admitting a ticket and
//! authorizing a request across its channel.
//!
//! `cargo bench -p taipe-bench --bench handshake`

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::os::unix::net;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use compio::net::UnixStream;
use compio::runtime::Runtime;
use divan::Bencher;
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_core::index;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Capability, Change, MemoryRegistry, PublicKey, RegistryWrite};
use taipe_ipc::{Client, IncarnationId};
use taipe_roles::acl::{self, Acl, Admit, Admitted, Authorize};
use taipe_roles::key_holder::{self, Handshake, KeyHolder};
use taipe_wire::auth::{
    ConnectionId, ConnectionKeyRoot, Listener, Method, Ticket, TicketKey, VoucherKey,
};
use taipe_wire::noise::{ClientHandshake, Hello, HelloReader, ServerKey, ServerKeys};
use taipe_wire::{OsRandom, ingest};
use zeroize::Zeroizing;

const LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 20;
const CLIENT: [u8; 32] = [7; 32];

fn main() {
    divan::main();
}

fn server_key(seed: u8) -> ServerKey {
    ServerKey::new(Zeroizing::new([seed; 32]))
}

fn ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([5; TicketKey::LEN]))
}

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
}

/// Returns a key holder holding `count` keys, and the request a front
/// makes of a hello to the last, naming each key as a candidate.
fn hello(count: u8) -> (key_holder::Server<ingest::Limits>, Handshake) {
    let keys: Vec<_> = (1..=count).map(server_key).collect();
    let pinned = *keys.last().expect("a key").public();
    let (_, hello) = ClientHandshake::<ingest::Limits>::start(
        &CLIENT,
        &pinned,
        jiff::Timestamp::now(),
        Arc::new(OsRandom),
    )
    .expect("a hello");
    let reached = HelloReader::new(&[pinned])
        .push(&hello)
        .expect("a whole hello");
    let request = Handshake {
        hello: reached.hello,
        candidates: (0..u32::from(count)).collect(),
    };
    let ttl = Duration::from_mins(30);
    let server = key_holder::Server::new(
        ServerKeys::new(keys),
        ticket_key(),
        root(),
        LIMITS,
        ttl,
        Arc::new(OsRandom),
    )
    .expect("a start nonce");
    (server, request)
}

#[divan::bench(args = [1, 2])]
fn key_holder_handshake(bencher: Bencher, keys: u8) {
    let (server, request) = hello(keys);
    bencher.bench_local(|| {
        server
            .handshake(&request, SystemClock.now())
            .expect("the hello decrypts")
    });
}

#[divan::bench(args = [1, 2])]
fn key_holder_call(bencher: Bencher, keys: u8) {
    let (server, request) = hello(keys);
    let (ours, mut theirs) = net::UnixStream::pair().expect("a socketpair");
    thread::spawn(move || {
        server.serve(
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &(),
            std::time::Duration::MAX,
        )
    });
    let runtime = Runtime::new().expect("a runtime");
    let client = runtime.block_on(async {
        let stream = UnixStream::from_std(ours).expect("a stream");
        let (client, driver) = Client::<KeyHolder>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .expect("a channel");
        compio::runtime::spawn(driver).detach();
        client
    });
    bencher.bench_local(|| {
        runtime
            .block_on(client.call(request.clone()))
            .expect("an answer")
            .expect("the hello decrypts")
    });
}

/// Returns a runtime and a client of an ACL server on another thread that
/// admits `writer` to the ingest listener, writing to one topic.
fn acl_server(writer: IdentityId, started: jiff::Timestamp) -> (Runtime, Client<Acl>) {
    let mut registry = MemoryRegistry::new();
    let topic = TopicId([1; 16]);
    for change in [
        Change::CreateTopic {
            id: topic,
            name: "topic".into(),
        },
        Change::AddIdentity {
            id: writer,
            name: "writer".into(),
            key: PublicKey::of(&CLIENT),
            write_topic: Some(topic),
            allowances: std::collections::BTreeMap::new(),
            list: false,
        },
    ] {
        registry
            .apply(change, index::Timestamp(0))
            .expect("a change");
    }
    let (ours, mut theirs) = net::UnixStream::pair().expect("a socketpair");
    let mut reader = registry.reader();
    thread::spawn(move || {
        let config = acl::Config {
            capabilities: vec![Capability::Write],
            ..acl::Config::default()
        };
        let tickets = acl::Tickets {
            key: ticket_key(),
            listener: Listener::Ingest,
            handshake_timeout: Duration::from_secs(90),
            primary: *server_key(1).public(),
        };
        let caps = acl::Caps {
            connections: NonZeroUsize::MIN,
            per_identity: NonZeroUsize::MIN,
        };
        let vouchers = acl::Vouchers {
            key: VoucherKey::new(Zeroizing::new([4; VoucherKey::LEN])),
            search: Duration::from_secs(5),
            show: Duration::from_secs(1),
            drain: Duration::from_secs(10),
        };
        acl::Server::new(
            &mut reader,
            config,
            tickets,
            vouchers,
            caps,
            started,
            &taipe_core::clock::SystemClock,
        )
        .serve(&mut theirs, INCARNATION, MAX_FRAME, &(), Duration::MAX)
    });
    let runtime = Runtime::new().expect("a runtime");
    let client = runtime.block_on(async {
        let stream = UnixStream::from_std(ours).expect("a stream");
        let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .expect("a channel");
        compio::runtime::spawn(driver).detach();
        client
    });
    (runtime, client)
}

/// Returns the `n`-th ticket of the writer, a hello `n` nanoseconds after
/// `started`, for a connection of its own.
fn ticket(n: u64, started: jiff::Timestamp) -> Admit {
    let hello = Hello {
        key: PublicKey::of(&CLIENT),
        timestamp: started + jiff::SignedDuration::from_nanos(i64::try_from(n).expect("few")),
        hash: [0; 32],
        server: *server_key(1).public(),
    };
    let mut nonce = [0; Ticket::NONCE_LEN];
    nonce[..8].copy_from_slice(&n.to_le_bytes());
    let mut connection = [0; ConnectionId::LEN];
    connection[..8].copy_from_slice(&n.to_le_bytes());
    Admit {
        ticket: Ticket::seal(
            &ticket_key(),
            nonce,
            ConnectionId(connection),
            1_800_000_000_000,
            Listener::Ingest,
            SystemClock.now().as_nanos(),
            &hello,
        ),
    }
}

#[divan::bench]
fn admit(bencher: Bencher) {
    let writer = IdentityId([7; 16]);
    let started = jiff::Timestamp::now();
    let (runtime, client) = acl_server(writer, started);
    let sent = Cell::new(0_u64);
    bencher
        .with_inputs(|| {
            let n = sent.get() + 1;
            sent.set(n);
            ticket(n, started)
        })
        .bench_local_values(|admit| {
            let admitted = runtime.block_on(client.call(admit)).expect("an answer");
            assert!(matches!(
                admitted,
                Ok(Admitted::Accepted { identity, .. }) if identity == writer
            ));
        });
}

#[divan::bench]
fn authorize(bencher: Bencher) {
    let writer = IdentityId([7; 16]);
    let started = jiff::Timestamp::now();
    let (runtime, client) = acl_server(writer, started);
    let admit = ticket(1, started);
    let connection = admit.ticket.connection;
    let admitted = runtime.block_on(client.call(admit)).expect("an answer");
    assert!(matches!(admitted, Ok(Admitted::Accepted { .. })));
    let sent = Cell::new(0_u64);
    bencher
        .with_inputs(|| {
            let id = sent.get();
            sent.set(id + 1);
            Authorize {
                connection,
                method: Method::Append,
                id,
                hash: [9; 32],
                topic: None,
            }
        })
        .bench_local_values(|authorize| {
            runtime
                .block_on(client.call(authorize))
                .expect("an answer")
                .expect("a voucher")
        });
}
