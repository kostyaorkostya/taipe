//! Hello cost: the key holder answering one hello with its reply and
//! ticket, with one server key and with two, in its own process and across
//! its channel to the front; and the ACL server admitting a ticket across
//! its channel.
//!
//! `cargo bench -p taipe-bench --bench handshake`

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::os::unix::net;
use std::thread;
use std::time::Duration;

use compio::net::UnixStream;
use compio::runtime::Runtime;
use divan::Bencher;
use taipe_core::index;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Access, Capabilities, Change, MemoryRegistry, PublicKey, RegistryWrite,
};
use taipe_ipc::{Client, IncarnationId, Monotonic};
use taipe_roles::acl::{self, Acl, Admit, Admitted};
use taipe_roles::key_holder::{self, Handshake, KeyHolder};
use taipe_wire::auth::{ConnectionId, Listener, Ticket, TicketKey};
use taipe_wire::ingest;
use taipe_wire::noise::{ClientHandshake, Hello, HelloReader, ServerKey, ServerKeys};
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

/// Returns a key holder holding `count` keys, and the request a front
/// makes of a hello to the last, naming each key as a candidate.
fn hello(count: u8) -> (key_holder::Server<ingest::Limits>, Handshake) {
    let keys: Vec<_> = (1..=count).map(server_key).collect();
    let pinned = *keys.last().expect("a key").public();
    let (_, hello) =
        ClientHandshake::<ingest::Limits>::start(&CLIENT, &pinned, jiff::Timestamp::now())
            .expect("a hello");
    let reached = HelloReader::new(&[pinned])
        .push(&hello)
        .expect("a whole hello");
    let request = Handshake {
        hello: reached.hello,
        candidates: (0..u32::from(count)).collect(),
    };
    let server = key_holder::Server::new(ServerKeys::new(keys), ticket_key(), LIMITS);
    (server, request)
}

#[divan::bench(args = [1, 2])]
fn key_holder_handshake(bencher: Bencher, keys: u8) {
    let (server, request) = hello(keys);
    bencher.bench_local(|| {
        server
            .handshake(&request, Monotonic::now())
            .expect("the hello decrypts")
    });
}

#[divan::bench(args = [1, 2])]
fn key_holder_call(bencher: Bencher, keys: u8) {
    let (server, request) = hello(keys);
    let (ours, mut theirs) = net::UnixStream::pair().expect("a socketpair");
    thread::spawn(move || server.serve(&mut theirs, INCARNATION, MAX_FRAME));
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

#[divan::bench]
fn admit(bencher: Bencher) {
    let writer = IdentityId([7; 16]);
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
            capabilities: Capabilities {
                write: true,
                ..Capabilities::default()
            },
            topic,
        },
    ] {
        registry
            .apply(change, index::Timestamp(0))
            .expect("a change");
    }
    let started = jiff::Timestamp::now();
    let (ours, mut theirs) = net::UnixStream::pair().expect("a socketpair");
    let mut reader = registry.reader();
    thread::spawn(move || {
        let config = acl::Config {
            accesses: vec![Access::Write],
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
        acl::Server::new(&mut reader, config, tickets, caps, started).serve(
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
        )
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
    let sent = Cell::new(0_u64);
    bencher
        .with_inputs(|| {
            let n = sent.get() + 1;
            sent.set(n);
            let hello = Hello {
                key: PublicKey::of(&CLIENT),
                timestamp: started
                    + jiff::SignedDuration::from_nanos(i64::try_from(n).expect("few")),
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
                    Listener::Ingest,
                    Monotonic::now().0,
                    &hello,
                ),
            }
        })
        .bench_local_values(|admit| {
            let admitted = runtime.block_on(client.call(admit)).expect("an answer");
            assert!(matches!(
                admitted,
                Ok(Admitted::Accepted { identity, .. }) if identity == writer
            ));
        });
}
