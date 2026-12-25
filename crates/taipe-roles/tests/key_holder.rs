use std::io::Write;
use std::os::unix::net;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use compio::net::UnixStream;
use taipe_core::registry::PublicKey;
use taipe_ipc::frame::write_frame;
use taipe_ipc::{Client, Error, IncarnationId, Protocol};
use taipe_roles::key_holder::{Handshake, Handshaken, KeyHolder, Server};
use taipe_wire::auth::{ConnectionId, Listener, Method, Ticket};
use taipe_wire::noise::{
    Answer, ClientHandshake, Established, HelloReader, Lifetime, ServerKey, ServerKeys, StartNonce,
};
use taipe_wire::{Random, RandomError, ingest, query};
use zeroize::Zeroizing;

pub mod keys;
mod relay;
mod seeded;
mod still;

use keys::{connection_key_root, ticket_key};
use seeded::Seeded;

const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 16;
const LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
const CLIENT: [u8; 32] = [7; 32];
const TTL: Duration = Duration::from_secs(120);

fn server_key(byte: u8) -> ServerKey {
    ServerKey::new(Zeroizing::new([byte; 32]))
}

/// A key holder of the ingest listener holding the primary key of 42 bytes
/// and the previous key of 43.
fn key_holder() -> Server<ingest::Limits> {
    started(Arc::new(Seeded(AtomicU64::new(0))))
}

/// A key holder as [`key_holder`], drawing from `random`.
fn started(random: Arc<dyn Random + Send + Sync>) -> Server<ingest::Limits> {
    Server::new(
        ServerKeys::new(vec![server_key(42), server_key(43)]),
        ticket_key(),
        connection_key_root(),
        LIMITS,
        TTL,
        random,
    )
    .unwrap()
}

/// Fills its first draw of a start nonce's length with `first`, and every
/// other one from a [`Seeded`] source.
struct FirstDraw(Mutex<Option<[u8; StartNonce::LEN]>>, Seeded);

impl FirstDraw {
    fn of(first: [u8; StartNonce::LEN]) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(first)), Seeded(AtomicU64::new(0))))
    }
}

impl Random for FirstDraw {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        let first = self
            .0
            .lock()
            .unwrap()
            .take_if(|_| bytes.len() == StartNonce::LEN);
        match first {
            Some(first) => {
                bytes.copy_from_slice(&first);
                Ok(())
            }
            None => self.1.fill(bytes),
        }
    }
}

/// Fails every draw.
struct Failing;

impl Random for Failing {
    fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
        Err(RandomError("no randomness".into()))
    }
}

/// When every hello is sent, by its client's clock.
const SENT: jiff::Timestamp = jiff::Timestamp::constant(1_800_000_000, 0);

/// Starts a client of `L`'s service pinning `server`, and returns it with the
/// request a front makes of its hello, naming both keys of [`key_holder`].
fn hello<L: taipe_wire::noise::Limits>(server: &ServerKey) -> (ClientHandshake<L>, Handshake) {
    let (client, hello) = ClientHandshake::<L>::start(
        &CLIENT,
        server.public(),
        SENT,
        Arc::new(Seeded(AtomicU64::new(1 << 40))),
    )
    .unwrap();
    let mut reader = HelloReader::default();
    reader.push(&hello);
    let request = Handshake {
        hello: reader.held().to_vec(),
        candidates: vec![0, 1],
    };
    (client, request)
}

/// Returns the answer and the ticket of `handshaken`, the answer to a whole
/// hello.
fn answered(handshaken: Option<Handshaken>) -> (Answer, Ticket) {
    match handshaken {
        Some(Handshaken::Answered { answer, ticket }) => (answer, ticket),
        Some(Handshaken::Longer { len, .. }) => panic!("a hello of {len} bytes, passed whole"),
        None => panic!("the hello decrypts"),
    }
}

/// Completes the handshake of `client` with `handshaken`, and checks that a
/// frame each way arrives and that the reply carries the request key of the
/// connection its ticket names. Returns the limits, the lifetime and the
/// start nonce the reply carries.
fn complete<L: taipe_wire::noise::Limits>(
    mut client: ClientHandshake<L>,
    (answer, ticket): (Answer, Ticket),
) -> (L, Lifetime, StartNonce) {
    let connection = ticket.connection;
    let (mut server, mut wire) =
        answer.into_parts(std::rc::Rc::new(Seeded(AtomicU64::new(2 << 40))));
    server.seal(b"from the server", &mut wire).unwrap();
    client.push(&wire);
    let Established {
        transport: mut client,
        limits,
        keys: key,
        lifetime,
        start_nonce,
    } = client.finish().unwrap().unwrap();
    assert_eq!(
        key.request.mac(Method::Head, 1, &[2; 32]),
        mac_of(connection)
    );
    let mut data = Vec::new();
    client.open(&mut data).unwrap();
    assert_eq!(data, b"from the server");
    let mut frames = Vec::new();
    client.seal(b"from the client", &mut frames).unwrap();
    server.push(&frames);
    data.clear();
    server.open(&mut data).unwrap();
    assert_eq!(data, b"from the client");
    (limits, lifetime, start_nonce)
}

/// Returns the MAC of a head request 1 hashing to `[2; 32]` under the
/// request key of `connection`.
fn mac_of(connection: ConnectionId) -> [u8; 32] {
    connection_key_root()
        .request_key(connection)
        .mac(Method::Head, 1, &[2; 32])
}

#[test]
fn a_key_holder_answers_a_hello_with_a_ticket_naming_its_client_and_key() {
    for byte in [42, 43] {
        let (client, request) = hello::<ingest::Limits>(&server_key(byte));
        let handshaken = answered(key_holder().handshake(&request, Instant::from_nanos(1234)));
        let ticket = &handshaken.1;
        assert_eq!(ticket.listener, Listener::Ingest);
        assert_eq!(ticket.minted, 1234);
        let sealed = ticket.open(&ticket_key()).unwrap();
        assert_eq!(sealed.key, PublicKey::of(&CLIENT));
        assert_eq!(sealed.server, *server_key(byte).public());
        assert_eq!(complete(client, handshaken).0, LIMITS);
    }
}

#[test]
fn a_query_key_holder_mints_tickets_for_the_query_listener_and_replies_a_zero_nonce() {
    let limits = query::Limits { max_in_flight: 3 };
    let key_holder = Server::new(
        server_key(42).into(),
        ticket_key(),
        connection_key_root(),
        limits,
        TTL,
        FirstDraw::of([9; StartNonce::LEN]),
    )
    .unwrap();
    let (client, mut request) = hello::<query::Limits>(&server_key(42));
    request.candidates = vec![0];
    let handshaken = answered(key_holder.handshake(&request, Instant::from_nanos(0)));
    assert_eq!(handshaken.1.listener, Listener::Query);
    let (announced, _, start_nonce) = complete(client, handshaken);
    assert_eq!(announced, limits);
    assert_eq!(start_nonce, StartNonce([0; StartNonce::LEN]));
}

#[test]
fn a_key_holder_that_cannot_draw_its_start_nonce_does_not_start() {
    let started = Server::new(
        server_key(42).into(),
        ticket_key(),
        connection_key_root(),
        LIMITS,
        TTL,
        Arc::new(Failing),
    );
    assert!(started.is_err());
}

#[test]
fn an_ingest_key_holder_replies_the_nonce_it_drew_as_it_started_in_every_reply() {
    for drawn in [[1, 2, 3, 4, 5, 6, 7, 8], [8, 7, 6, 5, 4, 3, 2, 1]] {
        let key_holder = started(FirstDraw::of(drawn));
        for _ in 0..2 {
            let (client, request) = hello::<ingest::Limits>(&server_key(42));
            let handshaken = answered(key_holder.handshake(&request, Instant::from_nanos(0)));
            assert_eq!(complete(client, handshaken).2, StartNonce(drawn));
        }
    }
}

#[test]
fn a_ticket_carries_a_lifetime_within_the_ttl_that_its_reply_carries_to_the_millisecond() {
    let (client, request) = hello::<ingest::Limits>(&server_key(42));
    let handshaken = answered(key_holder().handshake(&request, Instant::from_nanos(0)));
    let lifetime = handshaken.1.lifetime;
    let ttl = u64::try_from(TTL.as_nanos()).unwrap();
    assert!(ttl / 2 <= lifetime && lifetime <= ttl, "{lifetime}");
    let (_, announced, _) = complete(client, handshaken);
    let replied = Instant::from_nanos(1_000_000_000);
    let lasting = Duration::from_millis(lifetime / 1_000_000)
        .checked_sub(Lifetime::MARGIN)
        .unwrap();
    assert_eq!(announced.last_start(replied), replied + lasting);
}

#[test]
fn a_key_holder_draws_a_connection_id_a_lifetime_and_a_nonce_for_each_ticket() {
    let (_, request) = hello::<ingest::Limits>(&server_key(42));
    let key_holder = key_holder();
    let first = answered(key_holder.handshake(&request, Instant::from_nanos(0))).1;
    let second = answered(key_holder.handshake(&request, Instant::from_nanos(0))).1;
    assert_ne!(first.connection, second.connection);
    assert_ne!(first.nonce, second.nonce);
    assert_ne!(first.lifetime, second.lifetime);
    assert_eq!(first.open(&ticket_key()), second.open(&ticket_key()));
}

#[test]
fn a_key_holder_answers_nothing_for_a_hello_no_candidate_decrypts() {
    let (_, mut request) = hello::<ingest::Limits>(&server_key(43));
    request.candidates = vec![0];
    assert!(
        key_holder()
            .handshake(&request, Instant::from_nanos(0))
            .is_none()
    );
    request.candidates = vec![2, 1];
    assert!(
        key_holder()
            .handshake(&request, Instant::from_nanos(0))
            .is_none()
    );
    let (_, request) = hello::<ingest::Limits>(&server_key(44));
    assert!(
        key_holder()
            .handshake(&request, Instant::from_nanos(0))
            .is_none()
    );
}

/// The length of a hello's Noise message.
const NOISE_HELLO: usize = 1306;

/// Returns a request for a hello of `L`'s service to `server`, which its
/// seeded source pads with at least one byte, with the client that sent it.
fn padded_hello<L: taipe_wire::noise::Limits>(
    server: &ServerKey,
) -> (ClientHandshake<L>, Handshake) {
    let (client, request) = hello::<L>(server);
    assert!(request.hello.len() > NOISE_HELLO);
    (client, request)
}

#[test]
fn a_key_holder_passed_less_than_a_whole_hello_tells_its_key_and_length_and_draws_nothing() {
    let key_holder = Server::new(
        ServerKeys::new(vec![server_key(43), server_key(42)]),
        ticket_key(),
        connection_key_root(),
        query::Limits { max_in_flight: 1 },
        TTL,
        Arc::new(Failing),
    )
    .unwrap();
    let (_, request) = padded_hello::<query::Limits>(&server_key(42));
    let whole = request.hello.len();
    for len in [NOISE_HELLO, whole - 1] {
        let request = Handshake {
            hello: request.hello[..len].to_vec(),
            candidates: vec![0, 1],
        };
        let handshaken = key_holder.handshake(&request, Instant::from_nanos(0));
        assert!(
            matches!(handshaken, Some(Handshaken::Longer { key: 1, len }) if len == whole),
            "{len}"
        );
    }
}

#[test]
fn a_key_holder_answers_nothing_for_a_hello_shorter_than_its_noise_message_or_past_its_padding() {
    let (_, request) = padded_hello::<ingest::Limits>(&server_key(42));
    for hello in [
        request.hello[..NOISE_HELLO - 1].to_vec(),
        [&request.hello[..], &[0]].concat(),
    ] {
        let request = Handshake {
            hello,
            candidates: vec![0, 1],
        };
        assert!(
            key_holder()
                .handshake(&request, Instant::from_nanos(0))
                .is_none()
        );
    }
}

#[test]
fn a_hello_whose_padding_arrives_long_after_its_noise_message_gets_a_ticket_minted_then() {
    let key_holder = key_holder();
    let (client, request) = padded_hello::<ingest::Limits>(&server_key(42));
    let at = Instant::from_nanos(5_000_000_000);
    let noise_message = Handshake {
        hello: request.hello[..NOISE_HELLO].to_vec(),
        candidates: vec![0, 1],
    };
    let Some(Handshaken::Longer { key, len }) = key_holder.handshake(&noise_message, at) else {
        panic!("a hello passed without its padding is longer");
    };
    assert_eq!((key, len), (0, request.hello.len()));
    let later = at + Duration::from_secs(70);
    let whole = Handshake {
        hello: request.hello,
        candidates: vec![key],
    };
    let (answer, ticket) = answered(key_holder.handshake(&whole, later));
    assert_eq!(ticket.minted, later.as_nanos());
    assert!(ticket.lifetime_end() >= (later + TTL / 2).as_nanos());
    complete(client, (answer, ticket));
}

/// Starts a key holder serving `stream` on a thread of its own.
fn serve(mut stream: net::UnixStream) -> thread::JoinHandle<Result<(), Error>> {
    thread::spawn(move || {
        key_holder().serve(
            &mut stream,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &(),
            std::time::Duration::MAX,
        )
    })
}

#[compio::test]
async fn a_key_holder_answers_its_front_over_its_channel_until_the_front_closes() {
    let (ours, theirs) = net::UnixStream::pair().unwrap();
    let served = serve(theirs);
    let (front, driver) =
        Client::<KeyHolder>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);
    let (client, request) = hello::<ingest::Limits>(&server_key(43));
    let handshaken = answered(front.call(request.clone()).await.unwrap());
    assert!(handshaken.1.minted <= SystemClock.now().as_nanos());
    assert_eq!(complete(client, handshaken).0, LIMITS);
    let (_, mut unanswerable) = hello::<ingest::Limits>(&server_key(44));
    unanswerable.candidates.push(0);
    assert!(front.call(unanswerable).await.unwrap().is_none());
    drop(front);
    driver.await.unwrap().unwrap();
    served.join().unwrap().unwrap();
}

#[test]
fn a_key_holder_decodes_no_request_but_a_handshake() {
    let (mut ours, theirs) = net::UnixStream::pair().unwrap();
    let served = serve(theirs);
    let mut out = Vec::new();
    write_frame(&mut out, MAX_FRAME, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(KeyHolder::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    write_frame(&mut out, MAX_FRAME, |out| {
        out.extend_from_slice(&[1, 0, 1]);
        Ok(())
    })
    .unwrap();
    ours.write_all(&out).unwrap();
    assert!(matches!(served.join().unwrap(), Err(Error::Decode(_))));
}

#[test]
fn a_key_holder_serves_from_its_first_tick_and_beats_while_it_waits() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (heartbeat, telling) = relay::Relay::new();
    let serving = thread::spawn(move || {
        key_holder().serve(
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
            &still::Still,
            &heartbeat,
            Duration::ZERO,
        )
    });
    assert_eq!(
        telling.take(3),
        [relay::Told::Beat, relay::Told::Serving, relay::Told::Beat]
    );
    drop(ours);
    let _ = serving.join().unwrap();
    assert!(!telling.rest().contains(&relay::Told::Serving));
}
