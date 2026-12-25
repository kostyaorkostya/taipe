use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use proptest::collection::vec;
use proptest::prelude::*;
use snow::Builder;
use taipe_core::registry::PublicKey;

use bytes::Bytes;
use taipe_proto::ingest::v1;
use taipe_wire::auth::{ConnectionKeys, Method, RequestKey, ResponseKey};
use taipe_wire::ingest::{Answer, Event, IngestClient};
use taipe_wire::message::{Framed, MessageReader, write_encoded, write_message};
use taipe_wire::noise::{
    Answered, ClientHandshake, Established, HandshakeError, HelloReader, KEY_LEN, Limits, Opened,
    ServerKey, ServerKeys, StartNonce, Transport, TransportError,
};
use taipe_wire::{OsRandom, Random, RandomError, ingest, query};
use zeroize::Zeroizing;

const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
/// The lifetime every reply announces, in nanoseconds.
const LIFETIME: u64 = 60_000_000_000;
/// The start nonce every reply announces.
const START_NONCE: StartNonce = StartNonce([0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7]);
const LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};

type Client = ClientHandshake<ingest::Limits>;

struct Keys {
    private: [u8; KEY_LEN],
    public: [u8; KEY_LEN],
}

fn keys() -> Keys {
    let pair = Builder::new(PARAMS.parse().unwrap())
        .generate_keypair()
        .unwrap();
    Keys {
        private: pair.private.try_into().unwrap(),
        public: pair.public.try_into().unwrap(),
    }
}

/// The request key every reply announces.
fn request_key() -> RequestKey {
    RequestKey::new(Zeroizing::new([3; RequestKey::LEN]))
}

/// The response key every reply announces.
fn response_key() -> ResponseKey {
    ResponseKey::new(Zeroizing::new([4; ResponseKey::LEN]))
}

/// The keys every reply announces.
fn connection_keys() -> ConnectionKeys {
    ConnectionKeys {
        request: request_key(),
        response: response_key(),
    }
}

fn serving(keys: &Keys) -> ServerKeys {
    ServerKey::new(Zeroizing::new(keys.private)).into()
}

fn serving_both(primary: &Keys, previous: &Keys) -> ServerKeys {
    ServerKeys::new(vec![
        ServerKey::new(Zeroizing::new(primary.private)),
        ServerKey::new(Zeroizing::new(previous.private)),
    ])
}

fn random() -> Arc<dyn Random + Send + Sync> {
    Arc::new(OsRandom)
}

fn now() -> jiff::Timestamp {
    jiff::Timestamp::from_second(1_800_000_000).unwrap()
}

/// A hello's Noise message, as long on both listeners.
const HELLO: usize = 1306;
/// An ingest reply's Noise message.
const INGEST_REPLY: usize = 1278;
/// A query reply's Noise message.
const QUERY_REPLY: usize = 1270;
/// The most padding a handshake message carries.
const MAX_PADDING: usize = 1023;

/// Returns what a front holds once `hello` has arrived whole.
fn held(hello: &[u8]) -> Vec<u8> {
    let mut reader = HelloReader::default();
    reader.push(hello);
    reader.held().to_vec()
}

/// Opens `hello`, read whole by a front, as a key holder of `L`'s service
/// holding `keys` does, trying `candidates`.
fn open<L: Limits>(keys: &ServerKeys, hello: &[u8], candidates: &[u32]) -> Option<Opened<L>> {
    keys.open::<L>(&held(hello), candidates, &random())
}

/// Replies to `opened` announcing `limits`, drawing from `random`.
fn reply_to<L: Limits>(
    opened: Opened<L>,
    limits: &L,
    random: &dyn Random,
) -> Result<Answered, HandshakeError> {
    opened.reply(limits, &connection_keys(), LIFETIME, START_NONCE, random)
}

/// Answers `hello`, read whole by a front, as a key holder of `L`'s service
/// holding `server`'s key does.
fn answer<L: Limits>(server: &Keys, hello: &[u8], limits: &L) -> Option<Answered> {
    let opened = open::<L>(&serving(server), hello, &[0])?;
    assert_eq!(opened.len, hello.len());
    Some(reply_to(opened, limits, &OsRandom).unwrap())
}

/// Starts a client of `L`'s service that pins `pinned`, and returns it with
/// its hello.
fn hello_to<L: Limits>(client: &Keys, pinned: &[u8; KEY_LEN]) -> (ClientHandshake<L>, Vec<u8>) {
    ClientHandshake::start(&client.private, pinned, now(), Arc::new(OsRandom)).unwrap()
}

/// Returns both ends of an established session, the server's first frame of
/// `first` having arrived with its reply.
fn established(first: &[u8]) -> (Transport, Transport, Vec<u8>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let answered = answer(&server_keys, &hello, &LIMITS).expect("the hello decrypts");
    assert_eq!(answered.hello.key, PublicKey(client_keys.public));
    assert_eq!(answered.hello.timestamp, now());
    assert_eq!(answered.hello.server, server_keys.public);
    let (mut server, mut reply) = answered.answer.into_parts(Rc::new(OsRandom));
    server.seal(first, &mut reply).unwrap();
    client.push(&reply);
    let Established {
        transport: mut client,
        limits,
        keys,
        start_nonce,
        ..
    } = client.finish().unwrap().expect("the reply arrived whole");
    assert_eq!(limits, LIMITS);
    assert_eq!(start_nonce, START_NONCE);
    assert_eq!(
        keys.request.mac(Method::Head, 1, &[2; 32]),
        request_key().mac(Method::Head, 1, &[2; 32])
    );
    let mut data = Vec::new();
    client.open(&mut data).unwrap();
    (client, server, data)
}

#[test]
fn a_handshake_names_the_clients_key_and_clock_and_carries_data_after_it() {
    let (mut client, mut server, first) = established(b"first frame");
    assert_eq!(first, b"first frame");

    let mut frames = Vec::new();
    client.seal(b"from the client", &mut frames).unwrap();
    server.push(&frames);
    let mut data = Vec::new();
    server.open(&mut data).unwrap();
    assert_eq!(data, b"from the client");
    server.end().unwrap();
}

#[test]
fn the_client_waits_for_all_of_the_reply() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let reply = answer(&server_keys, &hello, &LIMITS).unwrap().answer.reply;
    client.push(&reply[..reply.len() - 1]);
    assert!(client.finish().unwrap().is_none());
    client.push(&reply[reply.len() - 1..]);
    assert!(client.finish().unwrap().is_some());
}

#[test]
fn a_hello_for_another_service_gets_no_answer() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<query::Limits>(&client_keys, &server_keys.public);
    assert!(answer(&server_keys, &hello, &LIMITS).is_none());
}

#[test]
fn a_hello_to_another_servers_key_is_never_answered() {
    let (client_keys, server_keys, other) = (keys(), keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &other.public);
    assert!(open::<ingest::Limits>(&serving(&server_keys), &hello, &[0]).is_none());
}

#[test]
fn bytes_after_the_hello_make_its_reader_discard() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let mut reader = HelloReader::default();
    reader.push(&hello);
    reader.told(hello.len());
    assert!(reader.is_whole());
    reader.push(b"x");
    assert!(reader.is_discarding());
    assert!(!reader.is_whole());
    assert_eq!(reader.held(), b"");

    let mut reader = HelloReader::default();
    let mut sent = hello.clone();
    sent.push(b'x');
    reader.push(&sent);
    reader.told(hello.len());
    assert!(reader.is_discarding());
}

#[test]
fn a_reader_told_a_hellos_length_waits_until_it_is_whole() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let mut reader = HelloReader::default();
    reader.push(&hello[..HELLO]);
    reader.told(hello.len());
    assert_eq!(reader.is_whole(), hello.len() == HELLO);
    reader.push(&hello[HELLO..]);
    assert!(reader.is_whole());
    assert!(!reader.is_discarding());
    assert_eq!(reader.held(), held(&hello));
}

#[test]
fn hellos_vary_in_length() {
    let (client_keys, server_keys) = (keys(), keys());
    let lengths: std::collections::BTreeSet<usize> = (0..16)
        .map(|_| {
            Client::start(
                &client_keys.private,
                &server_keys.public,
                now(),
                Arc::new(OsRandom),
            )
            .unwrap()
            .1
            .len()
        })
        .collect();
    assert!(lengths.len() > 1, "{lengths:?}");
}

#[test]
fn hellos_fill_their_representatives_high_bits() {
    let (client_keys, server_keys) = (keys(), keys());
    let high = Vec::from_fn(128, |_| {
        let (_, hello) = Client::start(
            &client_keys.private,
            &server_keys.public,
            now(),
            Arc::new(OsRandom),
        )
        .unwrap();
        hello[31] >> 6
    });
    for bit in [0, 1] {
        let set = high.iter().filter(|high| *high >> bit & 1 == 1).count();
        assert!(set > 0 && set < high.len(), "bit {bit} set in {set} of 128");
    }
}

/// A random source that always fails.
struct Failing;

impl Random for Failing {
    fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
        Err(RandomError("no entropy".to_owned()))
    }
}

#[test]
fn a_client_without_randomness_sends_no_hello() {
    let (client, server) = (keys(), keys());
    assert!(matches!(
        ClientHandshake::<ingest::Limits>::start(
            &client.private,
            &server.public,
            now(),
            Arc::new(Failing)
        ),
        Err(HandshakeError::Random(_))
    ));
}

#[test]
fn a_server_without_randomness_sends_no_reply() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let opened = open::<ingest::Limits>(&serving(&server_keys), &hello, &[0]).unwrap();
    assert!(matches!(
        reply_to(opened, &LIMITS, &Failing),
        Err(HandshakeError::Random(_))
    ));
}

/// A random source that gives `n` draws, the same each run, then fails.
struct FailingAfter {
    left: AtomicUsize,
    drawn: AtomicU64,
}

impl FailingAfter {
    fn new(draws: usize) -> Self {
        Self {
            left: AtomicUsize::new(draws),
            drawn: AtomicU64::new(0),
        }
    }
}

impl Random for FailingAfter {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        self.left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .map_err(|_| RandomError("no entropy left".to_owned()))?;
        let draw = self.drawn.fetch_add(1, Ordering::Relaxed);
        blake3::Hasher::new()
            .update(&draw.to_le_bytes())
            .finalize_xof()
            .fill(bytes);
        Ok(())
    }
}

#[test]
fn a_reply_whose_randomness_fails_at_any_draw_fails_with_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let (mut ours, mut snows) = (0, 0);
    for draws in 0.. {
        let random: Arc<dyn Random + Send + Sync> = Arc::new(FailingAfter::new(draws));
        let opened = serving(&server_keys)
            .open::<ingest::Limits>(&held(&hello), &[0], &random)
            .unwrap();
        match reply_to(opened, &LIMITS, &*random) {
            Ok(_) => break,
            Err(HandshakeError::Random(_)) => ours += 1,
            Err(HandshakeError::Noise(snow::Error::Rng | snow::Error::Kem)) => snows += 1,
            Err(error) => panic!("{error}"),
        }
    }
    assert!(ours == 4 && snows >= 2, "{ours} {snows}");
}

#[test]
fn a_transport_without_randomness_seals_nothing_and_fails() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let answered = answer(&server_keys, &hello, &LIMITS).expect("the hello decrypts");
    let (mut server, reply) = answered.answer.into_parts(Rc::new(Failing));
    let mut out = reply.clone();
    assert!(matches!(
        server.seal(b"data", &mut out),
        Err(TransportError::Random(_))
    ));
    assert_eq!(out, reply);
    assert!(matches!(
        server.seal(b"data", &mut out),
        Err(TransportError::Poisoned)
    ));
}

#[test]
fn a_tampered_frame_fails_to_open() {
    let (mut client, mut server, _) = established(b"");
    let mut frames = Vec::new();
    client.seal(b"data", &mut frames).unwrap();
    let last = frames.len() - 1;
    frames[last] ^= 1;
    server.push(&frames);
    assert!(matches!(
        server.open(&mut Vec::new()),
        Err(TransportError::Decrypt)
    ));
}

#[test]
fn a_stream_ending_inside_a_frame_is_truncated() {
    let (mut client, mut server, _) = established(b"");
    let mut frames = Vec::new();
    client.seal(b"data", &mut frames).unwrap();
    server.push(&frames[..frames.len() - 1]);
    let mut data = Vec::new();
    server.open(&mut data).unwrap();
    assert_eq!(data, b"");
    assert!(matches!(server.end(), Err(TransportError::Truncated)));
}

#[test]
fn a_failed_session_refuses_everything_after() {
    let (mut client, mut server, _) = established(b"");
    let mut frames = Vec::new();
    client.seal(b"first", &mut frames).unwrap();
    let last = frames.len() - 1;
    frames[last] ^= 1;
    server.push(&frames);
    let mut data = Vec::new();
    assert!(server.open(&mut data).is_err());
    assert_eq!(data, b"");

    let mut good = Vec::new();
    client.seal(b"second", &mut good).unwrap();
    server.push(&good);
    assert!(matches!(
        server.open(&mut data),
        Err(TransportError::Poisoned)
    ));
    let mut out = Vec::new();
    assert!(matches!(
        server.seal(b"reply", &mut out),
        Err(TransportError::Poisoned)
    ));
    assert_eq!(out, b"");
}

#[test]
fn a_frame_sent_again_fails_to_open() {
    let (mut client, mut server, _) = established(b"");
    let mut frame = Vec::new();
    client.seal(b"once", &mut frame).unwrap();
    server.push(&frame);
    let mut data = Vec::new();
    server.open(&mut data).unwrap();
    assert_eq!(data, b"once");
    server.push(&frame);
    let opened = server.open(&mut data);
    assert_eq!(data, b"once");
    if opened.is_ok() {
        assert!(matches!(server.end(), Err(TransportError::Truncated)));
        server.push(&vec![0; usize::from(u16::MAX)]);
        assert!(server.open(&mut data).is_err());
    }
    assert_eq!(data, b"once");
}

#[test]
fn a_reader_holds_at_most_the_longest_hello() {
    let longest = HELLO + MAX_PADDING;
    let mut reader = HelloReader::default();
    reader.push(&vec![0; longest]);
    assert!(!reader.is_discarding());
    assert_eq!(reader.held().len(), longest);
    reader.push(&[0]);
    assert!(reader.is_discarding());
    assert_eq!(reader.held(), b"");

    let mut reader = HelloReader::default();
    reader.push(&vec![0; longest + 1]);
    assert!(reader.is_discarding());
    reader.push(&[0]);
    assert!(!reader.is_reached());
}

/// Draws the same bytes in every run, BLAKE3's output over the number of
/// draws so far, but for draw `padding.0`, whose first four bytes are
/// `padding.1` as a padding's length is drawn, and records each draw.
struct Script {
    drawn: AtomicU64,
    padding: (u64, u32),
    fills: Mutex<Vec<Vec<u8>>>,
}

impl Script {
    fn new(padding: (u64, u32)) -> Arc<Self> {
        Arc::new(Self {
            drawn: AtomicU64::new(0),
            padding,
            fills: Mutex::new(Vec::new()),
        })
    }

    /// Returns the last two draws: a representative's tweak, then padding.
    fn tweak_and_padding(&self) -> (u8, Vec<u8>) {
        let fills = self.fills.lock().unwrap();
        let [.., tweak, padding] = &fills[..] else {
            panic!("a message draws its tweak and its padding last");
        };
        (tweak[0], padding.clone())
    }
}

impl Random for Script {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        let draw = self.drawn.fetch_add(1, Ordering::Relaxed);
        blake3::Hasher::new()
            .update(&draw.to_le_bytes())
            .finalize_xof()
            .fill(bytes);
        if draw == self.padding.0 {
            bytes[..4].copy_from_slice(&self.padding.1.to_le_bytes());
        }
        self.fills.lock().unwrap().push(bytes.to_vec());
        Ok(())
    }
}

/// Returns a hello of `L`'s service from `client` to `server` padded with
/// `padding` bytes, with the client and the random source it drew from.
fn padded_hello<L: Limits>(
    client: &Keys,
    server: &Keys,
    padding: u32,
) -> (ClientHandshake<L>, Vec<u8>, Arc<Script>) {
    let script = Script::new((0, padding));
    let random: Arc<dyn Random + Send + Sync> = script.clone();
    let (handshake, hello) =
        ClientHandshake::start(&client.private, &server.public, now(), random).unwrap();
    (handshake, hello, script)
}

/// Returns the reply of `L`'s service announcing `limits` that `server`
/// writes to `hello`, padded with `padding` bytes, with the random source
/// it drew from. The key holder's ephemeral key is drawn the same in every
/// run.
fn padded_reply<L: Limits>(
    server: &Keys,
    hello: &[u8],
    limits: &L,
    padding: u32,
) -> (Answered, Arc<Script>) {
    let resolver: Arc<dyn Random + Send + Sync> = Script::new((u64::MAX, 0));
    let opened = serving(server)
        .open::<L>(&held(hello), &[0], &resolver)
        .unwrap();
    let script = Script::new((1, padding));
    (reply_to(opened, limits, &*script).unwrap(), script)
}

/// Checks a hello and a reply of `L`'s service, whose replies' Noise
/// message is `reply_len` bytes, byte for byte, for each length of padding.
fn handshake_messages_are_their_representative_noise_message_and_padding<L: Limits>(
    limits: &L,
    reply_len: usize,
) {
    let (client_keys, server_keys) = (keys(), keys());
    for padding in [0, 1, 700, 1023] {
        let (mut client, hello, script) = padded_hello::<L>(&client_keys, &server_keys, padding);
        let (tweak, trailing) = script.tweak_and_padding();
        let held = held(&hello);
        let point: [u8; KEY_LEN] = held[..KEY_LEN].try_into().unwrap();
        assert_eq!(hello.len(), HELLO + padding as usize);
        assert_eq!(
            hello[..KEY_LEN],
            elligator2::to_representative(&point, tweak).unwrap()
        );
        assert_eq!(hello[KEY_LEN..HELLO], held[KEY_LEN..HELLO]);
        assert_eq!(hello[HELLO..], trailing);
        let opened = open::<L>(&serving(&server_keys), &hello, &[0]).unwrap();
        assert_eq!(opened.len, hello.len());
        assert_eq!(opened.hello.timestamp, now());

        let (answered, script) = padded_reply(&server_keys, &hello, limits, padding);
        let reply = answered.answer.reply;
        let (tweak, trailing) = script.tweak_and_padding();
        let representative: [u8; KEY_LEN] = reply[..KEY_LEN].try_into().unwrap();
        let point = elligator2::from_representative(&representative);
        assert_eq!(reply.len(), reply_len + padding as usize);
        assert_eq!(
            representative,
            elligator2::to_representative(&point, tweak).unwrap()
        );
        assert_eq!(reply[reply_len..], trailing);
        client.push(&reply);
        assert!(client.finish().unwrap().is_some(), "{padding}");
    }
}

#[test]
fn ingest_handshake_messages_are_their_representative_noise_message_and_padding() {
    handshake_messages_are_their_representative_noise_message_and_padding(&LIMITS, INGEST_REPLY);
}

#[test]
fn query_handshake_messages_are_their_representative_noise_message_and_padding() {
    handshake_messages_are_their_representative_noise_message_and_padding(
        &QUERY_LIMITS,
        QUERY_REPLY,
    );
}

/// Asserts that `long` and `short`, one message padded differently, are
/// alike but in the payload ending their Noise message of `len` bytes, the
/// last `payload` of them, and past it.
fn alike_outside_payload_and_padding(long: &[u8], short: &[u8], len: usize, payload: usize) {
    assert_eq!(long[..len - payload], short[..len - payload]);
    assert_ne!(long[len - payload..len], short[len - payload..len]);
    assert!(long.len() > short.len());
}

#[test]
fn two_hellos_padded_differently_differ_only_in_their_payload_and_padding() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, long, _) = padded_hello::<ingest::Limits>(&client_keys, &server_keys, 900);
    let (_, short, _) = padded_hello::<ingest::Limits>(&client_keys, &server_keys, 3);
    alike_outside_payload_and_padding(&long, &short, HELLO, 8 + 2 + 16);
}

#[test]
fn two_replies_padded_differently_differ_only_in_their_payload_and_padding() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<query::Limits>(&client_keys, &server_keys.public);
    let (long, _) = padded_reply(&server_keys, &hello, &QUERY_LIMITS, 1023);
    let (short, _) = padded_reply(&server_keys, &hello, &QUERY_LIMITS, 0);
    alike_outside_payload_and_padding(
        &long.answer.reply,
        &short.answer.reply,
        QUERY_REPLY,
        116 + 2 + 16,
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn data_arrives_as_sent_whatever_the_stream_is_cut_into(
        writes in vec(vec(any::<u8>(), 0..2 * Transport::MAX_FRAME_DATA), 1..4),
        cuts in vec(any::<prop::sample::Index>(), 0..16),
    ) {
        let (mut client, mut server, _) = established(b"");
        let mut frames = Vec::new();
        for write in &writes {
            client.seal(write, &mut frames).unwrap();
        }
        let mut cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(frames.len() + 1)).collect();
        cuts.push(0);
        cuts.push(frames.len());
        cuts.sort_unstable();
        let mut data = Vec::new();
        for pair in cuts.windows(2) {
            server.push(&frames[pair[0]..pair[1]]);
            server.open(&mut data).unwrap();
        }
        server.end().unwrap();
        prop_assert_eq!(data, writes.concat());
    }
}

#[test]
fn a_finished_client_handshake_cannot_finish_again() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    client.push(&answer(&server_keys, &hello, &LIMITS).unwrap().answer.reply);
    assert!(client.finish().unwrap().is_some());
    assert!(client.finish().is_err());
}

#[test]
fn a_tampered_reply_fails_to_decrypt() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let mut reply = answer(&server_keys, &hello, &LIMITS).unwrap().answer.reply;
    reply[INGEST_REPLY - 1] ^= 1;
    client.push(&reply);
    assert!(matches!(client.finish(), Err(HandshakeError::Noise(_))));
}

#[test]
fn a_reply_whose_padding_was_changed_still_completes() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let answered = loop {
        let answered = answer(&server_keys, &hello, &LIMITS).unwrap();
        if answered.answer.reply.len() > INGEST_REPLY {
            break answered;
        }
    };
    let (mut server, mut reply) = answered.answer.into_parts(Rc::new(OsRandom));
    let last = reply.len() - 1;
    reply[last] ^= 1;
    server.seal(b"after", &mut reply).unwrap();
    client.push(&reply);
    let Established {
        transport: mut client,
        ..
    } = client.finish().unwrap().unwrap();
    let mut data = Vec::new();
    client.open(&mut data).unwrap();
    assert_eq!(data, b"after");
}

#[test]
fn the_client_waits_through_the_replys_padding_and_keeps_what_follows() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let (answered, _) = padded_reply(&server_keys, &hello, &LIMITS, 40);
    let (mut server, mut reply) = answered.answer.into_parts(Rc::new(OsRandom));
    server.seal(b"after", &mut reply).unwrap();
    for (from, to) in [
        (0, INGEST_REPLY - 1),
        (INGEST_REPLY - 1, INGEST_REPLY),
        (INGEST_REPLY, INGEST_REPLY + 39),
    ] {
        client.push(&reply[from..to]);
        assert!(client.finish().unwrap().is_none(), "{to}");
    }
    client.push(&reply[INGEST_REPLY + 39..]);
    let Established {
        transport: mut client,
        ..
    } = client.finish().unwrap().unwrap();
    let mut data = Vec::new();
    client.open(&mut data).unwrap();
    assert_eq!(data, b"after");
}

/// Runs a handshake of `L`'s service whose reply announces `limits`, and
/// returns the reply with what the client makes of it.
fn announce<L: Limits>(limits: &L) -> (Vec<u8>, Result<L, HandshakeError>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) = hello_to::<L>(&client_keys, &server_keys.public);
    let reply = answer(&server_keys, &hello, limits).unwrap().answer.reply;
    client.push(&reply);
    let read = client
        .finish()
        .map(|finished| finished.expect("the reply arrived whole").limits);
    (reply, read)
}

const QUERY_LIMITS: query::Limits = query::Limits { max_in_flight: 3 };

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn a_reply_carries_the_limits_its_server_announces(
        line_ceiling in 1..=u64::MAX,
        max_in_flight in 1..=u32::MAX,
    ) {
        let ingest = ingest::Limits { line_ceiling, max_in_flight };
        prop_assert_eq!(announce(&ingest).1.unwrap(), ingest);
        let query = query::Limits { max_in_flight };
        prop_assert_eq!(announce(&query).1.unwrap(), query);
    }
}

#[test]
fn limits_are_written_big_endian_ceiling_first() {
    let ingest = ingest::Limits {
        line_ceiling: 0x0102_0304_0506_0708,
        max_in_flight: 0x090a_0b0c,
    };
    let mut bytes = [0; 12];
    ingest.write(&mut bytes);
    assert_eq!(bytes, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
    assert_eq!(ingest::Limits::read(&bytes), Some(ingest));

    let query = query::Limits {
        max_in_flight: 0x090a_0b0c,
    };
    let mut bytes = [0; 4];
    query.write(&mut bytes);
    assert_eq!(bytes, [9, 10, 11, 12]);
    assert_eq!(query::Limits::read(&bytes), Some(query));
}

#[test]
fn a_reply_announcing_a_zero_limit_is_malformed() {
    for zero in [
        ingest::Limits {
            line_ceiling: 0,
            ..LIMITS
        },
        ingest::Limits {
            max_in_flight: 0,
            ..LIMITS
        },
    ] {
        assert!(
            matches!(announce(&zero).1, Err(HandshakeError::Malformed)),
            "{zero:?}"
        );
    }
    assert!(matches!(
        announce(&query::Limits { max_in_flight: 0 }).1,
        Err(HandshakeError::Malformed)
    ));
}

/// Returns the lengths of 32 replies of `L`'s service announcing `limits`.
fn reply_lengths<L: Limits>(limits: &L) -> std::collections::BTreeSet<usize> {
    (0..32).map(|_| announce(limits).0.len()).collect()
}

#[test]
fn replies_vary_in_length_between_their_services_shortest_and_longest() {
    let ingest = reply_lengths(&LIMITS);
    assert!(ingest.len() > 1, "{ingest:?}");
    assert!(
        ingest
            .iter()
            .all(|len| (INGEST_REPLY..=INGEST_REPLY + MAX_PADDING).contains(len)),
        "{ingest:?}"
    );
    let query = reply_lengths(&QUERY_LIMITS);
    assert!(query.len() > 1, "{query:?}");
    assert!(
        query
            .iter()
            .all(|len| (QUERY_REPLY..=QUERY_REPLY + MAX_PADDING).contains(len)),
        "{query:?}"
    );
}

#[test]
fn a_hello_arriving_a_byte_at_a_time_reaches_its_noise_message_with_its_last_byte() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let mut reader = HelloReader::default();
    for (i, byte) in hello.iter().enumerate() {
        reader.push(std::slice::from_ref(byte));
        assert_eq!(reader.is_reached(), i + 1 >= HELLO, "byte {i}");
    }
    assert_eq!(reader.held(), held(&hello));
}

#[test]
fn a_reader_holds_a_hello_as_snow_reads_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let held = held(&hello);
    assert_eq!(held.len(), hello.len());
    let point: [u8; KEY_LEN] = held[..KEY_LEN].try_into().unwrap();
    let representative: [u8; KEY_LEN] = hello[..KEY_LEN].try_into().unwrap();
    assert_eq!(elligator2::from_representative(&representative), point);
    assert_eq!(held[KEY_LEN..], hello[KEY_LEN..]);
}

#[test]
fn hellos_differ_in_their_hash_and_a_replay_repeats_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let hash = |hello: &[u8]| answer(&server_keys, hello, &LIMITS).unwrap().hello.hash;
    let hello = || hello_to::<ingest::Limits>(&client_keys, &server_keys.public).1;
    let (first, second) = (hello(), hello());
    assert_ne!(hash(&first), hash(&second));
    assert_eq!(hash(&first), hash(&first));
}

#[test]
fn a_hello_to_each_key_is_answered_under_it_and_completes() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    for (index, pinned) in [&primary, &previous].into_iter().enumerate() {
        let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &pinned.public);
        let opened = open::<ingest::Limits>(&both, &hello, &[0, 1]).unwrap();
        assert_eq!(opened.key, u32::try_from(index).unwrap());
        assert_eq!(opened.len, hello.len());
        let answered = reply_to(opened, &LIMITS, &OsRandom).unwrap();
        assert_eq!(answered.hello.key, PublicKey(client_keys.public));
        assert_eq!(answered.hello.server, pinned.public);
        let (mut server, mut reply) = answered.answer.into_parts(Rc::new(OsRandom));
        server.seal(b"first", &mut reply).unwrap();
        client.push(&reply);
        let Established {
            transport: mut client,
            ..
        } = client.finish().unwrap().expect("the reply arrived whole");
        let mut data = Vec::new();
        client.open(&mut data).unwrap();
        assert_eq!(data, b"first");
    }
}

#[test]
fn a_key_holder_tries_each_candidate_until_one_decrypts() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &previous.public);
    for candidates in [[0, 1], [1, 0]] {
        let opened = open::<ingest::Limits>(&both, &hello, &candidates).unwrap();
        assert_eq!((opened.key, opened.hello.server), (1, previous.public));
    }
    assert!(open::<ingest::Limits>(&both, &hello, &[0]).is_none());
    assert!(open::<ingest::Limits>(&both, &hello, &[]).is_none());
}

#[test]
fn a_key_holder_answers_nothing_for_a_candidate_naming_no_key_or_a_key_twice() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &primary.public);
    assert!(open::<ingest::Limits>(&both, &hello, &[0]).is_some());
    for candidates in [&[0, 2][..], &[2, 0], &[u32::MAX, 0], &[0, 0], &[1, 0, 1]] {
        assert!(
            open::<ingest::Limits>(&both, &hello, candidates).is_none(),
            "{candidates:?}"
        );
    }
}

#[test]
fn a_key_holder_answers_nothing_for_a_hello_longer_than_any() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let keys = serving(&server_keys);
    let mut held = held(&hello);
    held.resize(HELLO + MAX_PADDING, 0);
    assert!(
        keys.open::<ingest::Limits>(&held, &[0], &random())
            .is_some()
    );
    held.push(0);
    assert!(
        keys.open::<ingest::Limits>(&held, &[0], &random())
            .is_none()
    );
}

#[test]
fn a_hello_to_neither_key_is_discarded() {
    let (client_keys, primary, previous, other) = (keys(), keys(), keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &other.public);
    let both = serving_both(&primary, &previous);
    assert!(open::<ingest::Limits>(&both, &hello, &[0, 1]).is_none());
}

#[test]
fn a_hello_hashes_alike_when_replayed_and_apart_to_each_key() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let hash = |hello: &[u8]| {
        open::<ingest::Limits>(&both, hello, &[0, 1])
            .unwrap()
            .hello
            .hash
    };
    let to = |server: &Keys| hello_to::<ingest::Limits>(&client_keys, &server.public).1;
    let (to_previous, to_primary) = (to(&previous), to(&primary));
    assert_eq!(hash(&to_previous), hash(&to_previous));
    assert_ne!(hash(&to_previous), hash(&to_primary));
}

#[test]
fn a_finished_client_verifies_what_is_macd_under_the_key_holders_response_key() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut handshake, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let reply = answer(&server_keys, &hello, &LIMITS).unwrap().answer.reply;
    handshake.push(&reply);
    let Established { limits, keys, .. } = handshake.finish().unwrap().unwrap();
    let mut client = IngestClient::new(limits, keys);
    let id = client.head(b"/a").unwrap();
    let mut sent = Vec::new();
    client.drain_output(&mut sent);
    let mut reader = MessageReader::new();
    reader.push(&sent);
    let request: Framed<v1::IngestClientMessage> = reader.next_framed().unwrap().unwrap();
    let hash = *blake3::hash(&request.bytes).as_bytes();

    let answer = Answer::Head(None).authenticate(&response_key(), id, &hash);
    let mut back = Vec::new();
    write_encoded(&mut back, answer.message()).unwrap();
    let mac = v1::IngestServerMessage {
        body: Some(v1::ingest_server_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(answer.tag()),
        })),
    };
    write_message(&mut back, &mac).unwrap();
    client.push(&back);
    assert_eq!(
        client.next_event().unwrap(),
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}
