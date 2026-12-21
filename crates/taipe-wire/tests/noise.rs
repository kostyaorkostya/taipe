use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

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
    Answered, ClientHandshake, Established, HandshakeError, HelloReader, KEY_LEN, Limits, Reached,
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

/// Reads `hello` whole as a front holding only `server`'s public key does,
/// and returns what it passes on to the key holder.
fn reached(server: &Keys, hello: &[u8]) -> Reached {
    HelloReader::new(&[server.public])
        .push(hello)
        .expect("the hello reaches its length")
}

/// Answers `hello`, read whole by a front, as a key holder of `L`'s service
/// holding `server`'s key does.
fn answer<L: Limits>(server: &Keys, hello: &[u8], limits: &L) -> Option<Answered> {
    let reached = reached(server, hello);
    serving(server)
        .answer(
            &reached.hello,
            &reached.candidates,
            limits,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random(),
        )
        .unwrap()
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

/// The length is masked with the pinned key, so this front reads a garbage
/// length and waits for that many bytes before passing them on, and the key
/// holder then fails to decrypt them.
#[test]
fn a_hello_to_another_servers_key_is_never_answered() {
    let (client_keys, server_keys, other) = (keys(), keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &other.public);
    let mut reader = HelloReader::new(&[server_keys.public]);
    let mut reached = reader.push(&hello);
    for _ in 0..u16::MAX {
        if let Some(reached) = reached.take() {
            assert!(
                serving(&server_keys)
                    .answer(
                        &reached.hello,
                        &reached.candidates,
                        &LIMITS,
                        &connection_keys(),
                        LIFETIME,
                        START_NONCE,
                        &random()
                    )
                    .unwrap()
                    .is_none()
            );
        }
        if reader.is_discarding() {
            return;
        }
        reached = reader.push(&[0]);
    }
    assert!(reader.is_discarding());
}

#[test]
fn bytes_after_the_hello_rule_out_its_only_key() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    hello.push(b'x');
    let mut reader = HelloReader::new(&[server_keys.public]);
    assert_eq!(reader.push(&hello), None);
    assert!(reader.is_discarding());
}

#[test]
fn a_reader_that_passed_its_hello_on_with_no_key_left_discards_the_rest() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
    let mut reader = HelloReader::new(&[server_keys.public]);
    assert!(reader.push(&hello).is_some());
    assert!(reader.is_discarding());
    assert_eq!(reader.push(&hello), None);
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
    let reached = reached(&server_keys, &hello);
    let failing: Arc<dyn Random + Send + Sync> = Arc::new(Failing);
    assert!(matches!(
        serving(&server_keys).answer(
            &reached.hello,
            &reached.candidates,
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &failing,
        ),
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
    let reached = reached(&server_keys, &hello);
    let (mut ours, mut snows) = (0, 0);
    for draws in 0.. {
        let random: Arc<dyn Random + Send + Sync> = Arc::new(FailingAfter::new(draws));
        match serving(&server_keys).answer(
            &reached.hello,
            &reached.candidates,
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random,
        ) {
            Ok(answered) => {
                assert!(answered.is_some());
                break;
            }
            Err(HandshakeError::Random(_)) => ours += 1,
            Err(HandshakeError::Noise(snow::Error::Rng | snow::Error::Kem)) => snows += 1,
            Err(error) => panic!("{error}"),
        }
    }
    assert!(ours == 3 && snows >= 2, "{ours} {snows}");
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

/// Returns a header whose length field unmasks to `len` at a server whose
/// static public key is `server`.
fn header(server: &[u8; KEY_LEN], len: u16) -> Vec<u8> {
    let representative = [0x55; KEY_LEN];
    let mask = blake3::Hasher::new_derive_key("taipe hello length v1")
        .update(server)
        .update(&representative)
        .finalize();
    let len = len.to_be_bytes();
    let mut header = representative.to_vec();
    header.push(len[0] ^ mask.as_bytes()[0]);
    header.push(len[1] ^ mask.as_bytes()[1]);
    header
}

#[test]
fn a_hello_longer_than_any_is_discarded_from_its_header() {
    let server_keys = keys();
    let longest = (0..64)
        .map(|_| {
            Client::start(
                &keys().private,
                &server_keys.public,
                now(),
                Arc::new(OsRandom),
            )
            .unwrap()
            .1
            .len()
        })
        .max()
        .unwrap();
    let mut reader = HelloReader::new(&[server_keys.public]);
    assert_eq!(reader.push(&header(&server_keys.public, u16::MAX)), None);
    assert!(reader.is_discarding());
    let mut reader = HelloReader::new(&[server_keys.public]);
    let fits = u16::try_from(longest - KEY_LEN - 2).unwrap();
    assert_eq!(reader.push(&header(&server_keys.public, fits)), None);
    assert!(!reader.is_discarding());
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
    let last = reply.len() - 1;
    reply[last] ^= 1;
    client.push(&reply);
    assert!(matches!(client.finish(), Err(HandshakeError::Noise(_))));
}

#[test]
fn hello_lengths_are_bounded_by_the_shortest_and_longest_hello() {
    let server_keys = keys();
    for (rest, discarding) in [(1271, true), (1272, false), (2295, false), (2296, true)] {
        let mut reader = HelloReader::new(&[server_keys.public]);
        reader.push(&header(&server_keys.public, rest));
        assert_eq!(reader.is_discarding(), discarding, "a rest of {rest} bytes");
    }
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

/// Returns the rests of 32 replies of `L`'s service announcing `limits`.
fn reply_rests<L: Limits>(limits: &L) -> std::collections::BTreeSet<usize> {
    (0..32)
        .map(|_| announce(limits).0.len() - KEY_LEN - 2)
        .collect()
}

#[test]
fn replies_vary_in_length_between_their_services_shortest_and_longest() {
    let ingest = reply_rests(&LIMITS);
    assert!(ingest.len() > 1, "{ingest:?}");
    assert!(
        ingest.iter().all(|rest| (1244..=2267).contains(rest)),
        "{ingest:?}"
    );
    let query = reply_rests(&QUERY_LIMITS);
    assert!(query.len() > 1, "{query:?}");
    assert!(
        query.iter().all(|rest| (1236..=2259).contains(rest)),
        "{query:?}"
    );
}

/// Returns what a client of `L`'s service makes of a reply whose header says
/// its rest is `rest` bytes: whether it waits for the rest, or why it fails.
fn reply_header_to<L: Limits>(rest: u16) -> Result<(), HandshakeError> {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, _) = hello_to::<L>(&client_keys, &server_keys.public);
    client.push(&header(&server_keys.public, rest));
    client.finish().map(|finished| assert!(finished.is_none()))
}

#[test]
fn reply_lengths_are_bounded_by_each_services_shortest_and_longest_reply() {
    for (rest, waits) in [(1243, false), (1244, true), (2267, true), (2268, false)] {
        let read = reply_header_to::<ingest::Limits>(rest);
        assert_eq!(read.is_ok(), waits, "an ingest reply's rest of {rest}");
        assert!(read.is_ok() || matches!(read, Err(HandshakeError::Malformed)));
    }
    for (rest, waits) in [(1235, false), (1236, true), (2259, true), (2260, false)] {
        let read = reply_header_to::<query::Limits>(rest);
        assert_eq!(read.is_ok(), waits, "a query reply's rest of {rest}");
        assert!(read.is_ok() || matches!(read, Err(HandshakeError::Malformed)));
    }
}

#[test]
fn a_hello_arriving_a_byte_at_a_time_is_passed_on_with_its_last_byte() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = Client::start(
        &client_keys.private,
        &server_keys.public,
        now(),
        Arc::new(OsRandom),
    )
    .unwrap();
    let mut reader = HelloReader::new(&[server_keys.public]);
    let (last, before) = hello.split_last().unwrap();
    for (i, byte) in before.iter().enumerate() {
        assert_eq!(reader.push(std::slice::from_ref(byte)), None, "byte {i}");
    }
    assert_eq!(
        reader.push(std::slice::from_ref(last)),
        Some(reached(&server_keys, &hello))
    );
}

#[test]
fn a_reader_passes_a_hello_on_as_snow_reads_it_with_its_keys_index() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = Client::start(
        &client_keys.private,
        &server_keys.public,
        now(),
        Arc::new(OsRandom),
    )
    .unwrap();
    let reached = reached(&server_keys, &hello);
    assert_eq!(reached.candidates, [0]);
    assert_eq!(reached.hello.len(), hello.len() - 2);
    let point: [u8; KEY_LEN] = reached.hello[..KEY_LEN].try_into().unwrap();
    let representative: [u8; KEY_LEN] = hello[..KEY_LEN].try_into().unwrap();
    assert_eq!(elligator2::from_representative(&representative), point);
    assert_eq!(reached.hello[KEY_LEN..], hello[KEY_LEN + 2..]);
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

/// Returns the wire length `hello` has to a server whose static public key
/// is `server`, which is its true length only if the hello is to that key.
fn wire_len_to(server: &[u8; KEY_LEN], hello: &[u8]) -> usize {
    let mask = blake3::Hasher::new_derive_key("taipe hello length v1")
        .update(server)
        .update(&hello[..KEY_LEN])
        .finalize();
    let len = u16::from_be_bytes([
        hello[KEY_LEN] ^ mask.as_bytes()[0],
        hello[KEY_LEN + 1] ^ mask.as_bytes()[1],
    ]);
    KEY_LEN + 2 + usize::from(len)
}

/// Returns a hello from `client` to `pinned` whose wire length leaves room
/// for a [`decoy`] two bytes shorter and one two bytes longer.
fn hello_between_decoys(client: &Keys, pinned: &Keys) -> Vec<u8> {
    let room = KEY_LEN + 2 + 1274..=KEY_LEN + 2 + 2293;
    loop {
        let (_, hello) = hello_to::<ingest::Limits>(client, &pinned.public);
        if room.contains(&hello.len()) {
            return hello;
        }
    }
}

/// Returns a server key other than `pinned` under which `hello` has a wire
/// length a hello can have, and one that `fits` accepts given the hello's
/// true length.
fn decoy(pinned: &Keys, hello: &[u8], fits: impl Fn(usize, usize) -> bool) -> Keys {
    let plausible = KEY_LEN + 2 + 1272..=KEY_LEN + 2 + 2295;
    loop {
        let other = keys();
        let len = wire_len_to(&other.public, hello);
        if plausible.contains(&len) && fits(len, wire_len_to(&pinned.public, hello)) {
            return other;
        }
    }
}

#[test]
fn a_hello_to_each_key_is_answered_under_it_and_completes() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    for (index, pinned) in [&primary, &previous].into_iter().enumerate() {
        let (mut client, hello) = hello_to::<ingest::Limits>(&client_keys, &pinned.public);
        let reached = HelloReader::new(&[primary.public, previous.public])
            .push(&hello)
            .unwrap();
        assert!(reached.candidates.contains(&u32::try_from(index).unwrap()));
        let answered = both
            .answer(
                &reached.hello,
                &reached.candidates,
                &LIMITS,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &random(),
            )
            .unwrap()
            .unwrap();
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
    let reached = reached(&previous, &hello);
    for candidates in [[0, 1], [1, 0]] {
        let answered = both
            .answer(
                &reached.hello,
                &candidates,
                &LIMITS,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &random(),
            )
            .unwrap();
        assert_eq!(answered.unwrap().hello.server, previous.public);
    }
    assert!(
        both.answer(
            &reached.hello,
            &[0],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random()
        )
        .unwrap()
        .is_none()
    );
    assert!(
        both.answer(
            &reached.hello,
            &[],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn a_key_holder_answers_nothing_for_a_candidate_naming_no_key_or_a_key_twice() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &primary.public);
    let reached = reached(&primary, &hello);
    assert!(
        both.answer(
            &reached.hello,
            &[0],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random()
        )
        .unwrap()
        .is_some()
    );
    for candidates in [&[0, 2][..], &[2, 0], &[u32::MAX, 0], &[0, 0], &[1, 0, 1]] {
        assert!(
            both.answer(
                &reached.hello,
                candidates,
                &LIMITS,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &random()
            )
            .unwrap()
            .is_none(),
            "{candidates:?}"
        );
    }
}

#[test]
fn a_key_holder_answers_nothing_for_a_hello_longer_than_any() {
    let (client_keys, server_keys) = (keys(), keys());
    let mut reached = loop {
        let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &server_keys.public);
        let reached = reached(&server_keys, &hello);
        if reached.hello.len() < KEY_LEN + 2295 {
            break reached;
        }
    };
    reached.hello.resize(KEY_LEN + 2295, 0);
    let keys = serving(&server_keys);
    assert!(
        keys.answer(
            &reached.hello,
            &[0],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random()
        )
        .unwrap()
        .is_none()
    );
    reached.hello.push(0);
    assert!(
        keys.answer(
            &reached.hello,
            &[0],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn a_hello_to_neither_key_is_discarded() {
    let (client_keys, primary, previous, other) = (keys(), keys(), keys(), keys());
    let (_, hello) = hello_to::<ingest::Limits>(&client_keys, &other.public);
    let both = serving_both(&primary, &previous);
    let mut reader = HelloReader::new(&[primary.public, previous.public]);
    let longest = [&primary, &previous]
        .map(|key| wire_len_to(&key.public, &hello))
        .into_iter()
        .max()
        .unwrap();
    let mut reached = reader.push(&hello);
    for _ in hello.len()..longest {
        if let Some(reached) = reached.take() {
            assert!(
                both.answer(
                    &reached.hello,
                    &reached.candidates,
                    &LIMITS,
                    &connection_keys(),
                    LIFETIME,
                    START_NONCE,
                    &random()
                )
                .unwrap()
                .is_none()
            );
        }
        reached = reader.push(&[0]);
    }
    assert!(reader.is_discarding());
}

#[test]
fn a_hello_is_passed_on_whatever_length_it_has_under_the_other_key() {
    let (client_keys, pinned) = (keys(), keys());
    let hello = hello_between_decoys(&client_keys, &pinned);
    let shorter = decoy(&pinned, &hello, |decoy, real| decoy + 1 < real);
    let longer = decoy(&pinned, &hello, |decoy, real| decoy > real + 1);
    for decoy in [&shorter, &longer] {
        for publics in [[decoy.public, pinned.public], [pinned.public, decoy.public]] {
            let real = u32::from(publics[1] == pinned.public);
            let mut whole = HelloReader::new(&publics);
            assert_eq!(whole.push(&hello).unwrap().candidates, [real]);
            let mut bytewise = HelloReader::new(&publics);
            let passed: Vec<_> = hello
                .iter()
                .filter_map(|byte| bytewise.push(std::slice::from_ref(byte)))
                .collect();
            assert_eq!(passed.last().unwrap().candidates, [real]);
            assert_eq!(
                passed.len(),
                if decoy.public == shorter.public { 2 } else { 1 }
            );
        }
    }
}

#[test]
fn bytes_after_a_hello_rule_out_its_key_while_another_waits() {
    let (client_keys, pinned) = (keys(), keys());
    let hello = hello_between_decoys(&client_keys, &pinned);
    let longer = decoy(&pinned, &hello, |decoy, real| decoy > real + 1);
    let mut reader = HelloReader::new(&[pinned.public, longer.public]);
    let mut sent = hello.clone();
    sent.push(0);
    assert_eq!(reader.push(&sent), None);
    assert!(!reader.is_discarding());
    let reached = reader
        .push(&vec![0; wire_len_to(&longer.public, &hello) - sent.len()])
        .unwrap();
    assert_eq!(reached.candidates, [1]);
    assert!(reader.is_discarding());
}

#[test]
fn a_hello_hashes_alike_when_replayed_and_apart_to_each_key() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let hash = |server: &Keys, hello: &[u8]| {
        let reached = reached(server, hello);
        both.answer(
            &reached.hello,
            &[0, 1],
            &LIMITS,
            &connection_keys(),
            LIFETIME,
            START_NONCE,
            &random(),
        )
        .unwrap()
        .unwrap()
        .hello
        .hash
    };
    let to = |server: &Keys| hello_to::<ingest::Limits>(&client_keys, &server.public).1;
    let (to_previous, to_primary) = (to(&previous), to(&primary));
    assert_eq!(hash(&previous, &to_previous), hash(&previous, &to_previous));
    assert_ne!(hash(&previous, &to_previous), hash(&primary, &to_primary));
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
