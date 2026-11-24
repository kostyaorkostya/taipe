use proptest::collection::vec;
use proptest::prelude::*;
use snow::Builder;
use taipe_wire::noise::{
    ClientHandshake, HandshakeError, Hello, KEY_LEN, Limits, ServerHandshake, ServerKey,
    ServerKeys, Transport, TransportError,
};
use taipe_wire::{ingest, query};
use zeroize::Zeroizing;

const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
const LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};

type Client = ClientHandshake<ingest::Limits>;
type Server = ServerHandshake<ingest::Limits>;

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

fn serving(keys: &Keys) -> ServerKeys {
    ServerKey::new(Zeroizing::new(keys.private)).into()
}

fn now() -> jiff::Timestamp {
    jiff::Timestamp::from_second(1_800_000_000).unwrap()
}

/// Runs a handshake between a client of `L`'s service that pins `pinned`
/// and a server of `ingest`, and returns the server's handshake once message
/// 1 has reached it.
fn hello_to<L: Limits>(
    client: &Keys,
    pinned: &[u8; KEY_LEN],
    server: &Keys,
) -> (ClientHandshake<L>, Server) {
    let (client, hello) = ClientHandshake::start(&client.private, pinned, now()).unwrap();
    let mut server = Server::new(&serving(server));
    server.push(&hello);
    (client, server)
}

/// Returns both ends of an established session, the server's first frame of
/// `first` having arrived with its reply.
fn established(first: &[u8]) -> (Transport, Transport, Vec<u8>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    assert!(matches!(
        server.hello(),
        Hello::Arrived { key, timestamp, .. } if key == client_keys.public && timestamp == now()
    ));
    let (mut server, mut reply) = server.accept(&LIMITS).unwrap();
    server.seal(first, &mut reply).unwrap();
    client.push(&reply);
    let (mut client, limits) = client.finish().unwrap().expect("the reply arrived whole");
    assert_eq!(limits, LIMITS);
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
    let (mut client, server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    let (_, reply) = server.accept(&LIMITS).unwrap();
    client.push(&reply[..reply.len() - 1]);
    assert!(client.finish().unwrap().is_none());
    client.push(&reply[reply.len() - 1..]);
    assert!(client.finish().unwrap().is_some());
}

#[test]
fn a_hello_for_another_service_is_discarded() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut server) =
        hello_to::<query::Limits>(&client_keys, &server_keys.public, &server_keys);
    assert_eq!(server.hello(), Hello::Discarding);
    server.push(b"anything more");
    assert_eq!(server.hello(), Hello::Discarding);
    assert!(server.accept(&LIMITS).is_err());
}

/// The length is masked with the pinned key, so this server reads a garbage
/// length and waits for that many bytes before it can fail to decrypt them.
#[test]
fn a_hello_to_another_servers_key_is_never_accepted() {
    let (client_keys, server_keys, other) = (keys(), keys(), keys());
    let (_, mut server) = hello_to::<ingest::Limits>(&client_keys, &other.public, &server_keys);
    for _ in 0..u16::MAX {
        assert!(!matches!(server.hello(), Hello::Arrived { .. }));
        if server.hello() == Hello::Discarding {
            return;
        }
        server.push(&[0]);
    }
    assert_eq!(server.hello(), Hello::Discarding);
}

#[test]
fn bytes_after_the_hello_are_discarded_with_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    assert!(matches!(server.hello(), Hello::Arrived { .. }));
    server.push(b"x");
    assert_eq!(server.hello(), Hello::Discarding);
}

#[test]
fn a_refused_hello_is_discarded() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    server.refuse();
    assert_eq!(server.hello(), Hello::Discarding);
    assert!(server.accept(&LIMITS).is_err());
}

#[test]
fn hellos_vary_in_length() {
    let (client_keys, server_keys) = (keys(), keys());
    let lengths: std::collections::BTreeSet<usize> = (0..16)
        .map(|_| {
            Client::start(&client_keys.private, &server_keys.public, now())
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
        let (_, hello) = Client::start(&client_keys.private, &server_keys.public, now()).unwrap();
        hello[31] >> 6
    });
    for bit in [0, 1] {
        let set = high.iter().filter(|high| *high >> bit & 1 == 1).count();
        assert!(set > 0 && set < high.len(), "bit {bit} set in {set} of 128");
    }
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
    let (_, longest) = (0..64)
        .map(|_| {
            Client::start(&keys().private, &server_keys.public, now())
                .unwrap()
                .1
                .len()
        })
        .fold((0, 0), |(_, longest), len| (0, longest.max(len)));
    let mut server = Server::new(&serving(&server_keys));
    server.push(&header(&server_keys.public, u16::MAX));
    assert_eq!(server.hello(), Hello::Discarding);
    let mut server = Server::new(&serving(&server_keys));
    let fits = u16::try_from(longest - KEY_LEN - 2).unwrap();
    server.push(&header(&server_keys.public, fits));
    assert_eq!(server.hello(), Hello::Pending);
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
    let (mut client, server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    let (_, reply) = server.accept(&LIMITS).unwrap();
    client.push(&reply);
    assert!(client.finish().unwrap().is_some());
    assert!(client.finish().is_err());
}

#[test]
fn a_tampered_reply_fails_to_decrypt() {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, server) =
        hello_to::<ingest::Limits>(&client_keys, &server_keys.public, &server_keys);
    let (_, mut reply) = server.accept(&LIMITS).unwrap();
    let last = reply.len() - 1;
    reply[last] ^= 1;
    client.push(&reply);
    assert!(matches!(client.finish(), Err(HandshakeError::Noise(_))));
}

#[test]
fn hello_lengths_are_bounded_by_the_shortest_and_longest_hello() {
    let server_keys = keys();
    let key = serving(&server_keys);
    for (rest, expected) in [
        (1271, Hello::Discarding),
        (1272, Hello::Pending),
        (2295, Hello::Pending),
        (2296, Hello::Discarding),
    ] {
        let mut server = Server::new(&key);
        server.push(&header(&server_keys.public, rest));
        assert_eq!(server.hello(), expected, "a rest of {rest} bytes");
    }
}

/// Runs a handshake of `L`'s service whose reply announces `limits`, and
/// returns the reply with what the client makes of it.
fn announce<L: Limits>(limits: &L) -> (Vec<u8>, Result<L, HandshakeError>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, hello) =
        ClientHandshake::<L>::start(&client_keys.private, &server_keys.public, now()).unwrap();
    let mut server = ServerHandshake::<L>::new(&serving(&server_keys));
    server.push(&hello);
    let (_, reply) = server.accept(limits).unwrap();
    client.push(&reply);
    let read = client
        .finish()
        .map(|finished| finished.expect("the reply arrived whole").1);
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
        ingest.iter().all(|rest| (1164..=2187).contains(rest)),
        "{ingest:?}"
    );
    let query = reply_rests(&QUERY_LIMITS);
    assert!(query.len() > 1, "{query:?}");
    assert!(
        query.iter().all(|rest| (1156..=2179).contains(rest)),
        "{query:?}"
    );
}

/// Returns what a client of `L`'s service makes of a reply whose header says
/// its rest is `rest` bytes: whether it waits for the rest, or why it fails.
fn reply_header_to<L: Limits>(rest: u16) -> Result<(), HandshakeError> {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, _) =
        ClientHandshake::<L>::start(&client_keys.private, &server_keys.public, now()).unwrap();
    client.push(&header(&server_keys.public, rest));
    client.finish().map(|finished| assert!(finished.is_none()))
}

#[test]
fn reply_lengths_are_bounded_by_each_services_shortest_and_longest_reply() {
    for (rest, waits) in [(1163, false), (1164, true), (2187, true), (2188, false)] {
        let read = reply_header_to::<ingest::Limits>(rest);
        assert_eq!(read.is_ok(), waits, "an ingest reply's rest of {rest}");
        assert!(read.is_ok() || matches!(read, Err(HandshakeError::Malformed)));
    }
    for (rest, waits) in [(1155, false), (1156, true), (2179, true), (2180, false)] {
        let read = reply_header_to::<query::Limits>(rest);
        assert_eq!(read.is_ok(), waits, "a query reply's rest of {rest}");
        assert!(read.is_ok() || matches!(read, Err(HandshakeError::Malformed)));
    }
}

#[test]
fn a_hello_arriving_a_byte_at_a_time_arrives() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) = Client::start(&client_keys.private, &server_keys.public, now()).unwrap();
    let mut server = Server::new(&serving(&server_keys));
    for (i, byte) in hello.iter().enumerate() {
        assert_eq!(server.hello(), Hello::Pending, "before byte {i}");
        server.push(std::slice::from_ref(byte));
    }
    assert!(matches!(
        server.hello(),
        Hello::Arrived { key, timestamp, .. } if key == client_keys.public && timestamp == now()
    ));
}

fn hash_of(server: &Server) -> [u8; 32] {
    match server.hello() {
        Hello::Arrived { hash, .. } => hash,
        other => panic!("no hello arrived: {other:?}"),
    }
}

#[test]
fn hellos_differ_in_their_hash_and_a_replay_repeats_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let server = || Server::new(&serving(&server_keys));
    let hello = || {
        Client::start(&client_keys.private, &server_keys.public, now())
            .unwrap()
            .1
    };
    let (first, second) = (hello(), hello());
    let (mut a, mut b, mut replayed) = (server(), server(), server());
    a.push(&first);
    b.push(&second);
    replayed.push(&first);
    assert_ne!(hash_of(&a), hash_of(&b));
    assert_eq!(hash_of(&a), hash_of(&replayed));
}

fn serving_both(primary: &Keys, previous: &Keys) -> ServerKeys {
    ServerKeys::new(vec![
        ServerKey::new(Zeroizing::new(primary.private)),
        ServerKey::new(Zeroizing::new(previous.private)),
    ])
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
fn a_hello_to_each_key_arrives_through_it_and_completes() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    for pinned in [&primary, &previous] {
        let (mut client, hello) =
            Client::start(&client_keys.private, &pinned.public, now()).unwrap();
        let mut server = Server::new(&both);
        server.push(&hello);
        assert!(matches!(
            server.hello(),
            Hello::Arrived { key, server, .. }
                if key == client_keys.public && server == pinned.public
        ));
        let (mut server, mut reply) = server.accept(&LIMITS).unwrap();
        server.seal(b"first", &mut reply).unwrap();
        client.push(&reply);
        let (mut client, _) = client.finish().unwrap().expect("the reply arrived whole");
        let mut data = Vec::new();
        client.open(&mut data).unwrap();
        assert_eq!(data, b"first");
    }
}

#[test]
fn a_hello_to_neither_key_is_discarded() {
    let (client_keys, primary, previous, other) = (keys(), keys(), keys(), keys());
    let (_, hello) = Client::start(&client_keys.private, &other.public, now()).unwrap();
    let mut server = Server::new(&serving_both(&primary, &previous));
    server.push(&hello);
    let longest = [&primary, &previous]
        .map(|key| wire_len_to(&key.public, &hello))
        .into_iter()
        .max()
        .unwrap();
    for _ in hello.len()..longest {
        assert!(!matches!(server.hello(), Hello::Arrived { .. }));
        server.push(&[0]);
    }
    assert_eq!(server.hello(), Hello::Discarding);
}

#[test]
fn a_hello_arrives_whatever_length_it_has_under_the_other_key() {
    let (client_keys, pinned) = (keys(), keys());
    let (_, hello) = Client::start(&client_keys.private, &pinned.public, now()).unwrap();
    let shorter = decoy(&pinned, &hello, |decoy, real| decoy < real);
    let longer = decoy(&pinned, &hello, |decoy, real| decoy > real);
    for decoy in [&shorter, &longer] {
        for keys in [serving_both(decoy, &pinned), serving_both(&pinned, decoy)] {
            let mut whole = Server::new(&keys);
            whole.push(&hello);
            let mut bytewise = Server::new(&keys);
            for byte in &hello {
                assert_eq!(bytewise.hello(), Hello::Pending);
                bytewise.push(std::slice::from_ref(byte));
            }
            for server in [whole, bytewise] {
                assert!(matches!(
                    server.hello(),
                    Hello::Arrived { server, .. } if server == pinned.public
                ));
            }
        }
    }
}

#[test]
fn bytes_after_a_hello_rule_out_its_key_while_another_waits() {
    let (client_keys, pinned) = (keys(), keys());
    let (_, hello) = Client::start(&client_keys.private, &pinned.public, now()).unwrap();
    let longer = decoy(&pinned, &hello, |decoy, real| decoy > real);
    let mut server = Server::new(&serving_both(&pinned, &longer));
    let mut sent = hello.clone();
    sent.push(0);
    server.push(&sent);
    assert_eq!(server.hello(), Hello::Pending);
    server.push(&vec![0; wire_len_to(&longer.public, &hello) - sent.len()]);
    assert_eq!(server.hello(), Hello::Discarding);
}

#[test]
fn a_hello_hashes_alike_when_replayed_and_apart_to_each_key() {
    let (client_keys, primary, previous) = (keys(), keys(), keys());
    let both = serving_both(&primary, &previous);
    let arrived = |hello: &[u8]| {
        let mut server = Server::new(&both);
        server.push(hello);
        hash_of(&server)
    };
    let to = |server: &Keys| {
        Client::start(&client_keys.private, &server.public, now())
            .unwrap()
            .1
    };
    let (to_previous, to_primary) = (to(&previous), to(&primary));
    assert_eq!(arrived(&to_previous), arrived(&to_previous));
    assert_ne!(arrived(&to_previous), arrived(&to_primary));
}

#[test]
fn server_keys_list_the_primary_then_the_previous_ones() {
    let (primary, previous) = (keys(), keys());
    let both = serving_both(&primary, &previous);
    assert_eq!(both.primary().public(), &primary.public);
    let listed: Vec<_> = both.previous().iter().map(|key| *key.public()).collect();
    assert_eq!(listed, [previous.public]);
    let alone = serving(&primary);
    assert_eq!(alone.primary().public(), &primary.public);
    assert!(alone.previous().is_empty());
}
