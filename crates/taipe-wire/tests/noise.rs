use proptest::collection::vec;
use proptest::prelude::*;
use snow::Builder;
use taipe_wire::noise::{
    ClientHandshake, Hello, KEY_LEN, ServerHandshake, ServerKey, Transport, TransportError,
};
use zeroize::Zeroizing;

const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";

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

fn now() -> jiff::Timestamp {
    jiff::Timestamp::from_second(1_800_000_000).unwrap()
}

/// Runs a handshake between a client of `client_service` that pins
/// `pinned` and a server of `ingest`, and returns the server's handshake once
/// message 1 has reached it.
fn hello_to(
    client: &Keys,
    pinned: &[u8; KEY_LEN],
    server: &Keys,
    client_service: &str,
) -> (ClientHandshake, ServerHandshake) {
    let (client, hello) =
        ClientHandshake::start(client_service, &client.private, pinned, now()).unwrap();
    let mut server =
        ServerHandshake::new("ingest", &ServerKey::new(Zeroizing::new(server.private)));
    server.push(&hello);
    (client, server)
}

/// Returns both ends of an established session, the server's first frame of
/// `first` having arrived with its reply.
fn established(first: &[u8]) -> (Transport, Transport, Vec<u8>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    assert!(matches!(
        server.hello(),
        Hello::Arrived { key, timestamp, .. } if key == client_keys.public && timestamp == now()
    ));
    let (mut server, mut reply) = server.accept().unwrap();
    server.seal(first, &mut reply).unwrap();
    client.push(&reply);
    let mut client = client.finish().unwrap().expect("the reply arrived whole");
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
    let (mut client, server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    let (_, reply) = server.accept().unwrap();
    client.push(&reply[..reply.len() - 1]);
    assert!(client.finish().unwrap().is_none());
    client.push(&reply[reply.len() - 1..]);
    assert!(client.finish().unwrap().is_some());
}

#[test]
fn a_hello_for_another_service_is_discarded() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut server) = hello_to(&client_keys, &server_keys.public, &server_keys, "query");
    assert_eq!(server.hello(), Hello::Discarding);
    server.push(b"anything more");
    assert_eq!(server.hello(), Hello::Discarding);
    assert!(server.accept().is_err());
}

/// The length is masked with the pinned key, so this server reads a garbage
/// length and waits for that many bytes before it can fail to decrypt them.
#[test]
fn a_hello_to_another_servers_key_is_never_accepted() {
    let (client_keys, server_keys, other) = (keys(), keys(), keys());
    let (_, mut server) = hello_to(&client_keys, &other.public, &server_keys, "ingest");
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
    let (_, mut server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    assert!(matches!(server.hello(), Hello::Arrived { .. }));
    server.push(b"x");
    assert_eq!(server.hello(), Hello::Discarding);
}

#[test]
fn a_refused_hello_is_discarded() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, mut server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    server.refuse();
    assert_eq!(server.hello(), Hello::Discarding);
    assert!(server.accept().is_err());
}

#[test]
fn hellos_vary_in_length() {
    let (client_keys, server_keys) = (keys(), keys());
    let lengths: std::collections::BTreeSet<usize> = (0..16)
        .map(|_| {
            ClientHandshake::start("ingest", &client_keys.private, &server_keys.public, now())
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
    let high: Vec<u8> = (0..128)
        .map(|_| {
            let (_, hello) =
                ClientHandshake::start("ingest", &client_keys.private, &server_keys.public, now())
                    .unwrap();
            hello[31] >> 6
        })
        .collect();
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
        Err(TransportError::Noise(_))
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
            ClientHandshake::start("ingest", &keys().private, &server_keys.public, now())
                .unwrap()
                .1
                .len()
        })
        .fold((0, 0), |(_, longest), len| (0, longest.max(len)));
    let mut server = ServerHandshake::new(
        "ingest",
        &ServerKey::new(Zeroizing::new(server_keys.private)),
    );
    server.push(&header(&server_keys.public, u16::MAX));
    assert_eq!(server.hello(), Hello::Discarding);
    let mut server = ServerHandshake::new(
        "ingest",
        &ServerKey::new(Zeroizing::new(server_keys.private)),
    );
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
    let (mut client, server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    let (_, reply) = server.accept().unwrap();
    client.push(&reply);
    assert!(client.finish().unwrap().is_some());
    assert!(client.finish().is_err());
}

#[test]
fn hello_lengths_are_bounded_by_the_shortest_and_longest_hello() {
    let server_keys = keys();
    let key = ServerKey::new(Zeroizing::new(server_keys.private));
    for (rest, expected) in [
        (1271, Hello::Discarding),
        (1272, Hello::Pending),
        (2295, Hello::Pending),
        (2296, Hello::Discarding),
    ] {
        let mut server = ServerHandshake::new("ingest", &key);
        server.push(&header(&server_keys.public, rest));
        assert_eq!(server.hello(), expected, "a rest of {rest} bytes");
    }
}

#[test]
fn a_hello_arriving_a_byte_at_a_time_arrives() {
    let (client_keys, server_keys) = (keys(), keys());
    let (_, hello) =
        ClientHandshake::start("ingest", &client_keys.private, &server_keys.public, now()).unwrap();
    let mut server = ServerHandshake::new(
        "ingest",
        &ServerKey::new(Zeroizing::new(server_keys.private)),
    );
    for (i, byte) in hello.iter().enumerate() {
        assert_eq!(server.hello(), Hello::Pending, "before byte {i}");
        server.push(std::slice::from_ref(byte));
    }
    assert!(matches!(
        server.hello(),
        Hello::Arrived { key, timestamp, .. } if key == client_keys.public && timestamp == now()
    ));
}

fn hash_of(server: &ServerHandshake) -> [u8; 32] {
    match server.hello() {
        Hello::Arrived { hash, .. } => hash,
        other => panic!("no hello arrived: {other:?}"),
    }
}

#[test]
fn hellos_differ_in_their_hash_and_a_replay_repeats_it() {
    let (client_keys, server_keys) = (keys(), keys());
    let server = || {
        ServerHandshake::new(
            "ingest",
            &ServerKey::new(Zeroizing::new(server_keys.private)),
        )
    };
    let hello = || {
        ClientHandshake::start("ingest", &client_keys.private, &server_keys.public, now())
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
