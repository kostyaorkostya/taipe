use proptest::collection::vec;
use proptest::prelude::*;
use snow::Builder;
use taipe_wire::noise::{
    ClientHandshake, Hello, KEY_LEN, MAX_FRAME_DATA, ServerHandshake, Transport, TransportError,
};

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
    let mut server = ServerHandshake::new("ingest", &server.private, &server.public).unwrap();
    server.push(&hello);
    (client, server)
}

/// Returns both ends of an established session, the server's first frame of
/// `first` having arrived with its reply.
fn established(first: &[u8]) -> (Transport, Transport, Vec<u8>) {
    let (client_keys, server_keys) = (keys(), keys());
    let (mut client, server) = hello_to(&client_keys, &server_keys.public, &server_keys, "ingest");
    assert_eq!(
        server.hello(),
        Hello::Arrived {
            key: client_keys.public,
            timestamp: now()
        }
    );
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

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn data_arrives_as_sent_whatever_the_stream_is_cut_into(
        writes in vec(vec(any::<u8>(), 0..2 * MAX_FRAME_DATA), 1..4),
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
