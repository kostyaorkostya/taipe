#![no_main]

use std::rc::Rc;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use snow::Builder;
use taipe_core::clock::Instant;
use taipe_fuzz::Repeating;
use taipe_roles::key_holder::{Handshake, Handshaken, Server};
use taipe_wire::Random;
use taipe_wire::auth::{ConnectionKeyRoot, ConnectionKeys, RequestKey, ResponseKey, TicketKey};
use taipe_wire::ingest;
use taipe_wire::noise::{
    ClientHandshake, Established, HelloReader, KEY_LEN, ServerKey, ServerKeys, StartNonce,
    Transport,
};
use zeroize::Zeroizing;

const LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
/// The length of a hello's Noise message.
const NOISE_HELLO: usize = 1306;
/// The longest hello: its Noise message and the most padding.
const LONGEST_HELLO: usize = NOISE_HELLO + 1023;

struct Keys {
    private: [u8; KEY_LEN],
    public: [u8; KEY_LEN],
}

fn keys() -> Keys {
    let pair = Builder::new("Noise_IK_25519_ChaChaPoly_BLAKE2s".parse().unwrap())
        .generate_keypair()
        .unwrap();
    Keys {
        private: pair.private.try_into().unwrap(),
        public: pair.public.try_into().unwrap(),
    }
}

static SERVER: LazyLock<Keys> = LazyLock::new(keys);
static PREVIOUS: LazyLock<Keys> = LazyLock::new(keys);
static CLIENT: LazyLock<Keys> = LazyLock::new(keys);
/// A key holder of the ingest listener holding the server's key and its
/// previous one.
static KEY_HOLDER: LazyLock<Server<ingest::Limits>> = LazyLock::new(|| {
    Server::new(
        ServerKeys::new(vec![
            ServerKey::new(Zeroizing::new(SERVER.private)),
            ServerKey::new(Zeroizing::new(PREVIOUS.private)),
        ]),
        TicketKey::new(Zeroizing::new([5; TicketKey::LEN])),
        ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN])),
        LIMITS,
        Duration::from_secs(1800),
        Arc::new(Repeating::default()),
    )
    .unwrap()
});
/// A genuine hello to each of the server's keys, built once: making one
/// draws ML-KEM and Elligator2 keys, which would dominate every run.
static HELLOS: LazyLock<[Vec<u8>; 2]> = LazyLock::new(|| {
    let random = Arc::new(Repeating::default());
    [&*SERVER, &*PREVIOUS].map(|server| {
        ClientHandshake::<ingest::Limits>::start(
            &CLIENT.private,
            &server.public,
            jiff::Timestamp::now(),
            random.clone(),
        )
        .unwrap()
        .1
    })
});

/// Applies the operations in `ops` to `bytes`, three bytes each: what to do,
/// then where, as a big-endian `u16`. Flipping, truncating and appending
/// cover every way a frame can arrive damaged.
fn mutate(bytes: &mut Vec<u8>, ops: &[u8]) {
    for op in ops.chunks_exact(3) {
        let at = usize::from(u16::from_be_bytes([op[1], op[2]]));
        match op[0] % 4 {
            0 if !bytes.is_empty() => {
                let at = at % bytes.len();
                bytes[at] ^= 1 << (op[0] / 4 % 8);
            }
            1 => bytes.truncate(at),
            2 => bytes.push(op[1]),
            _ => {}
        }
    }
}

// The first byte holds the mode in bits 0–1 and the size of the pieces input
// arrives in above them. The modes are a front's hello reader fed raw bytes,
// fed a genuine hello to either key, and a session's genuine frames mutated.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let piece = usize::from(control >> 2) + 1;
    match control & 3 {
        0 => raw_hello(rest, piece),
        1 => genuine_hello(rest, piece),
        _ => mutated_frames(rest, piece),
    }
});

/// Checks what the reader holds of `bytes`: everything so far, the
/// representative decoded once a hello's Noise message has arrived, until
/// it is more than the longest hello.
fn raw_hello(bytes: &[u8], piece: usize) {
    let mut reader = HelloReader::default();
    let mut read = 0;
    for chunk in bytes.chunks(piece) {
        read += chunk.len();
        reader.push(chunk);
        assert_eq!(reader.is_discarding(), read > LONGEST_HELLO);
        assert_eq!(
            reader.is_reached(),
            (NOISE_HELLO..=LONGEST_HELLO).contains(&read)
        );
        if reader.is_reached() {
            assert_eq!(reader.held()[KEY_LEN..], bytes[KEY_LEN..read]);
        } else if !reader.is_discarding() {
            assert_eq!(reader.held(), &bytes[..read]);
        }
    }
}

/// Reads `input` as a byte whose low bit picks the hello, and plays a front
/// with its key holder: the first call, under both keys, once the Noise
/// message has arrived, with the bytes so far, and if the key holder finds
/// the hello longer, a second, under the key it names, once the hello is
/// whole. Checks that the hello is answered however it is cut.
fn genuine_hello(input: &[u8], piece: usize) {
    let Some(&which) = input.first() else {
        return;
    };
    let which = usize::from(which & 1);
    let hello = &HELLOS[which];
    let mut reader = HelloReader::default();
    let mut chunks = hello.chunks(piece);
    while !reader.is_reached() {
        reader.push(
            chunks
                .next()
                .expect("a whole hello holds its Noise message"),
        );
    }
    let candidates = match call(&reader, vec![0, 1]) {
        Handshaken::Answered { .. } => {
            assert_eq!(reader.held().len(), hello.len());
            return;
        }
        Handshaken::Longer { key, len } => {
            assert_eq!((key, len), (u32::try_from(which).unwrap(), hello.len()));
            reader.told(len);
            vec![key]
        }
    };
    for chunk in chunks {
        assert!(!reader.is_whole());
        reader.push(chunk);
    }
    assert!(reader.is_whole());
    assert!(matches!(
        call(&reader, candidates),
        Handshaken::Answered { .. }
    ));
}

/// Asks the key holder to answer what `reader` holds under `candidates`.
fn call(reader: &HelloReader, candidates: Vec<u32>) -> Handshaken {
    let request = Handshake {
        hello: reader.held().to_vec(),
        candidates,
    };
    KEY_HOLDER
        .handshake(&request, Instant::from_nanos(0))
        .expect("a genuine hello opens")
}

/// Reads `input` as a byte giving how many of the rest are data, the data,
/// cut into writes at each zero byte, then the mutations of the frames.
fn mutated_frames(input: &[u8], piece: usize) {
    let [split, rest @ ..] = input else {
        return;
    };
    let (data, ops) = rest.split_at(usize::from(*split).min(rest.len()));
    let (mut client, mut server) = session();
    let mut frames = Vec::new();
    for write in data.split(|&byte| byte == 0) {
        client.seal(write, &mut frames).unwrap();
    }
    mutate(&mut frames, ops);
    let sent: Vec<u8> = data.iter().copied().filter(|&byte| byte != 0).collect();
    let mut opened = Vec::new();
    for chunk in frames.chunks(piece) {
        server.push(chunk);
        if server.open(&mut opened).is_err() {
            break;
        }
    }
    assert!(sent.starts_with(&opened), "only data that was sent opens");
}

/// Returns a client's and a server's ends of a fresh ingest session.
fn session() -> (Transport, Transport) {
    let random: Arc<dyn Random + Send + Sync> = Arc::new(Repeating::default());
    let (mut client, hello) = ClientHandshake::<ingest::Limits>::start(
        &CLIENT.private,
        &SERVER.public,
        jiff::Timestamp::now(),
        Arc::clone(&random),
    )
    .unwrap();
    let mut reader = HelloReader::default();
    reader.push(&hello);
    let answered = ServerKeys::from(ServerKey::new(Zeroizing::new(SERVER.private)))
        .open::<ingest::Limits>(reader.held(), &[0], &random)
        .unwrap()
        .reply(
            &LIMITS,
            &ConnectionKeys {
                request: RequestKey::new(Zeroizing::new([3; RequestKey::LEN])),
                response: ResponseKey::new(Zeroizing::new([4; ResponseKey::LEN])),
            },
            60_000_000_000,
            StartNonce([1; StartNonce::LEN]),
            &*random,
        )
        .unwrap();
    let (server, reply) = answered.answer.into_parts(Rc::new(random));
    client.push(&reply);
    let Established {
        transport: client, ..
    } = client.finish().unwrap().unwrap();
    (client, server)
}
