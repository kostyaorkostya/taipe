#![no_main]

use std::fmt::Debug;
use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use snow::Builder;
use taipe_wire::noise::{
    ClientHandshake, Hello, KEY_LEN, Limits, ServerHandshake, ServerKey, ServerKeys, Transport,
};
use taipe_wire::{ingest, query};
use zeroize::Zeroizing;

const INGEST: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
const QUERY: query::Limits = query::Limits { max_in_flight: 3 };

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
static KEYS: LazyLock<ServerKeys> = LazyLock::new(|| {
    ServerKeys::new(vec![
        ServerKey::new(Zeroizing::new(SERVER.private)),
        ServerKey::new(Zeroizing::new(PREVIOUS.private)),
    ])
});
/// A genuine hello to each of the server's keys, built once: making one
/// draws ML-KEM and Elligator2 keys, which would dominate every run.
static HELLOS: LazyLock<[(Vec<u8>, [u8; KEY_LEN]); 2]> = LazyLock::new(|| {
    [&*SERVER, &*PREVIOUS].map(|server| {
        let hello = ClientHandshake::<ingest::Limits>::start(
            &CLIENT.private,
            &server.public,
            jiff::Timestamp::now(),
        )
        .unwrap()
        .1;
        (hello, server.public)
    })
});

/// Applies the operations in `ops` to `bytes`, three bytes each: what to do,
/// then where, as a big-endian `u16`. Flipping, truncating and appending
/// cover every way a hello or a frame can arrive damaged.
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

/// Pushes `bytes` into `push` in pieces of `piece` bytes.
fn deliver(bytes: &[u8], piece: usize, mut push: impl FnMut(&[u8])) {
    for chunk in bytes.chunks(piece) {
        push(chunk);
    }
}

// The first byte holds the mode in bits 0–1 and the size of the pieces input
// arrives in above them. The modes are a server handshake fed raw bytes, a
// genuine hello to either of the server's keys mutated, a session's genuine
// frames mutated, and a client handshake fed raw bytes as message 2.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let piece = usize::from(control >> 2) + 1;
    match control & 3 {
        0 => raw_hello(rest, piece),
        1 => mutated_hello(rest, piece),
        2 => mutated_frames(rest, piece),
        _ => raw_reply(rest, piece),
    }
});

fn raw_hello(bytes: &[u8], piece: usize) {
    let mut server = ServerHandshake::<ingest::Limits>::new(&KEYS);
    deliver(bytes, piece, |chunk| {
        server.push(chunk);
        assert!(!matches!(server.hello(), Hello::Arrived { .. }));
    });
}

/// Reads `input` as a byte whose low bit picks the hello, then the
/// mutations of the hello.
fn mutated_hello(input: &[u8], piece: usize) {
    let Some((&which, ops)) = input.split_first() else {
        return;
    };
    let (genuine, pinned) = &HELLOS[usize::from(which & 1)];
    let mut hello = genuine.clone();
    mutate(&mut hello, ops);
    let mut server = ServerHandshake::<ingest::Limits>::new(&KEYS);
    deliver(&hello, piece, |chunk| server.push(chunk));
    if let Hello::Arrived { server, .. } = server.hello() {
        assert_eq!(hello, *genuine, "only the genuine hello arrives");
        assert_eq!(server, *pinned, "a hello arrives through the key it was to");
    }
}

/// Reads `input` as a byte whose low bit picks the service, a byte giving
/// how many of the rest are data, the data, cut into writes at each zero
/// byte, then the mutations of the frames.
fn mutated_frames(input: &[u8], piece: usize) {
    let [service, split, rest @ ..] = input else {
        return;
    };
    let (data, ops) = rest.split_at(usize::from(*split).min(rest.len()));
    let (mut client, mut server) = if service & 1 == 0 {
        session(&INGEST)
    } else {
        session(&QUERY)
    };
    let mut frames = Vec::new();
    for write in data.split(|&byte| byte == 0) {
        client.seal(write, &mut frames).unwrap();
    }
    mutate(&mut frames, ops);
    let sent: Vec<u8> = data.iter().copied().filter(|&byte| byte != 0).collect();
    let mut opened = Vec::new();
    let mut failed = false;
    deliver(&frames, piece, |chunk| {
        if !failed {
            server.push(chunk);
            failed = server.open(&mut opened).is_err();
        }
    });
    assert!(sent.starts_with(&opened), "only data that was sent opens");
}

/// Reads `input` as a byte whose low bit picks the service, then the bytes
/// its client reads as message 2.
fn raw_reply(input: &[u8], piece: usize) {
    let Some((&service, bytes)) = input.split_first() else {
        return;
    };
    if service & 1 == 0 {
        raw_reply_to::<ingest::Limits>(bytes, piece);
    } else {
        raw_reply_to::<query::Limits>(bytes, piece);
    }
}

fn raw_reply_to<L: Limits>(bytes: &[u8], piece: usize) {
    let (mut client, _) =
        ClientHandshake::<L>::start(&CLIENT.private, &SERVER.public, jiff::Timestamp::now())
            .unwrap();
    for chunk in bytes.chunks(piece) {
        client.push(chunk);
        match client.finish() {
            Ok(None) => {}
            Ok(Some(_)) => panic!("a reply no server sent completed the handshake"),
            Err(_) => return,
        }
    }
}

/// Returns a client's and a server's ends of a fresh session of `L`'s
/// service, whose reply announced `limits`.
fn session<L: Limits + PartialEq + Debug>(limits: &L) -> (Transport, Transport) {
    let (mut client, hello) =
        ClientHandshake::<L>::start(&CLIENT.private, &SERVER.public, jiff::Timestamp::now())
            .unwrap();
    let mut server = ServerHandshake::<L>::new(&KEYS);
    server.push(&hello);
    let (server, reply) = server.accept(limits).unwrap();
    client.push(&reply);
    let (client, announced) = client.finish().unwrap().unwrap();
    assert_eq!(&announced, limits);
    (client, server)
}
