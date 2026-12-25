#![no_main]

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use snow::Builder;
use taipe_core::registry::PublicKey;
use taipe_core::clock::Instant;
use taipe_fuzz::Repeating;
use taipe_roles::key_holder::{Handshake, Handshaken, Server};
use taipe_wire::Random;
use taipe_wire::auth::{ConnectionKeyRoot, TicketKey};
use taipe_wire::noise::{ClientHandshake, HelloReader, KEY_LEN, Limits, ServerKey, ServerKeys};
use taipe_wire::{ingest, query};
use zeroize::Zeroizing;

const INGEST: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
/// The length of a hello's Noise message.
const NOISE_HELLO: usize = 1306;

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
fn ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([5; TicketKey::LEN]))
}

/// A key holder of the ingest listener holding the server's key and its
/// previous one.
static KEY_HOLDER: LazyLock<Server<ingest::Limits>> = LazyLock::new(|| {
    Server::new(
        ServerKeys::new(vec![
            ServerKey::new(Zeroizing::new(SERVER.private)),
            ServerKey::new(Zeroizing::new(PREVIOUS.private)),
        ]),
        ticket_key(),
        ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN])),
        INGEST,
        Duration::from_secs(1800),
        random(),
    )
    .unwrap()
});
/// A genuine hello to each of the server's keys, as the front passes it on,
/// built once: making one draws ML-KEM and Elligator2 keys, which would
/// dominate every run.
static HELLOS: LazyLock<[Vec<u8>; 2]> = LazyLock::new(|| {
    let random = Arc::new(Repeating::default());
    [&*SERVER, &*PREVIOUS].map(|server| {
        let hello = ClientHandshake::<ingest::Limits>::start(
            &CLIENT.private,
            &server.public,
            jiff::Timestamp::now(),
            random.clone(),
        )
        .unwrap()
        .1;
        let mut reader = HelloReader::default();
        reader.push(&hello);
        reader.held().to_vec()
    })
});

/// Applies the operations in `ops` to `bytes`, three bytes each: what to do,
/// then where, as a big-endian `u16`. Flipping, truncating and appending
/// cover every way a hello can arrive damaged.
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

fn random() -> Arc<dyn Random + Send + Sync> {
    Arc::new(Repeating::default())
}

/// Returns the candidates `byte` names: in its low two bits how many, up to
/// three, then two bits for each, some of which name no key or repeat one.
fn candidates(byte: u8) -> Vec<u32> {
    (0..u32::from(byte & 3))
        .map(|at| u32::from(byte >> (2 + 2 * at)) & 3)
        .collect()
}

// The first byte picks the mode in bits 0–1 and the candidates above them.
// The modes are a key holder asked to answer raw bytes, a genuine hello to
// either key mutated, padding and all, and a client of either service
// reading raw bytes as message 2.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let candidates = candidates(control >> 2);
    match control & 3 {
        0 => raw_hello(rest, &candidates),
        1 => mutated_hello(rest, &candidates),
        2 => raw_reply::<ingest::Limits>(rest),
        _ => raw_reply::<query::Limits>(rest),
    }
});

/// Asks the key holder to answer `hello` under `candidates`.
fn handshake(hello: Vec<u8>, candidates: &[u32]) -> Option<Handshaken> {
    let request = Handshake {
        hello,
        candidates: candidates.to_vec(),
    };
    KEY_HOLDER.handshake(&request, Instant::from_nanos(0))
}

fn raw_hello(bytes: &[u8], candidates: &[u32]) {
    assert!(
        handshake(bytes.to_vec(), candidates).is_none(),
        "only a genuine hello is answered"
    );
}

/// Reads `input` as a byte whose low bit picks the hello, then the
/// mutations of the hello. A hello whose Noise message is the genuine one
/// is answered with its key and length while it is shorter than the
/// genuine one, and with a ticket naming its client and key once it is as
/// long, whatever its padding holds.
fn mutated_hello(input: &[u8], candidates: &[u32]) {
    let Some((&which, ops)) = input.split_first() else {
        return;
    };
    let which = usize::from(which & 1);
    let genuine = &HELLOS[which];
    let mut hello = genuine.clone();
    mutate(&mut hello, ops);
    let len = hello.len();
    let noise_message = hello.get(..NOISE_HELLO).map(<[u8]>::to_vec);
    let Some(handshaken) = handshake(hello, candidates) else {
        return;
    };
    assert_eq!(
        noise_message.as_deref(),
        Some(&genuine[..NOISE_HELLO]),
        "only the genuine hello is opened"
    );
    let index = u32::try_from(which).unwrap();
    assert!(candidates.contains(&index), "only under a candidate key");
    match handshaken {
        Handshaken::Longer { key, len: whole } => {
            assert_eq!((key, whole), (index, genuine.len()));
            assert!(len < whole, "a hello passed whole is answered");
        }
        Handshaken::Answered { ticket, .. } => {
            assert_eq!(len, genuine.len(), "a hello is answered at its length");
            let sealed = ticket.open(&ticket_key()).unwrap();
            let pinned = [&SERVER.public, &PREVIOUS.public][which];
            assert_eq!(sealed.server, *pinned);
            assert_eq!(sealed.key, PublicKey(CLIENT.public));
        }
    }
}

fn raw_reply<L: Limits>(bytes: &[u8]) {
    let (mut client, _) = ClientHandshake::<L>::start(
        &CLIENT.private,
        &SERVER.public,
        jiff::Timestamp::now(),
        random(),
    )
    .unwrap();
    client.push(bytes);
    assert!(
        !matches!(client.finish(), Ok(Some(_))),
        "a reply no server sent completed the handshake"
    );
}
