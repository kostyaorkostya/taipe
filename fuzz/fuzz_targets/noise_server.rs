#![no_main]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use snow::Builder;
use taipe_wire::noise::{ClientHandshake, Hello, KEY_LEN, ServerHandshake, ServerKey};
use zeroize::Zeroizing;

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
static CLIENT: LazyLock<Keys> = LazyLock::new(keys);

/// Reads the first byte as: bit 0 clear for a server's handshake fed the rest
/// as a hello, set for an established server transport fed it as frames; the
/// other bits pick the size of the pieces it arrives in.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let piece = usize::from(control >> 1) + 1;
    let mut server =
        ServerHandshake::new("ingest", &ServerKey::new(Zeroizing::new(SERVER.private)));
    if control & 1 == 0 {
        for chunk in rest.chunks(piece) {
            server.push(chunk);
            assert!(!matches!(server.hello(), Hello::Arrived { .. }));
        }
        return;
    }
    let now = jiff::Timestamp::now();
    let (_, hello) =
        ClientHandshake::start("ingest", &CLIENT.private, &SERVER.public, now).unwrap();
    server.push(&hello);
    let (mut transport, _) = server.accept().unwrap();
    let mut out = Vec::new();
    for chunk in rest.chunks(piece) {
        transport.push(chunk);
        if transport.open(&mut out).is_err() {
            return;
        }
    }
    let _ = transport.end();
});
