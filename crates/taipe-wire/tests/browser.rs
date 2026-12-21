#![cfg(target_arch = "wasm32")]

use std::rc::Rc;
use std::sync::Arc;

use curve25519_dalek::MontgomeryPoint;
use taipe_wire::auth::{ConnectionKeys, RequestKey, ResponseKey};
use taipe_wire::noise::{
    ClientHandshake, Established, HelloReader, KEY_LEN, ServerKey, ServerKeys, StartNonce,
};
use taipe_wire::{OsRandom, Random, query};
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zeroize::Zeroizing;

wasm_bindgen_test_configure!(run_in_browser);

const LIMITS: query::Limits = query::Limits { max_in_flight: 4 };

struct Keys {
    private: [u8; KEY_LEN],
    public: [u8; KEY_LEN],
}

fn keys() -> Keys {
    let mut private = [0; KEY_LEN];
    OsRandom.fill(&mut private).unwrap();
    Keys {
        private,
        public: MontgomeryPoint::mul_base_clamped(private).to_bytes(),
    }
}

#[wasm_bindgen_test]
fn a_browser_draws_from_its_crypto_source() {
    let (mut first, mut second) = ([0; 32], [0; 32]);
    OsRandom.fill(&mut first).unwrap();
    OsRandom.fill(&mut second).unwrap();
    assert_ne!(first, second);
}

#[wasm_bindgen_test]
fn a_browser_completes_a_query_handshake_and_carries_data_both_ways() {
    let (client_keys, server_keys) = (keys(), keys());
    let random: Arc<dyn Random + Send + Sync> = Arc::new(OsRandom);
    let now = jiff::Timestamp::from_second(1_800_000_000).unwrap();
    let (mut client, hello) = ClientHandshake::<query::Limits>::start(
        &client_keys.private,
        &server_keys.public,
        now,
        Arc::clone(&random),
    )
    .unwrap();

    let reached = HelloReader::new(&[server_keys.public])
        .push(&hello)
        .unwrap();
    let connection_keys = ConnectionKeys {
        request: RequestKey::new(Zeroizing::new([3; RequestKey::LEN])),
        response: ResponseKey::new(Zeroizing::new([4; ResponseKey::LEN])),
    };
    let answered = ServerKeys::from(ServerKey::new(Zeroizing::new(server_keys.private)))
        .answer(
            &reached.hello,
            &reached.candidates,
            &LIMITS,
            &connection_keys,
            60_000_000_000,
            StartNonce([0; StartNonce::LEN]),
            &random,
        )
        .unwrap()
        .expect("the hello decrypts");
    assert_eq!(answered.hello.key.0, client_keys.public);
    let (mut server, mut reply) = answered.answer.into_parts(Rc::new(OsRandom));
    server.seal(b"from the server", &mut reply).unwrap();

    client.push(&reply);
    let Established {
        transport: mut client,
        limits,
        ..
    } = client.finish().unwrap().expect("the reply is whole");
    assert_eq!(limits, LIMITS);
    let mut data = Vec::new();
    client.open(&mut data).unwrap();
    assert_eq!(data, b"from the server");

    let mut frames = Vec::new();
    client.seal(b"from the browser", &mut frames).unwrap();
    server.push(&frames);
    data.clear();
    server.open(&mut data).unwrap();
    assert_eq!(data, b"from the browser");
}
