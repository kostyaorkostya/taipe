use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use taipe_core::index::{DocId, Kind, SessionHandle, TimeKey, Timestamp};
use taipe_core::log::{Lsn, TopicId};
use taipe_core::registry::PublicKey;
use taipe_core::search::{After, Collapse, Cursor, CursorAd, Filter, Order, Query, SealedCursor};
use taipe_proto::ingest::v1;
use taipe_wire::auth::{
    ConnectionId, ConnectionKeyRoot, ConnectionKeys, Method, RequestKey, ResponseKey,
};
use taipe_wire::ingest::{Answer, Event, IngestClient};
use taipe_wire::message::{Framed, MessageReader, write_encoded, write_message};
use taipe_wire::noise::{
    ClientHandshake, Established, HelloReader, KEY_LEN, Limits, ServerKey, ServerKeys, StartNonce,
    Transport,
};
use taipe_wire::query::CursorKey;
use taipe_wire::{Random, RandomError, ingest, query};
use zeroize::Zeroizing;

const CLIENT_PRIVATE: [u8; KEY_LEN] = [0x11; KEY_LEN];
const SERVER_PRIVATE: [u8; KEY_LEN] = [0x22; KEY_LEN];
const SENT: jiff::Timestamp = jiff::Timestamp::constant(1_800_000_000, 0);
const LIFETIME: u64 = 60_000_000_000;
const INGEST_START_NONCE: StartNonce = StartNonce([0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7]);
const QUERY_START_NONCE: StartNonce = StartNonce([0; StartNonce::LEN]);
const INGEST_LIMITS: ingest::Limits = ingest::Limits {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};
const QUERY_LIMITS: query::Limits = query::Limits { max_in_flight: 4 };

const INGEST_HELLO: &[u8] = include_bytes!("fixtures/v1/ingest_hello.bin");
const INGEST_REPLY: &[u8] = include_bytes!("fixtures/v1/ingest_reply.bin");
const QUERY_HELLO: &[u8] = include_bytes!("fixtures/v1/query_hello.bin");
const QUERY_REPLY: &[u8] = include_bytes!("fixtures/v1/query_reply.bin");
const CLIENT_FRAMES: &[u8] = include_bytes!("fixtures/v1/client_frames.bin");
const SERVER_FRAMES: &[u8] = include_bytes!("fixtures/v1/server_frames.bin");

const INGEST_HASH: &str = "8bb8ccfa2d02edb81d82f8aefd448278c9242aa285a81a46ca10a556486585d9";
const QUERY_HASH: &str = "593f121333c7b309f3c4dcf6a94270fee95c85d4162cda3cf2277b90f6bef15d";

const REQ_MAC_HEAD: &str = "9d409c1706ccf8b757e0e56b4ab279f308c3093808e4cdb7367feb672c0bdb72";
const REQ_MAC_APPEND: &str = "f185913dc3f5c42fd3b55a62a7170cf39a8c70f4275f9158a34766f6bd4f7ed3";
const REQ_MAC_SEARCH: &str = "15631c0f33ddc6aeacd1a065027b43fecece962bd01cb1ceae56d7790203a8d6";
const REQ_MAC_SHOW: &str = "1c60d313c8451db654abb0e311788e80f6ff6451f32aedcc016255eb75510878";
const REQ_MAC_LIST: &str = "b5b13ed8b3abf0fb5425d1f82bebf7b59363d87b43d6beb27d2bf32b06439d0b";
const RESP_MAC: &str = "d4ec5a98f30dbb3d6fcac8a9f6638ed4e12a7aca7589837f623587799ecde9e9";
const END_MAC: &str = "0bac9ff7d3e5004fbc5627653b18c6cb0f4a73a6c67586a2e37dab4207aee209";

const CURSOR_AD: &str = "48f31306715599548c9508865b4bfe09948e2ddbfb3fcbe4ee316254429a526f";
const CURSOR_NEWEST: &str = "121212121212121212121212121212121212121212121212\
                             5c8ca401f65a4adc170db8ab57956086b10c8330af72f81c\
                             192e0fdbb864d448ce4830f7dd0d53502cf83005f45696b9\
                             d70f29f63f92befb98fdcd203f2e74fabae903941d5f";
const CURSOR_RANK: &str = "343434343434343434343434343434343434343434343434\
                           d220e26b22f8f2e9be4aaf9a3ba250631fb516ba51d17329\
                           16cf78ffd9da589648cc978266f5f3f8e270f5fe0286952d\
                           85f8a2c9ec510105333f9d4704729320b127d078455d";
const CURSOR_OLDEST: &str = "565656565656565656565656565656565656565656565656\
                             edc6c3cabc007da5074d2b14a40b9dcbdd3ccd5188ac8b83\
                             c4c098ed106b6a93e5895689d4ad91f162c48832328d0079\
                             a719ce8972a99e6c9bde6b00e1e04ef267d2876000b5";

struct SeededRandom {
    seed: &'static str,
    draws: AtomicU64,
}

impl SeededRandom {
    fn new(seed: &'static str) -> Arc<Self> {
        Arc::new(Self {
            seed,
            draws: AtomicU64::new(0),
        })
    }
}

impl Random for SeededRandom {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        let draw = self.draws.fetch_add(1, Ordering::Relaxed);
        blake3::Hasher::new_derive_key("taipe v1 golden random")
            .update(self.seed.as_bytes())
            .update(&draw.to_le_bytes())
            .finalize_xof()
            .fill(bytes);
        Ok(())
    }
}

fn from_hex(hex: &str) -> Vec<u8> {
    assert!(hex.len().is_multiple_of(2));
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}

fn from_hex_32(hex: &str) -> [u8; 32] {
    from_hex(hex).try_into().unwrap()
}

fn connection_keys() -> ConnectionKeys {
    ConnectionKeys {
        request: RequestKey::new(Zeroizing::new([0x33; RequestKey::LEN])),
        response: ResponseKey::new(Zeroizing::new([0x44; ResponseKey::LEN])),
    }
}

struct HandshakeSeeds {
    client: &'static str,
    open: &'static str,
    reply: &'static str,
    server_transport: &'static str,
}

fn assert_handshake_v1<L: Limits + PartialEq + std::fmt::Debug>(
    seeds: &HandshakeSeeds,
    limits: &L,
    start_nonce: StartNonce,
    frozen_hello: &[u8],
    frozen_hash: &str,
    frozen_reply: &[u8],
) -> (Established<L>, Transport) {
    let server = ServerKey::new(Zeroizing::new(SERVER_PRIVATE));
    let server_public = *server.public();
    let client_public = PublicKey::of(&CLIENT_PRIVATE);

    let client_rng: Arc<dyn Random + Send + Sync> = SeededRandom::new(seeds.client);
    let (mut client, hello) =
        ClientHandshake::<L>::start(&CLIENT_PRIVATE, &server_public, SENT, client_rng).unwrap();
    assert_eq!(hello, frozen_hello);

    let mut reader = HelloReader::default();
    reader.push(frozen_hello);
    assert!(reader.is_reached());
    let open_rng: Arc<dyn Random + Send + Sync> = SeededRandom::new(seeds.open);
    let opened = ServerKeys::from(server)
        .open::<L>(reader.held(), &[0], &open_rng)
        .unwrap();
    assert_eq!(opened.len, frozen_hello.len());
    assert_eq!(opened.hello.key, client_public);
    assert_eq!(opened.hello.timestamp, SENT);
    assert_eq!(opened.hello.hash, from_hex_32(frozen_hash));
    assert_eq!(opened.hello.server, server_public);

    let reply_rng = SeededRandom::new(seeds.reply);
    let answered = opened
        .reply(
            limits,
            &connection_keys(),
            LIFETIME,
            start_nonce,
            &*reply_rng,
        )
        .unwrap();
    assert_eq!(answered.answer.reply, frozen_reply);

    let transport_rng: Rc<dyn Random> = Rc::new(SeededRandom::new(seeds.server_transport));
    let (server_transport, _) = answered.answer.into_parts(transport_rng);

    client.push(frozen_reply);
    let established = client.finish().unwrap().unwrap();
    assert_eq!(&established.limits, limits);
    assert_eq!(established.start_nonce, start_nonce);
    assert_eq!(
        established.lifetime.last_start(Duration::ZERO),
        Duration::from_secs(50)
    );
    assert_eq!(
        established.keys.request.mac(Method::Head, 1, &[2; 32]),
        connection_keys().request.mac(Method::Head, 1, &[2; 32])
    );
    assert_eq!(
        established.keys.response.end(b"end".to_vec()).tag(),
        connection_keys().response.end(b"end".to_vec()).tag()
    );
    (established, server_transport)
}

#[test]
fn ingest_handshake_matches_frozen_v1_vectors() {
    let _ = assert_handshake_v1(
        &HandshakeSeeds {
            client: "ingest-client",
            open: "ingest-open",
            reply: "ingest-reply",
            server_transport: "ingest-server-transport",
        },
        &INGEST_LIMITS,
        INGEST_START_NONCE,
        INGEST_HELLO,
        INGEST_HASH,
        INGEST_REPLY,
    );
}

#[test]
fn query_handshake_matches_frozen_v1_vectors() {
    let _ = assert_handshake_v1(
        &HandshakeSeeds {
            client: "query-client",
            open: "query-open",
            reply: "query-reply",
            server_transport: "query-server-transport",
        },
        &QUERY_LIMITS,
        QUERY_START_NONCE,
        QUERY_HELLO,
        QUERY_HASH,
        QUERY_REPLY,
    );
}

#[test]
fn transport_frames_match_frozen_v1_vectors() {
    let (mut client, mut server) = assert_handshake_v1(
        &HandshakeSeeds {
            client: "ingest-client",
            open: "ingest-open",
            reply: "ingest-reply",
            server_transport: "ingest-server-transport",
        },
        &INGEST_LIMITS,
        INGEST_START_NONCE,
        INGEST_HELLO,
        INGEST_HASH,
        INGEST_REPLY,
    );

    let mut client_out = Vec::new();
    client
        .transport
        .seal(b"v1 client frame 1", &mut client_out)
        .unwrap();
    client
        .transport
        .seal(b"v1 client frame 2", &mut client_out)
        .unwrap();
    assert_eq!(client_out, CLIENT_FRAMES);

    server.push(CLIENT_FRAMES);
    let mut from_client = Vec::new();
    server.open(&mut from_client).unwrap();
    server.end().unwrap();
    assert_eq!(from_client, b"v1 client frame 1v1 client frame 2");

    let mut server_out = Vec::new();
    server.seal(b"v1 server frame 1", &mut server_out).unwrap();
    server.seal(b"v1 server frame 2", &mut server_out).unwrap();
    assert_eq!(server_out, SERVER_FRAMES);

    client.transport.push(SERVER_FRAMES);
    let mut from_server = Vec::new();
    client.transport.open(&mut from_server).unwrap();
    client.transport.end().unwrap();
    assert_eq!(from_server, b"v1 server frame 1v1 server frame 2");
}

#[test]
fn request_response_and_end_macs_match_frozen_v1_vectors() {
    let root = ConnectionKeyRoot::new(Zeroizing::new([0x55; ConnectionKeyRoot::LEN]));
    let conn = ConnectionId([0x66; ConnectionId::LEN]);
    let req_key = root.request_key(conn);
    let resp_key = root.response_key(conn);
    let req_id = 0x0102_0304_0506_0708_u64;
    let req_hash = [0x77; 32];

    for (method, expected) in [
        (Method::Head, REQ_MAC_HEAD),
        (Method::Append, REQ_MAC_APPEND),
        (Method::Search, REQ_MAC_SEARCH),
        (Method::Show, REQ_MAC_SHOW),
        (Method::List, REQ_MAC_LIST),
    ] {
        assert_eq!(
            req_key.mac(method, req_id, &req_hash),
            from_hex_32(expected),
            "{method:?}"
        );
    }

    let response = resp_key.response(req_id, &req_hash, b"v1 response payload".to_vec());
    assert_eq!(*response.tag(), from_hex_32(RESP_MAC));
    let end = resp_key.end(b"v1 end payload".to_vec());
    assert_eq!(*end.tag(), from_hex_32(END_MAC));

    let mut client = IngestClient::new(INGEST_LIMITS, root.keys(conn));
    let id = client.head(b"/v1/path").unwrap();
    let mut sent = Vec::new();
    client.drain_output(&mut sent);
    let mut reader = MessageReader::new();
    reader.push(&sent);
    let framed: Framed<v1::IngestClientMessage> = reader.next_framed().unwrap().unwrap();
    let hash = *blake3::hash(&framed.bytes).as_bytes();
    let mac_msg: v1::IngestClientMessage = reader.next_message().unwrap().unwrap();
    let Some(v1::ingest_client_message::Body::Mac(mac)) = mac_msg.body else {
        panic!("expected request MAC");
    };
    assert_eq!(mac.tag.as_ref(), &req_key.mac(Method::Head, id, &hash));

    let answer = Answer::Head(None).authenticate(&resp_key, id, &hash);
    let mut back = Vec::new();
    write_encoded(&mut back, answer.message()).unwrap();
    write_message(
        &mut back,
        &v1::IngestServerMessage {
            body: Some(v1::ingest_server_message::Body::Mac(v1::Mac {
                tag: Bytes::copy_from_slice(answer.tag()),
            })),
        },
    )
    .unwrap();
    client.push(&back);
    assert_eq!(
        client.next_event().unwrap(),
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[test]
fn sealed_cursors_and_ad_match_frozen_v1_vectors() {
    let query = Query {
        terms: vec!["beta".into(), "alpha".into(), "alpha".into()],
        exclude: vec!["noise".into()],
        filter: Filter {
            kinds: vec![Kind::ToolCall, Kind::Prompt],
            tools: vec!["bash".into()],
            ..Filter::default()
        },
        order: Order::Newest,
        collapse: Some(Collapse::Session),
        ..Query::default()
    };
    let sessions: HashSet<SessionHandle> =
        [SessionHandle([0xaa; 16]), SessionHandle([0xbb; 16])].into();
    let excluded: HashSet<SessionHandle> = [SessionHandle([0xcc; 16])].into();
    let ad = CursorAd::new(TopicId([0x88; 16]), &query, &sessions, &excluded);
    assert_eq!(ad.0, from_hex_32(CURSOR_AD));

    let cursor_key = CursorKey::new(Zeroizing::new([0x99; CursorKey::LEN]));
    let cases = [
        (
            [0x12; 24],
            Cursor {
                lsn: Lsn(42),
                chain: *b"v1chain!",
                after: After::Newest(TimeKey {
                    ts: Timestamp(1_700_000_000_000),
                    doc: DocId { lsn: Lsn(40), n: 3 },
                }),
                time: Some(Timestamp(1_600_000_000_000)..Timestamp(1_800_000_000_000)),
            },
            CURSOR_NEWEST,
        ),
        (
            [0x34; 24],
            Cursor {
                lsn: Lsn(42),
                chain: *b"v1chain!",
                after: After::Rank(15),
                time: None,
            },
            CURSOR_RANK,
        ),
        (
            [0x56; 24],
            Cursor {
                lsn: Lsn(42),
                chain: *b"v1chain!",
                after: After::Oldest(TimeKey {
                    ts: Timestamp(-500),
                    doc: DocId { lsn: Lsn(1), n: 0 },
                }),
                time: Some(Timestamp(i64::MIN)..Timestamp(i64::MAX)),
            },
            CURSOR_OLDEST,
        ),
    ];

    for (nonce, cursor, expected_hex) in cases {
        let expected_bytes = from_hex(expected_hex);
        assert_eq!(expected_bytes.len(), CursorKey::SEALED_LEN);
        let sealed = cursor_key.seal(nonce, &cursor, &ad);
        assert_eq!(sealed.as_bytes(), expected_bytes);

        let frozen = SealedCursor::new(Bytes::from(expected_bytes)).unwrap();
        assert_eq!(cursor_key.open(&frozen, &ad), Some(cursor));
    }
}
