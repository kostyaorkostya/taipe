use bytes::Bytes;
use chacha20poly1305::aead::AeadInPlace;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use proptest::prelude::*;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::PublicKey;
use taipe_core::search::{EntryRef, Query};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_wire::auth::{
    Authorized, CheckError, ConnectionId, ConnectionKeyRoot, Forwarded, Listener, Method,
    Rejection, RequestKey, Sent, Ticket, TicketKey, Unopened, Voucher, VoucherKey, WorkerKeys,
};
use taipe_wire::message::write_message;
use taipe_wire::noise::Hello;
use taipe_wire::query::{
    self, CursorBytes, Limits, QueryClient, QueryServer, Request, SearchArgs, ShowArgs,
};
use zeroize::Zeroizing;

fn key(byte: u8) -> TicketKey {
    TicketKey::new(Zeroizing::new([byte; TicketKey::LEN]))
}

fn hello() -> Hello {
    Hello {
        key: PublicKey([1; 32]),
        timestamp: jiff::Timestamp::from_nanosecond(1_800_000_000_123_456_789).unwrap(),
        hash: [2; 32],
        server: [3; 32],
    }
}

fn ticket() -> Ticket {
    Ticket::seal(
        &key(9),
        [4; Ticket::NONCE_LEN],
        ConnectionId([5; 16]),
        Listener::Ingest,
        0x0102_0304_0506_0708,
        &hello(),
    )
}

#[test]
fn a_ticket_opens_to_the_hello_it_sealed() {
    assert_eq!(ticket().open(&key(9)), Ok(hello()));
}

#[test]
fn a_ticket_carries_its_connection_listener_and_mint_time_in_the_clear() {
    let ticket = ticket();
    assert_eq!(ticket.connection, ConnectionId([5; 16]));
    assert_eq!(ticket.listener, Listener::Ingest);
    assert_eq!(ticket.minted, 0x0102_0304_0506_0708);
    assert_eq!(ticket.nonce, [4; Ticket::NONCE_LEN]);
}

#[test]
fn a_ticket_seals_its_hello_out_of_sight() {
    let sealed = ticket().sealed;
    assert_eq!(sealed.len(), 32 + 8 + 32 + 32 + 16);
    for field in [[1; 32], [2; 32], [3; 32]] {
        assert!(!sealed.windows(32).any(|window| window == field));
    }
    let timestamp = 1_800_000_000_123_456_789_u64.to_le_bytes();
    assert!(!sealed.windows(8).any(|window| window == timestamp));
}

#[test]
fn a_ticket_is_xchacha20_poly1305_over_its_fields_as_the_layout_lays_them_out() {
    let minted = 0x0102_0304_0506_0708_u64;
    let mut ad = b"taipe ticket v1".to_vec();
    ad.extend_from_slice(&[5; 16]);
    ad.push(0);
    ad.extend_from_slice(&minted.to_le_bytes());
    let mut sealed = [1; 32].to_vec();
    sealed.extend_from_slice(&1_800_000_000_123_456_789_u64.to_le_bytes());
    sealed.extend_from_slice(&[2; 32]);
    sealed.extend_from_slice(&[3; 32]);
    let tag = XChaCha20Poly1305::new(&[9; 32].into())
        .encrypt_in_place_detached(&[4; 24].into(), &ad, &mut sealed)
        .unwrap();
    sealed.extend_from_slice(&tag);
    assert_eq!(ticket().sealed, sealed);
}

/// Computed with libsodium through `PyNaCl`, independently of the Rust
/// crates:
///
/// ```python
/// import struct
/// from nacl.bindings import crypto_aead_xchacha20poly1305_ietf_encrypt as enc
/// ad = b"taipe ticket v1" + bytes([5]) * 16 + bytes([0]) + struct.pack("<Q", 0x0102030405060708)
/// pt = (bytes([1]) * 32 + struct.pack("<Q", 1_800_000_000_123_456_789)
///       + bytes([2]) * 32 + bytes([3]) * 32)
/// print(enc(pt, ad, bytes([4]) * 24, bytes([9]) * 32).hex())
/// ```
const SEALED: &str = "ffcd9017631146c9d4be6dd434ad23d76e3737e8ac398a1d37d517fd4d4db89c\
                      27d5fd1f3b987a7e1f6cb054960f21f19f04ea750417aba1d77fea3599b6cba0\
                      2097cfcc4a15a6e7f885e4a7af302a1cbaf433fded01ae9be3d43afebe097de2\
                      2504c6cf6d4d8387f558526073fb9200f6b461ad1fe44379";

#[test]
fn a_ticket_seals_as_libsodium_does() {
    let expected: Vec<u8> = (0..SEALED.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&SEALED[at..at + 2], 16).unwrap())
        .collect();
    assert_eq!(ticket().sealed, expected);
}

#[test]
fn a_ticket_does_not_open_under_another_key() {
    assert_eq!(ticket().open(&key(8)), Err(Unopened));
}

#[test]
fn a_ticket_for_another_connection_listener_or_time_does_not_open() {
    let mut other = ticket();
    other.connection.0[15] ^= 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    let mut other = ticket();
    other.listener = Listener::Query;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    let mut other = ticket();
    other.minted += 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
}

#[test]
fn a_ticket_cut_or_lengthened_does_not_open() {
    for len in [0, 15, 16, 119] {
        let mut other = ticket();
        other.sealed.truncate(len);
        assert_eq!(other.open(&key(9)), Err(Unopened), "{len}");
    }
    let mut other = ticket();
    other.sealed.push(0);
    assert_eq!(other.open(&key(9)), Err(Unopened));
}

proptest! {
    #[test]
    fn a_ticket_with_any_bit_of_its_nonce_or_sealed_bytes_flipped_does_not_open(
        at in 0..Ticket::NONCE_LEN + 120,
        bit in 0..8_u8,
    ) {
        let mut other = ticket();
        if let Some(byte) = other.nonce.get_mut(at) {
            *byte ^= 1 << bit;
        } else {
            other.sealed[at - Ticket::NONCE_LEN] ^= 1 << bit;
        }
        prop_assert_eq!(other.open(&key(9)), Err(Unopened));
    }
}

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
const OTHER_CONNECTION: ConnectionId = ConnectionId([2; ConnectionId::LEN]);
const EXPIRY: u64 = 1 << 40;

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([9; ConnectionKeyRoot::LEN]))
}

fn voucher_key(byte: u8) -> VoucherKey {
    VoucherKey::new(Zeroizing::new([byte; VoucherKey::LEN]))
}

fn worker_keys() -> WorkerKeys {
    WorkerKeys::new(voucher_key(8), root())
}

#[test]
fn a_request_mac_is_keyed_blake3_over_its_label_method_id_and_hash() {
    let key = RequestKey::new(Zeroizing::new([3; RequestKey::LEN]));
    let id = 0x0102_0304_0506_0708_u64;
    for (method, byte) in [
        (Method::Head, 1),
        (Method::Append, 2),
        (Method::Search, 3),
        (Method::Show, 4),
    ] {
        let mut input = b"taipe request v1".to_vec();
        input.push(byte);
        input.extend_from_slice(&id.to_le_bytes());
        input.extend_from_slice(&[7; 32]);
        assert_eq!(
            key.mac(method, id, &[7; 32]),
            *blake3::keyed_hash(&[3; 32], &input).as_bytes()
        );
    }
}

#[test]
fn a_request_key_is_derived_from_the_root_and_the_connection_id() {
    let mut material = [9; 32].to_vec();
    material.extend_from_slice(&CONNECTION.0);
    let expected = blake3::derive_key("taipe request key v1", &material);
    let derived = root().request_key(CONNECTION);
    let mac = |key: &RequestKey| key.mac(Method::Head, 1, &[7; 32]);
    assert_eq!(
        mac(&derived),
        mac(&RequestKey::new(Zeroizing::new(expected)))
    );
    assert_ne!(mac(&derived), mac(&root().request_key(OTHER_CONNECTION)));
}

fn authorized() -> Authorized {
    Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TopicId([6; 16]),
        method: Method::Search,
        id: 0x1112_1314_1516_1718,
        hash: [7; 32],
        expiry: 0x2122_2324_2526_2728,
    }
}

#[test]
fn a_voucher_is_keyed_blake3_over_its_fields_at_fixed_widths() {
    let mut input = b"taipe voucher v1".to_vec();
    input.extend_from_slice(&[1; 16]);
    input.extend_from_slice(&[5; 16]);
    input.extend_from_slice(&[6; 16]);
    input.push(3);
    input.extend_from_slice(&0x1112_1314_1516_1718_u64.to_le_bytes());
    input.extend_from_slice(&[7; 32]);
    input.extend_from_slice(&0x2122_2324_2526_2728_u64.to_le_bytes());
    let voucher = voucher_key(8).issue(authorized());
    assert_eq!(voucher.authorized, authorized());
    assert_eq!(
        voucher.tag,
        *blake3::keyed_hash(&[8; 32], &input).as_bytes()
    );
}

#[test]
fn methods_belong_to_their_listeners_and_need_their_accesses() {
    use taipe_core::registry::Access;
    assert_eq!(Method::Head.listener(), Listener::Ingest);
    assert_eq!(Method::Append.listener(), Listener::Ingest);
    assert_eq!(Method::Search.listener(), Listener::Query);
    assert_eq!(Method::Show.listener(), Listener::Query);
    assert_eq!(Method::Head.access(), Access::Write);
    assert_eq!(Method::Append.access(), Access::Write);
    assert_eq!(Method::Search.access(), Access::Search);
    assert_eq!(Method::Show.access(), Access::Read);
}

fn search_args() -> SearchArgs<CursorBytes> {
    SearchArgs {
        query: Query {
            terms: vec!["needle".to_owned()],
            ..Query::default()
        },
        budget: None,
    }
}

fn show_args() -> ShowArgs {
    ShowArgs {
        entry: EntryRef {
            lsn: taipe_core::log::Lsn(4),
            topic_chain: taipe_core::log::Digest::of(b"four"),
        },
        before: 1,
        after: 2,
        from: None,
    }
}

/// Returns what a query front reads of `bytes` a client sent.
fn read(bytes: &[u8]) -> Request {
    let mut server = QueryServer::new(Limits { max_in_flight: 1 });
    server.push(bytes);
    server.next_request().unwrap().unwrap()
}

/// Returns the search a client on `CONNECTION` sends, as its front reads it.
fn sent_search() -> Sent {
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().request_key(CONNECTION));
    client.search(&search_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    read(&bytes).sent().clone()
}

/// Returns the voucher the ACL server issues for `sent` on `CONNECTION`.
fn voucher_for(sent: &Sent) -> Voucher {
    voucher_key(8).issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TopicId([6; 16]),
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: EXPIRY,
    })
}

fn genuine() -> Forwarded {
    let sent = sent_search();
    Forwarded::new(voucher_for(&sent), sent)
}

fn opened(forwarded: &Forwarded, now: u64) -> Result<SearchArgs, CheckError> {
    query::open_search(&worker_keys(), forwarded, now).map(|args| args.unwrap())
}

fn rejected(forwarded: &Forwarded) -> Rejection {
    match opened(forwarded, 0) {
        Err(CheckError::Rejected(rejection)) => rejection,
        opened => panic!("{opened:?}"),
    }
}

#[test]
fn a_genuine_forwarded_request_opens_to_what_its_client_asked() {
    let opened = opened(&genuine(), EXPIRY - 1).unwrap();
    assert_eq!(opened.query.terms, ["needle"]);
}

#[test]
fn a_voucher_expires_at_its_expiry() {
    assert!(matches!(
        opened(&genuine(), EXPIRY),
        Err(CheckError::Expired)
    ));
}

#[test]
fn a_voucher_with_any_field_altered_or_issued_under_another_key_is_rejected() {
    let alterations: Vec<fn(&mut Authorized)> = vec![
        |authorized| authorized.connection = OTHER_CONNECTION,
        |authorized| authorized.identity = IdentityId([0; 16]),
        |authorized| authorized.topic = TopicId([0; 16]),
        |authorized| authorized.method = Method::Show,
        |authorized| authorized.id += 1,
        |authorized| authorized.hash[31] ^= 1,
        |authorized| authorized.expiry += 1,
    ];
    for alter in alterations {
        let mut forwarded = genuine();
        alter(&mut forwarded.voucher.authorized);
        assert!(matches!(rejected(&forwarded), Rejection::Voucher));
    }
    let mut forwarded = genuine();
    forwarded.voucher.tag[0] ^= 1;
    assert!(matches!(rejected(&forwarded), Rejection::Voucher));
    let mut forwarded = genuine();
    forwarded.voucher = voucher_key(7).issue(forwarded.voucher.authorized);
    assert!(matches!(rejected(&forwarded), Rejection::Voucher));
}

#[test]
fn a_voucher_is_checked_before_its_expiry() {
    let mut forwarded = genuine();
    forwarded.voucher.tag[0] ^= 1;
    assert!(matches!(
        opened(&forwarded, u64::MAX),
        Err(CheckError::Rejected(Rejection::Voucher))
    ));
}

#[test]
fn bytes_that_decode_but_are_not_those_the_voucher_names_are_rejected() {
    let mut forwarded = genuine();
    let mut bytes = forwarded.bytes.to_vec();
    let term = bytes
        .windows(b"needle".len())
        .position(|window| window == b"needle")
        .unwrap();
    bytes[term] = b'p';
    forwarded.bytes = Bytes::from(bytes);
    assert!(matches!(rejected(&forwarded), Rejection::Hash));
}

#[test]
fn bytes_that_are_not_whole_messages_are_rejected() {
    let mut forwarded = genuine();
    let mut bytes = forwarded.bytes.to_vec();
    bytes.push(0x05);
    forwarded.bytes = Bytes::from(bytes);
    assert!(matches!(rejected(&forwarded), Rejection::Message(_)));
}

#[test]
fn altered_bytes_vouched_for_by_the_acl_server_fail_the_clients_mac() {
    let sent = sent_search();
    let mut altered = search_args();
    altered.query.terms = vec!["other".to_owned()];
    let mut client = QueryClient::new(
        Limits { max_in_flight: 1 },
        RequestKey::new(Zeroizing::new([0; RequestKey::LEN])),
    );
    client.search(&altered).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let forged = Sent {
        mac: sent.mac,
        ..read(&bytes).sent().clone()
    };
    let forwarded = Forwarded::new(voucher_for(&forged), forged);
    assert!(matches!(rejected(&forwarded), Rejection::Mac));
}

#[test]
fn a_voucher_for_another_connection_or_method_fails_the_clients_mac() {
    let sent = sent_search();
    let mut voucher = voucher_for(&sent);
    voucher.authorized.connection = OTHER_CONNECTION;
    let forwarded = Forwarded::new(voucher_key(8).issue(voucher.authorized), sent.clone());
    assert!(matches!(rejected(&forwarded), Rejection::Mac));

    let mut voucher = voucher_for(&sent);
    voucher.authorized.method = Method::Show;
    let forwarded = Forwarded::new(voucher_key(8).issue(voucher.authorized), sent);
    assert!(matches!(
        query::open_show(&worker_keys(), &forwarded, 0),
        Err(CheckError::Rejected(Rejection::Mac))
    ));
}

/// Returns `message` framed, then its `Mac` as a client under `CONNECTION`
/// that claims `method` and `id` sends it.
fn claimed(message: &QueryClientMessage, method: Method, id: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_message(&mut bytes, message).unwrap();
    let hash = blake3::hash(&bytes);
    let mac = root()
        .request_key(CONNECTION)
        .mac(method, id, hash.as_bytes());
    write_message(
        &mut bytes,
        &QueryClientMessage {
            body: Some(query_client_message::Body::Mac(v1::Mac {
                tag: Bytes::copy_from_slice(&mac),
            })),
        },
    )
    .unwrap();
    bytes
}

fn search_message(id: u64) -> QueryClientMessage {
    QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id,
            body: Some(query_request::Body::Search(v1::SearchRequest {
                order: v1::Order::Relevance.into(),
                limit: 10,
                ..v1::SearchRequest::default()
            })),
        })),
    }
}

#[test]
fn a_search_mac_d_and_vouched_for_as_a_show_is_rejected() {
    let read = read(&claimed(&search_message(0), Method::Show, 0));
    let sent = Sent {
        method: Method::Show,
        ..read.sent().clone()
    };
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert!(matches!(
        query::open_show(&worker_keys(), &forwarded, 0),
        Err(CheckError::Rejected(Rejection::Request))
    ));
    assert!(matches!(
        query::open_search(&worker_keys(), &forwarded, 0),
        Err(CheckError::Rejected(Rejection::Request))
    ));
}

#[test]
fn a_request_mac_d_and_vouched_for_under_another_id_is_rejected() {
    let read = read(&claimed(&search_message(4), Method::Search, 5));
    let sent = Sent {
        id: 5,
        ..read.sent().clone()
    };
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert!(matches!(rejected(&forwarded), Rejection::Request));
}

#[test]
fn the_hash_covers_a_longer_prefix_than_needed_as_sent() {
    let message = search_message(0);
    let mut body = Vec::new();
    prost::Message::encode(&message, &mut body).unwrap();
    let len = u8::try_from(body.len()).unwrap();
    assert!(len < 0x80);
    let mut framed = vec![len | 0x80, 0x00];
    framed.extend_from_slice(&body);
    let hash = blake3::hash(&framed);
    let mac = root()
        .request_key(CONNECTION)
        .mac(Method::Search, 0, hash.as_bytes());
    write_message(
        &mut framed,
        &QueryClientMessage {
            body: Some(query_client_message::Body::Mac(v1::Mac {
                tag: Bytes::copy_from_slice(&mac),
            })),
        },
    )
    .unwrap();
    let read = read(&framed);
    assert_eq!(read.sent().hash, *hash.as_bytes());
    assert_eq!(read.sent().bytes[..2], [len | 0x80, 0x00]);
    let forwarded = Forwarded::new(voucher_for(read.sent()), read.sent().clone());
    assert!(opened(&forwarded, 0).is_ok());
}

#[test]
fn a_show_opens_to_what_its_client_asked() {
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().request_key(CONNECTION));
    client.show(&show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let sent = read(&bytes).sent().clone();
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert_eq!(
        query::open_show(&worker_keys(), &forwarded, 0).unwrap(),
        show_args()
    );
}

#[test]
fn a_request_followed_by_another_message_in_its_bytes_is_rejected() {
    let mut bytes = Vec::new();
    write_message(&mut bytes, &search_message(0)).unwrap();
    write_message(&mut bytes, &search_message(1)).unwrap();
    let hash = blake3::hash(&bytes);
    let mac = root()
        .request_key(CONNECTION)
        .mac(Method::Search, 0, hash.as_bytes());
    let sent = Sent {
        method: Method::Search,
        id: 0,
        hash: *hash.as_bytes(),
        bytes: Bytes::from(bytes),
        mac,
    };
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert!(matches!(rejected(&forwarded), Rejection::Messages));
}

#[test]
fn bytes_whose_message_does_not_decode_are_rejected() {
    let bytes = vec![0x02, 0xff, 0xff];
    let hash = *blake3::hash(&bytes).as_bytes();
    let sent = Sent {
        method: Method::Search,
        id: 0,
        hash,
        mac: root().request_key(CONNECTION).mac(Method::Search, 0, &hash),
        bytes: Bytes::from(bytes),
    };
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert!(matches!(rejected(&forwarded), Rejection::Message(_)));
}
