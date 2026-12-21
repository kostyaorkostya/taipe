use bytes::Bytes;
use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use proptest::prelude::*;
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_core::log::{Head, IdentityId, TopicId};
use taipe_core::registry::{Capabilities, ListedTopic, PublicKey, TopicPage};
use taipe_core::search::Query;
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_wire::auth::{
    Authorized, CheckError, ConnectionId, ConnectionKeyRoot, ConnectionKeys, DenialVoucher,
    FenceVoucher, Forwarded, Listener, Method, Rejection, RequestKey, ResponseKey, Sent, Ticket,
    TicketKey, Unopened, Voucher, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{self, IngestClient, IngestServer};
use taipe_wire::message::write_message;
use taipe_wire::noise::Hello;
use taipe_wire::query::{self, Limits, QueryClient, QueryServer, Request, SearchArgs, ShowArgs};
use zeroize::Zeroizing;

const TOPIC: TopicId = TopicId([6; 16]);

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

const LIFETIME: u64 = 0x1112_1314_1516_1718;

fn ticket() -> Ticket {
    Ticket::seal(
        &key(9),
        [4; Ticket::NONCE_LEN],
        ConnectionId([5; 16]),
        LIFETIME,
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
fn a_ticket_carries_its_connection_lifetime_listener_and_mint_time_in_the_clear() {
    let ticket = ticket();
    assert_eq!(ticket.connection, ConnectionId([5; 16]));
    assert_eq!(ticket.lifetime, LIFETIME);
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
    ad.extend_from_slice(&LIFETIME.to_le_bytes());
    ad.push(0);
    ad.extend_from_slice(&minted.to_le_bytes());
    let mut sealed = [1; 32].to_vec();
    sealed.extend_from_slice(&1_800_000_000_123_456_789_u64.to_le_bytes());
    sealed.extend_from_slice(&[2; 32]);
    sealed.extend_from_slice(&[3; 32]);
    let tag = XChaCha20Poly1305::new(&[9; 32].into())
        .encrypt_inout_detached(&[4; 24].into(), &ad, sealed.as_mut_slice().into())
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
/// ad = (b"taipe ticket v1" + bytes([5]) * 16 + struct.pack("<Q", 0x1112131415161718)
///       + bytes([0]) + struct.pack("<Q", 0x0102030405060708))
/// pt = (bytes([1]) * 32 + struct.pack("<Q", 1_800_000_000_123_456_789)
///       + bytes([2]) * 32 + bytes([3]) * 32)
/// print(enc(pt, ad, bytes([4]) * 24, bytes([9]) * 32).hex())
/// ```
const SEALED: &str = "ffcd9017631146c9d4be6dd434ad23d76e3737e8ac398a1d37d517fd4d4db89c\
                      27d5fd1f3b987a7e1f6cb054960f21f19f04ea750417aba1d77fea3599b6cba0\
                      2097cfcc4a15a6e7f885e4a7af302a1cbaf433fded01ae9be3d43afebe097de2\
                      2504c6cf6d4d838721d85fbe1a6333ec2c0809df5854d569";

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
fn a_ticket_for_another_connection_lifetime_listener_or_time_does_not_open() {
    let mut other = ticket();
    other.connection.0[15] ^= 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    for lifetime in [LIFETIME + 1, LIFETIME - 1, u64::MAX] {
        let mut other = ticket();
        other.lifetime = lifetime;
        assert_eq!(other.open(&key(9)), Err(Unopened), "{lifetime}");
    }
    let mut other = ticket();
    other.listener = Listener::Query;
    assert_eq!(other.open(&key(9)), Err(Unopened));
    let mut other = ticket();
    other.minted += 1;
    assert_eq!(other.open(&key(9)), Err(Unopened));
}

proptest! {
    #[test]
    fn a_tickets_lifetime_ends_at_its_mint_time_plus_its_lifetime_or_the_last_u64(
        minted: u64,
        lifetime: u64,
    ) {
        let ticket = Ticket {
            minted,
            lifetime,
            ..ticket()
        };
        let end = u128::from(minted) + u128::from(lifetime);
        prop_assert_eq!(
            u128::from(ticket.lifetime_end()),
            end.min(u128::from(u64::MAX))
        );
    }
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
        topic: TOPIC,
        named: true,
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
    input.push(1);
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
    input[16 * 4] = 0;
    let unnamed = Authorized {
        named: false,
        ..authorized()
    };
    assert_eq!(
        voucher_key(8).issue(unnamed).tag,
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
    assert_eq!(Method::List.listener(), Listener::Query);
    assert_eq!(Method::Head.access(), Some(Access::Write));
    assert_eq!(Method::Append.access(), Some(Access::Write));
    assert_eq!(Method::Search.access(), Some(Access::Search));
    assert_eq!(Method::Show.access(), Some(Access::Read));
    assert_eq!(Method::List.access(), None);
}

#[test]
fn methods_are_named_as_reports_give_them() {
    let named = [
        Method::Head,
        Method::Append,
        Method::Search,
        Method::Show,
        Method::List,
    ]
    .map(Method::name);
    assert_eq!(named, ["head", "append", "search", "show", "list"]);
}

fn search_args() -> SearchArgs {
    SearchArgs {
        query: Query {
            terms: vec!["needle".to_owned()],
            ..Query::default()
        },
    }
}

fn show_args() -> ShowArgs {
    ShowArgs {
        entry: "zyxwvuts".to_owned(),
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
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().keys(CONNECTION));
    client.search(Some(TOPIC), &search_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    read(&bytes).sent().clone()
}

/// Returns the voucher the ACL server issues for `sent` on `CONNECTION`.
fn voucher_for(sent: &Sent) -> Voucher {
    voucher_key(8).issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([5; 16]),
        topic: TOPIC,
        named: true,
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
        |authorized| authorized.named = false,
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
        ConnectionKeys {
            request: RequestKey::new(Zeroizing::new([0; RequestKey::LEN])),
            response: root().response_key(CONNECTION),
        },
    );
    client.search(Some(TOPIC), &altered).unwrap();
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
            topic: Bytes::copy_from_slice(&TOPIC.0),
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

/// Returns `message`, a request, naming `topic` as its topic field.
fn naming(mut message: QueryClientMessage, topic: &[u8]) -> QueryClientMessage {
    let Some(query_client_message::Body::Request(request)) = &mut message.body else {
        panic!("not a request");
    };
    request.topic = Bytes::copy_from_slice(topic);
    message
}

#[test]
fn a_request_runs_only_under_a_voucher_for_the_topic_it_names() {
    let other = TopicId([9; 16]);
    let sent = sent_search();
    let elsewhere = voucher_key(8).issue(Authorized {
        topic: other,
        ..voucher_for(&sent).authorized
    });
    assert!(matches!(
        rejected(&Forwarded::new(elsewhere, sent)),
        Rejection::Request
    ));

    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().keys(CONNECTION));
    client.show(Some(other), &show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let sent = read(&bytes).sent().clone();
    assert!(matches!(
        query::open_show(&worker_keys(), &Forwarded::new(voucher_for(&sent), sent), 0),
        Err(CheckError::Rejected(Rejection::Request))
    ));

    let named = read(&claimed(
        &naming(search_message(0), &[6; 16]),
        Method::Search,
        0,
    ));
    assert_eq!(named.topic(), Some(TOPIC));
    for len in [0, 15, 17] {
        let read = read(&claimed(
            &naming(search_message(0), &vec![6; len]),
            Method::Search,
            0,
        ));
        assert_eq!(read.topic(), None, "{len}");
        let forwarded = Forwarded::new(voucher_for(read.sent()), read.sent().clone());
        assert!(matches!(rejected(&forwarded), Rejection::Request), "{len}");
    }
}

/// Returns `sent` with the voucher the ACL server issues for a request
/// whose front named no topic, on [`TOPIC`], the identity's only one.
fn unnamed_voucher(sent: &Sent) -> Voucher {
    voucher_key(8).issue(Authorized {
        named: false,
        ..voucher_for(sent).authorized
    })
}

/// Returns a search with the topic field `topic`, as its client sent it.
fn search_naming(topic: &[u8]) -> Sent {
    read(&claimed(
        &naming(search_message(0), topic),
        Method::Search,
        0,
    ))
    .sent()
    .clone()
}

#[test]
fn a_request_naming_no_topic_runs_on_the_voucher_s_topic_only_under_a_voucher_saying_so() {
    let mut client = QueryClient::new(Limits { max_in_flight: 2 }, root().keys(CONNECTION));
    client.search(None, &search_args()).unwrap();
    client.show(None, &show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = QueryServer::new(Limits { max_in_flight: 2 });
    server.push(&bytes);
    let search = server.next_request().unwrap().unwrap();
    let show = server.next_request().unwrap().unwrap();
    assert_eq!((search.topic(), show.topic()), (None, None));
    let (search, show) = (search.sent().clone(), show.sent().clone());
    assert_eq!(
        opened(&Forwarded::new(unnamed_voucher(&search), search.clone()), 0).unwrap(),
        search_args()
    );
    assert_eq!(
        query::open_show(
            &worker_keys(),
            &Forwarded::new(unnamed_voucher(&show), show.clone()),
            0
        )
        .unwrap(),
        Ok(show_args())
    );
    assert!(matches!(
        rejected(&Forwarded::new(voucher_for(&search), search)),
        Rejection::Request
    ));
    assert!(matches!(
        query::open_show(&worker_keys(), &Forwarded::new(voucher_for(&show), show), 0),
        Err(CheckError::Rejected(Rejection::Request))
    ));
}

#[test]
fn a_request_naming_a_topic_is_rejected_under_a_voucher_saying_the_front_named_none() {
    let sent = sent_search();
    assert!(matches!(
        rejected(&Forwarded::new(unnamed_voucher(&sent), sent)),
        Rejection::Request
    ));
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().keys(CONNECTION));
    client.show(Some(TOPIC), &show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let sent = read(&bytes).sent().clone();
    assert!(matches!(
        query::open_show(
            &worker_keys(),
            &Forwarded::new(unnamed_voucher(&sent), sent),
            0
        ),
        Err(CheckError::Rejected(Rejection::Request))
    ));
}

#[test]
fn a_topic_field_neither_empty_nor_16_bytes_is_invalid_under_a_voucher_naming_none() {
    for len in [1, 15, 17] {
        let sent = search_naming(&vec![6; len]);
        let forwarded = Forwarded::new(unnamed_voucher(&sent), sent);
        assert_eq!(
            query::open_search(&worker_keys(), &forwarded, 0).unwrap(),
            Err(format!("the topic id is {len} bytes, not 16 or none")),
        );
        assert!(
            matches!(
                query::open_search(&worker_keys(), &forwarded, EXPIRY),
                Err(CheckError::Expired)
            ),
            "{len}"
        );
    }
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
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().keys(CONNECTION));
    client.show(Some(TOPIC), &show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let sent = read(&bytes).sent().clone();
    let forwarded = Forwarded::new(voucher_for(&sent), sent);
    assert_eq!(
        query::open_show(&worker_keys(), &forwarded, 0).unwrap(),
        Ok(show_args())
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

#[test]
fn a_response_mac_is_keyed_blake3_over_its_label_id_hash_and_message() {
    let key = ResponseKey::new(Zeroizing::new([3; ResponseKey::LEN]));
    let id = 0x0102_0304_0506_0708_u64;
    let message = b"the response's bytes".to_vec();
    let mut input = b"taipe response v1".to_vec();
    input.extend_from_slice(&id.to_le_bytes());
    input.extend_from_slice(&[7; 32]);
    input.extend_from_slice(&message);
    let response = key.response(id, &[7; 32], message.clone());
    assert_eq!(response.message(), message);
    assert_eq!(
        *response.tag(),
        *blake3::keyed_hash(&[3; 32], &input).as_bytes()
    );
}

#[test]
fn an_end_mac_is_keyed_blake3_over_its_label_and_message() {
    let key = ResponseKey::new(Zeroizing::new([3; ResponseKey::LEN]));
    let message = b"the end's bytes".to_vec();
    let mut input = b"taipe end v1".to_vec();
    input.extend_from_slice(&message);
    let end = key.end(message.clone());
    assert_eq!(end.message(), message);
    assert_eq!(*end.tag(), *blake3::keyed_hash(&[3; 32], &input).as_bytes());
}

#[test]
fn a_response_key_is_derived_from_the_root_and_the_connection_id_apart_from_its_request_key() {
    let mut material = [9; 32].to_vec();
    material.extend_from_slice(&CONNECTION.0);
    let expected = blake3::derive_key("taipe response key v1", &material);
    let tag = |key: &ResponseKey| *key.end(b"end".to_vec()).tag();
    let derived = root().response_key(CONNECTION);
    assert_eq!(
        tag(&derived),
        tag(&ResponseKey::new(Zeroizing::new(expected)))
    );
    assert_ne!(tag(&derived), tag(&root().response_key(OTHER_CONNECTION)));
    assert_ne!(
        expected,
        blake3::derive_key("taipe request key v1", &material)
    );
    let keys = root().keys(CONNECTION);
    assert_eq!(tag(&keys.response), tag(&derived));
    assert_eq!(
        keys.request.mac(Method::Head, 1, &[7; 32]),
        root()
            .request_key(CONNECTION)
            .mac(Method::Head, 1, &[7; 32])
    );
}

#[test]
fn a_denial_voucher_is_keyed_blake3_over_its_fields_and_the_topic_it_names_if_any() {
    let id = 0x1112_1314_1516_1718_u64;
    let other = TopicId([9; 16]);
    let mut tags = Vec::new();
    for (topic, named) in [
        (None, vec![0]),
        (Some(TOPIC), [&[1][..], &[6; 16]].concat()),
        (Some(other), [&[1][..], &[9; 16]].concat()),
    ] {
        let mut input = b"taipe denial v1".to_vec();
        input.extend_from_slice(&[1; 16]);
        input.extend_from_slice(&named);
        input.push(3);
        input.extend_from_slice(&id.to_le_bytes());
        input.extend_from_slice(&[7; 32]);
        let voucher = voucher_key(8).deny(CONNECTION, topic, Method::Search, id, [7; 32]);
        assert_eq!(
            (
                voucher.connection,
                voucher.topic,
                voucher.method,
                voucher.id,
                voucher.hash
            ),
            (CONNECTION, topic, Method::Search, id, [7; 32])
        );
        assert_eq!(
            voucher.tag,
            *blake3::keyed_hash(&[8; 32], &input).as_bytes()
        );
        tags.push(voucher.tag);
    }
    assert!(tags[0] != tags[1] && tags[1] != tags[2] && tags[0] != tags[2]);
}

#[test]
fn a_list_voucher_is_keyed_blake3_over_its_fields_and_each_topic_counted_and_length_prefixed() {
    let id = 0x1112_1314_1516_1718_u64;
    let expiry = 0x2122_2324_2526_2728_u64;
    let page = TopicPage {
        topics: vec![
            ListedTopic {
                id: TopicId([6; 16]),
                name: "work".into(),
                capabilities: Capabilities::READ,
            },
            ListedTopic {
                id: TopicId([9; 16]),
                name: "home lab".into(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            },
        ],
        more: true,
    };
    let mut input = b"taipe list v1".to_vec();
    input.extend_from_slice(&[1; 16]);
    input.push(5);
    input.extend_from_slice(&id.to_le_bytes());
    input.extend_from_slice(&[7; 32]);
    input.extend_from_slice(&expiry.to_le_bytes());
    input.extend_from_slice(&2_u32.to_le_bytes());
    input.extend_from_slice(&[6; 16]);
    input.push(1);
    input.extend_from_slice(&4_u32.to_le_bytes());
    input.extend_from_slice(b"work");
    input.extend_from_slice(&[9; 16]);
    input.push(3);
    input.extend_from_slice(&8_u32.to_le_bytes());
    input.extend_from_slice(b"home lab");
    input.push(1);
    let voucher = voucher_key(8).list(CONNECTION, id, [7; 32], expiry, page.clone());
    assert_eq!(
        (
            voucher.connection,
            voucher.id,
            voucher.hash,
            voucher.expiry,
            voucher.page
        ),
        (CONNECTION, id, [7; 32], expiry, page)
    );
    assert_eq!(
        voucher.tag,
        *blake3::keyed_hash(&[8; 32], &input).as_bytes()
    );
}

#[test]
fn a_fence_voucher_is_keyed_blake3_over_the_connection_and_the_hellos_timestamp() {
    let hello = 0x2122_2324_2526_2728_u64;
    let mut input = b"taipe fence v1".to_vec();
    input.extend_from_slice(&[1; 16]);
    input.extend_from_slice(&hello.to_le_bytes());
    let voucher = voucher_key(8).fence(CONNECTION, hello);
    assert_eq!((voucher.connection, voucher.hello), (CONNECTION, hello));
    assert_eq!(
        voucher.tag,
        *blake3::keyed_hash(&[8; 32], &input).as_bytes()
    );
}

/// Returns the denial voucher the ACL server issues for `sent` on
/// `CONNECTION`, a search or a show naming `TOPIC`.
fn denial_for(sent: &Sent) -> DenialVoucher {
    let topic = matches!(sent.method, Method::Search | Method::Show).then_some(TOPIC);
    denial_naming(sent, topic)
}

/// Returns the denial voucher the ACL server issues for `sent` on
/// `CONNECTION`, naming `topic`.
fn denial_naming(sent: &Sent, topic: Option<TopicId>) -> DenialVoucher {
    voucher_key(8).deny(CONNECTION, topic, sent.method, sent.id, sent.hash)
}

fn genuine_denied() -> Forwarded<DenialVoucher> {
    let sent = sent_search();
    Forwarded::new(denial_for(&sent), sent)
}

fn denial_rejected(denied: &Forwarded<DenialVoucher>) -> Rejection {
    query::open_denied(&worker_keys(), denied).unwrap_err()
}

#[test]
fn a_genuine_denied_request_opens_to_a_denial() {
    assert_eq!(
        query::open_denied(&worker_keys(), &genuine_denied()).unwrap(),
        query::Answer::Denied
    );
}

#[test]
fn a_denied_request_is_answered_only_under_a_denial_voucher_for_the_topic_it_names_or_none() {
    let sent = sent_search();
    for topic in [Some(TopicId([9; 16])), None] {
        let denied = Forwarded::new(denial_naming(&sent, topic), sent.clone());
        assert!(
            matches!(denial_rejected(&denied), Rejection::Request),
            "{topic:?}"
        );
    }
    for len in [0, 15, 17] {
        let malformed = read(&claimed(
            &naming(search_message(0), &vec![6; len]),
            Method::Search,
            0,
        ))
        .sent()
        .clone();
        let denied = Forwarded::new(denial_naming(&malformed, Some(TOPIC)), malformed.clone());
        assert!(
            matches!(denial_rejected(&denied), Rejection::Request),
            "{len}"
        );
        let denied = Forwarded::new(denial_naming(&malformed, None), malformed);
        let expected = if len == 0 {
            query::Answer::Denied
        } else {
            query::Answer::Invalid(format!("the topic id is {len} bytes, not 16 or none"))
        };
        assert_eq!(
            query::open_denied(&worker_keys(), &denied).unwrap(),
            expected,
            "{len}"
        );
    }
}

#[test]
fn a_denial_voucher_with_any_field_altered_or_issued_under_another_key_is_rejected() {
    let alterations: Vec<fn(&mut DenialVoucher)> = vec![
        |voucher| voucher.connection = OTHER_CONNECTION,
        |voucher| voucher.topic = None,
        |voucher| voucher.topic = Some(TopicId([9; 16])),
        |voucher| voucher.method = Method::Show,
        |voucher| voucher.id += 1,
        |voucher| voucher.hash[31] ^= 1,
        |voucher| voucher.tag[0] ^= 1,
    ];
    for alter in alterations {
        let mut denied = genuine_denied();
        alter(&mut denied.voucher);
        assert!(matches!(denial_rejected(&denied), Rejection::Voucher));
    }
    let mut denied = genuine_denied();
    let DenialVoucher {
        connection,
        topic,
        method,
        id,
        hash,
        ..
    } = denied.voucher;
    denied.voucher = voucher_key(7).deny(connection, topic, method, id, hash);
    assert!(matches!(denial_rejected(&denied), Rejection::Voucher));
}

#[test]
fn a_denial_voucher_for_altered_bytes_another_connection_or_another_id_is_rejected() {
    let denied = genuine_denied();
    let DenialVoucher {
        connection,
        method,
        id,
        hash,
        ..
    } = denied.voucher;
    let reissued = |connection, method, id, hash: [u8; 32]| Forwarded {
        voucher: voucher_key(8).deny(connection, Some(TOPIC), method, id, hash),
        ..denied.clone()
    };
    let mut altered_hash = hash;
    altered_hash[0] ^= 1;
    assert!(matches!(
        denial_rejected(&reissued(connection, method, id, altered_hash)),
        Rejection::Hash
    ));
    assert!(matches!(
        denial_rejected(&reissued(OTHER_CONNECTION, method, id, hash)),
        Rejection::Mac
    ));
    assert!(matches!(
        denial_rejected(&reissued(connection, method, id + 1, hash)),
        Rejection::Mac
    ));
    let mut altered_bytes = denied.clone();
    let mut bytes = altered_bytes.bytes.to_vec();
    let term = bytes
        .windows(b"needle".len())
        .position(|window| window == b"needle")
        .unwrap();
    bytes[term] = b'p';
    altered_bytes.bytes = Bytes::from(bytes);
    assert!(matches!(denial_rejected(&altered_bytes), Rejection::Hash));
}

#[test]
fn a_denied_request_other_than_the_one_its_denial_voucher_names_is_rejected() {
    let as_show = Sent {
        method: Method::Show,
        ..read(&claimed(&search_message(0), Method::Show, 0))
            .sent()
            .clone()
    };
    let denied = Forwarded::new(denial_for(&as_show), as_show);
    assert!(matches!(denial_rejected(&denied), Rejection::Request));

    let as_five = Sent {
        id: 5,
        ..read(&claimed(&search_message(4), Method::Search, 5))
            .sent()
            .clone()
    };
    let denied = Forwarded::new(denial_for(&as_five), as_five);
    assert!(matches!(denial_rejected(&denied), Rejection::Request));
}

#[test]
fn a_denied_show_and_a_denied_search_its_worker_would_refuse_as_invalid_open() {
    let mut client = QueryClient::new(Limits { max_in_flight: 1 }, root().keys(CONNECTION));
    client.show(Some(TOPIC), &show_args()).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let sent = read(&bytes).sent().clone();
    query::open_denied(&worker_keys(), &Forwarded::new(denial_for(&sent), sent)).unwrap();

    let unordered = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            topic: Bytes::copy_from_slice(&TOPIC.0),
            body: Some(query_request::Body::Search(v1::SearchRequest::default())),
        })),
    };
    let sent = read(&claimed(&unordered, Method::Search, 0)).sent().clone();
    let forwarded = Forwarded::new(voucher_for(&sent), sent.clone());
    assert!(matches!(
        query::open_search(&worker_keys(), &forwarded, 0),
        Ok(Err(_))
    ));
    query::open_denied(&worker_keys(), &Forwarded::new(denial_for(&sent), sent)).unwrap();
}

/// Returns the head and the append a collector on `CONNECTION` sends, as
/// its front reads them.
fn sent_head_and_append() -> (Sent, Sent) {
    let ingest_limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 2,
    };
    let mut client = IngestClient::new(ingest_limits, root().keys(CONNECTION));
    client.head(b"/a").unwrap();
    let append = taipe_core::log::Append::continuing(
        Head::empty(0),
        "claude-code-cli".into(),
        vec![taipe_core::log::Line::Whole(Bytes::from_static(b"{}\n"))],
    );
    client.append(b"/a", &append).unwrap();
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let budget = ingest::Budget::new(
        u64::MAX,
        std::time::Duration::from_secs(1),
        std::rc::Rc::new(taipe_wire::OsRandom),
    );
    let mut server = IngestServer::new(ingest_limits, budget);
    server.push(&bytes);
    let now = SystemClock.now();
    let head = server.next_request(now).unwrap().unwrap().sent().clone();
    let append = server.next_request(now).unwrap().unwrap().sent().clone();
    (head, append)
}

#[test]
fn a_denied_head_and_append_open_and_one_denied_as_the_other_is_rejected() {
    let (head, append) = sent_head_and_append();
    for sent in [&head, &append] {
        let denied = Forwarded::new(denial_for(sent), sent.clone());
        ingest::open_denied(&worker_keys(), &denied, 1 << 20).unwrap();
    }
    let head_as_append = Sent {
        method: Method::Append,
        mac: root()
            .request_key(CONNECTION)
            .mac(Method::Append, head.id, &head.hash),
        ..head
    };
    let denied = Forwarded::new(denial_for(&head_as_append), head_as_append);
    assert!(matches!(
        ingest::open_denied(&worker_keys(), &denied, 1 << 20),
        Err(Rejection::Request)
    ));
    let search_on_ingest = Forwarded::new(denial_for(&sent_search()), sent_search());
    assert!(matches!(
        ingest::open_denied(&worker_keys(), &search_on_ingest, 1 << 20),
        Err(Rejection::Request)
    ));
}

#[test]
fn a_denied_head_or_append_under_a_denial_voucher_naming_a_topic_is_rejected() {
    let (head, append) = sent_head_and_append();
    for sent in [head, append] {
        let denied = Forwarded::new(denial_naming(&sent, Some(TOPIC)), sent.clone());
        assert!(
            matches!(
                ingest::open_denied(&worker_keys(), &denied, 1 << 20),
                Err(Rejection::Request)
            ),
            "{:?}",
            sent.method
        );
        let mut forged = Forwarded::new(denial_naming(&sent, Some(TOPIC)), sent);
        forged.mac[0] ^= 1;
        assert!(matches!(
            ingest::open_denied(&worker_keys(), &forged, 1 << 20),
            Err(Rejection::Mac)
        ));
    }
}

#[test]
fn a_denied_append_whose_bytes_or_mac_were_altered_is_rejected() {
    let (_, append) = sent_head_and_append();
    let denied = Forwarded::new(denial_for(&append), append);
    let mut altered_bytes = denied.clone();
    let mut bytes = altered_bytes.bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    altered_bytes.bytes = Bytes::from(bytes);
    assert!(matches!(
        ingest::open_denied(&worker_keys(), &altered_bytes, 1 << 20),
        Err(Rejection::Hash)
    ));
    let mut altered_mac = denied;
    altered_mac.mac[0] ^= 1;
    assert!(matches!(
        ingest::open_denied(&worker_keys(), &altered_mac, 1 << 20),
        Err(Rejection::Mac)
    ));
}

#[test]
fn a_denial_voucher_naming_a_head_or_an_append_is_rejected_by_the_query_worker() {
    let search = sent_search();
    for method in [Method::Head, Method::Append] {
        let claimed = Sent {
            method,
            mac: root()
                .request_key(CONNECTION)
                .mac(method, search.id, &search.hash),
            ..search.clone()
        };
        let denied = Forwarded::new(denial_for(&claimed), claimed);
        assert!(
            matches!(denial_rejected(&denied), Rejection::Request),
            "{method:?}"
        );
    }
}

#[test]
fn a_genuine_fence_voucher_opens_to_the_fenced_connections_response_key() {
    let voucher = voucher_key(8).fence(CONNECTION, 42);
    let key = worker_keys().open_fence(&voucher).unwrap();
    assert_eq!(
        key.end(b"end".to_vec()).tag(),
        root().response_key(CONNECTION).end(b"end".to_vec()).tag()
    );
}

#[test]
fn a_fence_voucher_with_any_field_altered_or_issued_under_another_key_is_rejected() {
    let alterations: Vec<fn(&mut FenceVoucher)> = vec![
        |voucher| voucher.connection = OTHER_CONNECTION,
        |voucher| voucher.hello += 1,
        |voucher| voucher.tag[0] ^= 1,
    ];
    for alter in alterations {
        let mut voucher = voucher_key(8).fence(CONNECTION, 42);
        alter(&mut voucher);
        assert!(matches!(
            worker_keys().open_fence(&voucher),
            Err(Rejection::Voucher)
        ));
    }
    assert!(matches!(
        worker_keys().open_fence(&voucher_key(7).fence(CONNECTION, 42)),
        Err(Rejection::Voucher)
    ));
}
