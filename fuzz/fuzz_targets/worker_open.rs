#![no_main]

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::log::{self, Harness, IdentityId, Line, Lsn, TopicId};
use taipe_core::search::{EntryRef, Query};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, DenialVoucher, Forwarded, MAC_LEN, Method, Sent,
    Voucher, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{self, IngestClient, IngestServer};
use taipe_wire::query::{self, QueryClient, QueryServer, SearchArgs, ShowArgs};
use zeroize::Zeroizing;

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
const CEILING: u64 = 1 << 20;

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([2; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([3; VoucherKey::LEN]))
}

static KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

/// Returns whether the worker takes `forwarded` as a request of `method`.
fn opens(method: Method, forwarded: &Forwarded) -> bool {
    match method {
        Method::Head => ingest::open_head(&KEYS, forwarded, 0).is_ok(),
        Method::Append => ingest::open_append(&KEYS, forwarded, 0, CEILING).is_ok(),
        Method::Search => query::open_search(&KEYS, forwarded, 0).is_ok(),
        Method::Show => query::open_show(&KEYS, forwarded, 0).is_ok(),
    }
}

/// Returns whether the worker takes `denied` as the request its denial
/// voucher names.
fn denies(denied: &Forwarded<DenialVoucher>) -> bool {
    match denied.voucher.method {
        Method::Head | Method::Append => ingest::open_denied(&KEYS, denied, CEILING).is_ok(),
        Method::Search | Method::Show => query::open_denied(&KEYS, denied).is_ok(),
    }
}

/// Returns `forwarded`'s bytes and MAC under a genuine denial voucher for
/// the request `voucher` names.
fn denied(voucher: &Voucher, forwarded: &Forwarded) -> Forwarded<DenialVoucher> {
    let named = &voucher.authorized;
    Forwarded {
        voucher: voucher_key().deny(named.connection, named.method, named.id, named.hash),
        bytes: forwarded.bytes.clone(),
        mac: forwarded.mac,
    }
}

/// Returns the request a client of `method` sends of `input`, as its front
/// reads it.
fn sent(method: Method, input: &[u8]) -> Sent {
    let keys = || root().keys(CONNECTION);
    let text = String::from_utf8_lossy(input).into_owned();
    match method {
        Method::Head | Method::Append => {
            let limits = ingest::Limits {
                line_ceiling: CEILING,
                max_in_flight: 1,
            };
            let mut client = IngestClient::new(limits, keys());
            let path = Path::new(OsStr::from_bytes(
                &input[..input.len().min(ingest::MAX_PATH)],
            ));
            if method == Method::Head {
                client.head(path).unwrap();
            } else {
                let mut line = input.to_vec();
                line.push(b'\n');
                let append = log::Append::continuing(
                    log::Head::empty(0),
                    Harness::from("claude-code"),
                    vec![Line::Whole(Bytes::from(line))],
                );
                client.append(path, &append).unwrap();
            }
            let mut bytes = Vec::new();
            client.drain_output(&mut bytes);
            let mut server = IngestServer::new(
                limits,
                ingest::Budget::new(u64::MAX, Duration::from_secs(1)),
            );
            server.push(&bytes);
            server
                .next_request(Instant::now())
                .unwrap()
                .unwrap()
                .sent()
                .clone()
        }
        Method::Search | Method::Show => {
            let limits = query::Limits { max_in_flight: 1 };
            let mut client = QueryClient::new(limits, keys());
            if method == Method::Search {
                let search = SearchArgs {
                    query: Query {
                        terms: vec![text],
                        ..Query::default()
                    },
                    budget: None,
                };
                client.search(&search).unwrap();
            } else {
                let lsn = input
                    .iter()
                    .fold(0, |lsn, &byte| lsn << 8 | u64::from(byte));
                let show = ShowArgs {
                    entry: EntryRef {
                        lsn: Lsn(lsn),
                        topic_chain: taipe_core::log::Digest::of(input),
                    },
                    before: 1,
                    after: 1,
                    from: None,
                };
                client.show(&show).unwrap();
            }
            let mut bytes = Vec::new();
            client.drain_output(&mut bytes);
            let mut server = QueryServer::new(limits);
            server.push(&bytes);
            server.next_request().unwrap().unwrap().sent().clone()
        }
    }
}

/// Returns `sent` with a voucher issued for it and its genuine MAC.
fn genuine(sent: Sent) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([4; 16]),
        topic: TopicId([5; 16]),
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    let mac = root()
        .request_key(CONNECTION)
        .mac(sent.method, sent.id, &sent.hash);
    Forwarded::new(voucher, Sent { mac, ..sent })
}

/// Returns `forwarded` with the byte at `at`, counted across the voucher's
/// fields, the MAC and the bytes as [`flat`] lays them out, xored with
/// `flip`.
fn altered(forwarded: &Forwarded, at: usize, flip: u8) -> Forwarded {
    let mut flat = flat(forwarded);
    let at = at % flat.len();
    flat[at] ^= flip;
    forwarded_of(&flat, forwarded.voucher.authorized.method)
}

/// Lays `forwarded` out as its voucher's fields and tag, the MAC and the
/// bytes.
fn flat(forwarded: &Forwarded) -> Vec<u8> {
    let authorized = &forwarded.voucher.authorized;
    let mut flat = Vec::new();
    flat.extend_from_slice(&authorized.connection.0);
    flat.extend_from_slice(&authorized.identity.0);
    flat.extend_from_slice(&authorized.topic.0);
    flat.push(authorized.method as u8);
    flat.extend_from_slice(&authorized.id.to_le_bytes());
    flat.extend_from_slice(&authorized.hash);
    flat.extend_from_slice(&authorized.expiry.to_le_bytes());
    flat.extend_from_slice(&forwarded.voucher.tag);
    flat.extend_from_slice(&forwarded.mac);
    flat.extend_from_slice(&forwarded.bytes);
    flat
}

/// Reads a forwarded request from `flat`, laid out as [`flat`] lays it
/// out, a method byte it does not name read as `method`.
fn forwarded_of(flat: &[u8], method: Method) -> Forwarded {
    let mut flat = flat.to_vec();
    flat.resize(flat.len().max(VOUCHER_LEN + MAC_LEN), 0);
    let take = |at: usize, len: usize| &flat[at..at + len];
    let array = |at: usize| -> [u8; 16] { take(at, 16).try_into().unwrap() };
    let method = match flat[48] {
        1 => Method::Head,
        2 => Method::Append,
        3 => Method::Search,
        4 => Method::Show,
        _ => method,
    };
    Forwarded {
        voucher: Voucher {
            authorized: Authorized {
                connection: ConnectionId(array(0)),
                identity: IdentityId(array(16)),
                topic: TopicId(array(32)),
                method,
                id: u64::from_le_bytes(take(49, 8).try_into().unwrap()),
                hash: take(57, 32).try_into().unwrap(),
                expiry: u64::from_le_bytes(take(89, 8).try_into().unwrap()),
            },
            tag: take(97, MAC_LEN).try_into().unwrap(),
        },
        mac: take(VOUCHER_LEN, MAC_LEN).try_into().unwrap(),
        bytes: Bytes::copy_from_slice(&flat[VOUCHER_LEN + MAC_LEN..]),
    }
}

/// Bytes of a voucher as [`flat`] lays it out.
const VOUCHER_LEN: usize = 16 * 3 + 1 + 8 + 32 + 8 + MAC_LEN;

// The first byte picks the method in its two low bits, and whether the rest
// is a forwarded request as `flat` lays one out (bit 2) or, after a
// position and a value to xor there, what a genuine request is made of.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let method = match control & 3 {
        0 => Method::Head,
        1 => Method::Append,
        2 => Method::Search,
        _ => Method::Show,
    };
    if control & 4 != 0 {
        let forwarded = forwarded_of(rest, method);
        assert!(!opens(method, &forwarded), "no forged request opens");
        let authorized = &forwarded.voucher.authorized;
        let forged = Forwarded {
            voucher: DenialVoucher {
                connection: authorized.connection,
                method: authorized.method,
                id: authorized.id,
                hash: authorized.hash,
                tag: forwarded.voucher.tag,
            },
            bytes: forwarded.bytes.clone(),
            mac: forwarded.mac,
        };
        assert!(!denies(&forged), "no forged denial opens");
        return;
    }
    let [a, b, flip, input @ ..] = rest else {
        return;
    };
    let forwarded = genuine(sent(method, input));
    assert!(opens(method, &forwarded), "a genuine request opens");
    assert!(
        denies(&denied(&forwarded.voucher, &forwarded)),
        "a genuine denied request opens"
    );
    let at = usize::from(u16::from_le_bytes([*a, *b]));
    let altered = altered(&forwarded, at, *flip);
    assert_eq!(
        opens(method, &altered),
        flat(&altered) == flat(&forwarded),
        "a request altered anywhere does not open"
    );
    assert_eq!(
        denies(&denied(&forwarded.voucher, &altered)),
        altered.bytes == forwarded.bytes && altered.mac == forwarded.mac,
        "a denied request whose bytes or MAC are altered does not open"
    );
});
