#![no_main]

use std::rc::Rc;
use std::sync::LazyLock;
use std::time::Duration;

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::clock::Instant;
use taipe_core::log::{self, Harness, IdentityId, Line, TopicId};
use taipe_core::registry::{Capabilities, ListedTopic, TopicPage};
use taipe_core::search::Query;
use taipe_fuzz::Repeating;
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, DenialVoucher, Forwarded, ListVoucher, MAC_LEN,
    Method, Sent, Voucher, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{self, IngestClient, IngestServer};
use taipe_wire::query::{self, ListArgs, QueryClient, QueryServer, SearchArgs, ShowArgs};
use zeroize::Zeroizing;

const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
const TOPIC: TopicId = TopicId([5; 16]);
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
        Method::List => unreachable!("a list is forwarded under a list voucher"),
    }
}

/// Returns whether the worker takes `listed` as a list.
fn list_opens(listed: &Forwarded<ListVoucher>) -> bool {
    query::open_list(&KEYS, listed, 0).is_ok()
}

/// Returns whether the worker takes `denied` as the request its denial
/// voucher names.
fn denies(denied: &Forwarded<DenialVoucher>) -> bool {
    match denied.voucher.method {
        Method::Head | Method::Append => ingest::open_denied(&KEYS, denied, CEILING).is_ok(),
        Method::Search | Method::Show | Method::List => query::open_denied(&KEYS, denied).is_ok(),
    }
}

/// Returns the topic a denial voucher for the request `authorized` names
/// carries: the topic of a search or a show, and none for the others, which
/// name none.
fn denial_topic(authorized: &Authorized) -> Option<TopicId> {
    match authorized.method {
        Method::Search | Method::Show => Some(authorized.topic),
        Method::Head | Method::Append | Method::List => None,
    }
}

/// Returns `forwarded`'s bytes and MAC under a genuine denial voucher for
/// the request `voucher` names.
fn denied(voucher: &Voucher, forwarded: &Forwarded) -> Forwarded<DenialVoucher> {
    let named = &voucher.authorized;
    Forwarded {
        voucher: voucher_key().deny(
            named.connection,
            denial_topic(named),
            named.method,
            named.id,
            named.hash,
        ),
        bytes: forwarded.bytes.clone(),
        mac: forwarded.mac,
    }
}

/// Returns `listed`'s bytes and MAC under a genuine denial voucher for the
/// list `voucher` names.
fn denied_list(voucher: &ListVoucher, listed: &Forwarded<ListVoucher>) -> Forwarded<DenialVoucher> {
    Forwarded {
        voucher: voucher_key().deny(
            voucher.connection,
            None,
            Method::List,
            voucher.id,
            voucher.hash,
        ),
        bytes: listed.bytes.clone(),
        mac: listed.mac,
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
            let path = &input[..input.len().min(ingest::MAX_PATH)];
            if method == Method::Head {
                client.head(path).unwrap();
            } else {
                let mut line = input.to_vec();
                line.push(b'\n');
                let append = log::Append::continuing(
                    log::Head::empty(0),
                    Harness::from("claude-code-cli"),
                    vec![Line::Whole(Bytes::from(line))],
                );
                client.append(path, &append).unwrap();
            }
            let mut bytes = Vec::new();
            client.drain_output(&mut bytes);
            let mut server = IngestServer::new(
                limits,
                ingest::Budget::new(
                    u64::MAX,
                    Duration::from_secs(1),
                    Rc::new(Repeating::default()),
                ),
            );
            server.push(&bytes);
            server
                .next_request(Instant::from_nanos(0))
                .unwrap()
                .unwrap()
                .sent()
                .clone()
        }
        Method::Search | Method::Show | Method::List => {
            let limits = query::Limits { max_in_flight: 1 };
            let mut client = QueryClient::new(limits, keys());
            match method {
                Method::Search => {
                    let search = SearchArgs {
                        query: Query {
                            terms: vec![text],
                            ..Query::default()
                        },
                    };
                    client.search(Some(TOPIC), &search).unwrap();
                }
                Method::Show => {
                    let show = ShowArgs {
                        entry: text,
                        before: 1,
                        after: 1,
                        from: None,
                    };
                    client.show(Some(TOPIC), &show).unwrap();
                }
                _ => {
                    let after = input.first_chunk().map(|id| TopicId(*id));
                    client.list(ListArgs { after }).unwrap();
                }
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
        topic: TOPIC,
        named: matches!(sent.method, Method::Search | Method::Show),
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

/// Returns `sent`, a list, with its genuine MAC and a list voucher issued
/// for it, whose page holds one topic, named `name`.
fn genuine_list(sent: Sent, name: String) -> Forwarded<ListVoucher> {
    let page = TopicPage {
        topics: vec![ListedTopic {
            id: TOPIC,
            name,
            capabilities: Capabilities::READ,
        }],
        more: false,
    };
    let voucher = voucher_key().list(CONNECTION, sent.id, sent.hash, u64::MAX, page);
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
    flat.push(u8::from(authorized.named));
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
    let method = match flat[49] {
        1 => Method::Head,
        2 => Method::Append,
        3 => Method::Search,
        4 => Method::Show,
        5 => Method::List,
        _ => method,
    };
    Forwarded {
        voucher: Voucher {
            authorized: Authorized {
                connection: ConnectionId(array(0)),
                identity: IdentityId(array(16)),
                topic: TopicId(array(32)),
                named: flat[48] != 0,
                method,
                id: u64::from_le_bytes(take(50, 8).try_into().unwrap()),
                hash: take(58, 32).try_into().unwrap(),
                expiry: u64::from_le_bytes(take(90, 8).try_into().unwrap()),
            },
            tag: take(98, MAC_LEN).try_into().unwrap(),
        },
        mac: take(VOUCHER_LEN, MAC_LEN).try_into().unwrap(),
        bytes: Bytes::copy_from_slice(&flat[VOUCHER_LEN + MAC_LEN..]),
    }
}

/// Bytes of a voucher as [`flat`] lays it out.
const VOUCHER_LEN: usize = 16 * 3 + 1 + 1 + 8 + 32 + 8 + MAC_LEN;

/// Returns `listed` with the byte at `at`, counted across its layout as
/// [`flat_list`] lays it out, xored with `flip`.
fn altered_list(listed: &Forwarded<ListVoucher>, at: usize, flip: u8) -> Forwarded<ListVoucher> {
    let mut flat = flat_list(listed);
    let at = at % flat.len();
    flat[at] ^= flip;
    listed_of(&flat, listed.voucher.page.topics[0].name.len())
}

/// Lays `listed` out as its list voucher's fields, those of its page's one
/// topic but the name among them, and tag, the MAC, the topic's name and
/// the bytes.
fn flat_list(listed: &Forwarded<ListVoucher>) -> Vec<u8> {
    let voucher = &listed.voucher;
    let topic = &voucher.page.topics[0];
    let Capabilities { read, search } = topic.capabilities;
    let mut flat = Vec::new();
    flat.extend_from_slice(&voucher.connection.0);
    flat.extend_from_slice(&voucher.id.to_le_bytes());
    flat.extend_from_slice(&voucher.hash);
    flat.extend_from_slice(&voucher.expiry.to_le_bytes());
    flat.extend_from_slice(&topic.id.0);
    flat.push(u8::from(read) | u8::from(search) << 1);
    flat.push(u8::from(voucher.page.more));
    flat.extend_from_slice(&voucher.tag);
    flat.extend_from_slice(&listed.mac);
    flat.extend_from_slice(topic.name.as_bytes());
    flat.extend_from_slice(&listed.bytes);
    flat
}

/// Reads a forwarded list from `flat`, laid out as [`flat_list`] lays it
/// out with a topic name of `name` bytes.
fn listed_of(flat: &[u8], name: usize) -> Forwarded<ListVoucher> {
    let mut flat = flat.to_vec();
    flat.resize(flat.len().max(LIST_VOUCHER_LEN + MAC_LEN), 0);
    let take = |at: usize, len: usize| &flat[at..at + len];
    let rest = &flat[LIST_VOUCHER_LEN + MAC_LEN..];
    let (name, bytes) = rest.split_at(name.min(rest.len()));
    Forwarded {
        voucher: ListVoucher {
            connection: ConnectionId(take(0, 16).try_into().unwrap()),
            id: u64::from_le_bytes(take(16, 8).try_into().unwrap()),
            hash: take(24, 32).try_into().unwrap(),
            expiry: u64::from_le_bytes(take(56, 8).try_into().unwrap()),
            page: TopicPage {
                topics: vec![ListedTopic {
                    id: TopicId(take(64, 16).try_into().unwrap()),
                    name: String::from_utf8_lossy(name).into_owned(),
                    capabilities: Capabilities {
                        read: flat[80] & 1 != 0,
                        search: flat[80] & 2 != 0,
                    },
                }],
                more: flat[81] != 0,
            },
            tag: take(82, MAC_LEN).try_into().unwrap(),
        },
        mac: take(LIST_VOUCHER_LEN, MAC_LEN).try_into().unwrap(),
        bytes: Bytes::copy_from_slice(bytes),
    }
}

/// Bytes of a list voucher as [`flat_list`] lays it out, without its
/// topic's name.
const LIST_VOUCHER_LEN: usize = 16 + 8 + 32 + 8 + 16 + 1 + 1 + MAC_LEN;

/// Checks of a list what the target checks of the other requests, under a
/// list voucher: `rest` is a forwarded list as [`flat_list`] lays one out
/// with an empty name if `forged`, and otherwise, after a position and a
/// value to xor there, what a genuine list is made of.
fn list(forged: bool, rest: &[u8]) {
    if forged {
        let listed = listed_of(rest, 0);
        assert!(!list_opens(&listed), "no forged request opens");
        let ListVoucher {
            connection,
            id,
            hash,
            tag,
            ..
        } = listed.voucher;
        let forged = Forwarded {
            voucher: DenialVoucher {
                connection,
                topic: None,
                method: Method::List,
                id,
                hash,
                tag,
            },
            bytes: listed.bytes.clone(),
            mac: listed.mac,
        };
        assert!(!denies(&forged), "no forged denial opens");
        return;
    }
    let [a, b, flip, input @ ..] = rest else {
        return;
    };
    let name = String::from_utf8_lossy(input).into_owned();
    let listed = genuine_list(sent(Method::List, input), name);
    assert_eq!(
        query::open_list(&KEYS, &listed, 0).ok().as_ref(),
        Some(&listed.voucher.page),
        "a genuine list opens as its list voucher's page"
    );
    assert!(
        denies(&denied_list(&listed.voucher, &listed)),
        "a genuine denied request opens"
    );
    let at = usize::from(u16::from_le_bytes([*a, *b]));
    let altered = altered_list(&listed, at, *flip);
    assert_eq!(
        list_opens(&altered),
        flat_list(&altered) == flat_list(&listed),
        "a request altered anywhere does not open"
    );
    assert_eq!(
        denies(&denied_list(&listed.voucher, &altered)),
        altered.bytes == listed.bytes && altered.mac == listed.mac,
        "a denied request whose bytes or MAC are altered does not open"
    );
}

// The first byte picks the method in its two low bits, or a list if bit 3
// is set, and whether the rest is a forwarded request as `flat` or
// `flat_list` lays one out (bit 2) or, after a position and a value to xor
// there, what a genuine request is made of.
fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    if control & 8 != 0 {
        list(control & 4 != 0, rest);
        return;
    }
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
                topic: denial_topic(authorized),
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
