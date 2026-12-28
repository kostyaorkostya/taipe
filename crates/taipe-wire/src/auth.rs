//! What a front carries between its clients, its key holder, its ACL
//! server and its worker, and can neither read nor forge: tickets, which
//! the key holder seals for the ACL server about a connection; the MAC a
//! client sends after each request under its connection's request key, and
//! the one its worker sends after a response under its response key; and
//! vouchers, the ACL server's word to the worker that a request may run or
//! was denied, or that a connection was fenced.

use std::fmt;

use bytes::Bytes;
use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use prost::Message;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Capabilities, PublicKey, TopicPage};
use zeroize::Zeroizing;

use crate::ingest;
use crate::message::{self, MessageReader};
use crate::noise::{HASH_LEN, Hello, KEY_LEN};

/// Names one connection, drawn at random by the key holder when it answers
/// the connection's hello.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ConnectionId(pub [u8; ConnectionId::LEN]);

impl fmt::Display for ConnectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for ConnectionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ConnectionId({self})")
    }
}

impl ConnectionId {
    pub const LEN: usize = 16;
}

/// The listener a connection came through.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Listener {
    Ingest = 0,
    Query = 1,
}

impl Listener {
    /// Returns its name, as the handshake's prologue spells it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Query => "query",
        }
    }
}

/// The key tickets are sealed under.
pub struct TicketKey(Zeroizing<[u8; Self::LEN]>);

impl TicketKey {
    pub const LEN: usize = 32;

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    fn cipher(&self) -> XChaCha20Poly1305 {
        XChaCha20Poly1305::new((&*self.0).into())
    }
}

/// The key holder's account of a hello it answered, for the ACL server,
/// carried by the front: sealed under the ticket key, with the connection
/// it names, the connection's lifetime, its listener and its mint time in
/// the clear, bound to the sealed part as associated data.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Ticket {
    pub connection: ConnectionId,
    /// How long the connection lasts from the mint time, in nanoseconds.
    pub lifetime: u64,
    pub listener: Listener,
    /// When the key holder minted it, in nanoseconds of `CLOCK_MONOTONIC`.
    pub minted: u64,
    pub nonce: [u8; Self::NONCE_LEN],
    /// The hello's client key, timestamp, handshake hash and server key,
    /// encrypted, then the tag.
    pub sealed: Vec<u8>,
}

/// Why a ticket gives nothing: it was not sealed under this ticket key, or
/// was altered since.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[error("the ticket does not open under the ticket key")]
pub struct Unopened;

impl Ticket {
    pub const NONCE_LEN: usize = 24;
    const LABEL: &[u8] = b"taipe ticket v1";
    const TIME_LEN: usize = size_of::<u64>();
    const AD_LEN: usize =
        Self::LABEL.len() + ConnectionId::LEN + Self::TIME_LEN + 1 + Self::TIME_LEN;
    const TIMESTAMP_LEN: usize = 8;
    const PLAINTEXT_LEN: usize = KEY_LEN + Self::TIMESTAMP_LEN + HASH_LEN + KEY_LEN;
    const TAG_LEN: usize = 16;

    /// Seals `hello` under `key` with `nonce`, which must never seal another
    /// ticket under the same key, for the connection `connection` of
    /// `listener`, lasting `lifetime` from `minted`.
    ///
    /// # Panics
    ///
    /// Panics if `hello`'s timestamp is before the epoch or past what a `u64`
    /// of nanoseconds holds, which a decrypted hello never is.
    #[must_use]
    pub fn seal(
        key: &TicketKey,
        nonce: [u8; Self::NONCE_LEN],
        connection: ConnectionId,
        lifetime: u64,
        listener: Listener,
        minted: u64,
        hello: &Hello,
    ) -> Self {
        let timestamp = u64::try_from(hello.timestamp.as_nanosecond())
            .expect("a hello's timestamp is a u64 of nanoseconds since the epoch");
        let mut sealed = Vec::with_capacity(Self::PLAINTEXT_LEN + Self::TAG_LEN);
        sealed.extend_from_slice(&hello.key.0);
        sealed.extend_from_slice(&timestamp.to_le_bytes());
        sealed.extend_from_slice(&hello.hash);
        sealed.extend_from_slice(&hello.server);
        let mut ticket = Self {
            connection,
            lifetime,
            listener,
            minted,
            nonce,
            sealed: Vec::new(),
        };
        let tag = key
            .cipher()
            .encrypt_inout_detached(
                &nonce.into(),
                &ticket.associated_data(),
                sealed.as_mut_slice().into(),
            )
            .expect("a ticket is far below XChaCha20-Poly1305's message limit");
        sealed.extend_from_slice(&tag);
        ticket.sealed = sealed;
        ticket
    }

    /// Returns the end of its connection's lifetime, in nanoseconds of
    /// `CLOCK_MONOTONIC`: its mint time plus the lifetime, or the last
    /// nanosecond a `u64` holds if that is later.
    #[must_use]
    pub fn lifetime_end(&self) -> u64 {
        self.minted.saturating_add(self.lifetime)
    }

    /// Returns the hello sealed in it, if it opens under `key`.
    ///
    /// # Errors
    ///
    /// Returns [`Unopened`] if it was not sealed under `key` or was altered.
    pub fn open(&self, key: &TicketKey) -> Result<Hello, Unopened> {
        let (ciphertext, tag) = self
            .sealed
            .split_last_chunk::<{ Self::TAG_LEN }>()
            .ok_or(Unopened)?;
        let mut plaintext: [u8; Self::PLAINTEXT_LEN] =
            ciphertext.try_into().map_err(|_| Unopened)?;
        key.cipher()
            .decrypt_inout_detached(
                &self.nonce.into(),
                &self.associated_data(),
                plaintext.as_mut_slice().into(),
                tag.into(),
            )
            .map_err(|_| Unopened)?;
        Ok(Self::hello(&plaintext))
    }

    fn hello(plaintext: &[u8; Self::PLAINTEXT_LEN]) -> Hello {
        const FIELDS: &str = "a ticket's plaintext holds each of its fields";
        let (client, rest) = plaintext.split_first_chunk::<KEY_LEN>().expect(FIELDS);
        let (timestamp, rest) = rest
            .split_first_chunk::<{ Self::TIMESTAMP_LEN }>()
            .expect(FIELDS);
        let (hash, server) = rest.split_first_chunk::<HASH_LEN>().expect(FIELDS);
        let nanos = i128::from(u64::from_le_bytes(*timestamp));
        Hello {
            key: PublicKey(*client),
            timestamp: jiff::Timestamp::from_nanosecond(nanos)
                .expect("a u64 of nanoseconds since the epoch is a timestamp"),
            hash: *hash,
            server: server.try_into().expect(FIELDS),
        }
    }

    fn associated_data(&self) -> [u8; Self::AD_LEN] {
        let mut ad = [0; Self::AD_LEN];
        let (label, rest) = ad.split_at_mut(Self::LABEL.len());
        label.copy_from_slice(Self::LABEL);
        let (connection, rest) = rest.split_at_mut(ConnectionId::LEN);
        connection.copy_from_slice(&self.connection.0);
        let (lifetime, rest) = rest.split_at_mut(Self::TIME_LEN);
        lifetime.copy_from_slice(&self.lifetime.to_le_bytes());
        let (listener, minted) = rest.split_at_mut(1);
        listener[0] = self.listener as u8;
        minted.copy_from_slice(&self.minted.to_le_bytes());
        ad
    }
}

/// What a request asks, which its client's MAC and its voucher name.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Method {
    Head = 1,
    Append = 2,
    Search = 3,
    Show = 4,
    List = 5,
}

impl Method {
    /// Returns the listener whose clients ask it.
    #[must_use]
    pub fn listener(self) -> Listener {
        match self {
            Self::Head | Self::Append => Listener::Ingest,
            Self::Search | Self::Show | Self::List => Listener::Query,
        }
    }

    /// Returns its name, as reports give it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Append => "append",
            Self::Search => "search",
            Self::Show => "show",
            Self::List => "list",
        }
    }

    /// Returns the access whose capability it needs, `None` for a list,
    /// which needs `list`, held apart from any topic.
    #[must_use]
    pub fn access(self) -> Option<Access> {
        match self {
            Self::Head | Self::Append => Some(Access::Write),
            Self::Search => Some(Access::Search),
            Self::Show => Some(Access::Read),
            Self::List => None,
        }
    }
}

/// Length of a request's or a response's MAC and of a voucher's tag.
pub const MAC_LEN: usize = 32;

/// The key a connection's client MACs its requests under, which the key
/// holder derives for the reply and the worker derives again.
pub struct RequestKey(Zeroizing<[u8; Self::LEN]>);

impl RequestKey {
    pub const LEN: usize = 32;
    const LABEL: &[u8] = b"taipe request v1";

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    pub(crate) fn as_bytes(&self) -> &[u8; Self::LEN] {
        &self.0
    }

    /// Returns the MAC its client sends after the request of `method` and
    /// `id` whose messages, as sent, hash to `hash`.
    #[must_use]
    pub fn mac(&self, method: Method, id: u64, hash: &[u8; HASH_LEN]) -> [u8; MAC_LEN] {
        *self.tag(method, id, hash).as_bytes()
    }

    fn tag(&self, method: Method, id: u64, hash: &[u8; HASH_LEN]) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::LABEL)
            .update(&[method as u8])
            .update(&id.to_le_bytes())
            .update(hash)
            .finalize()
    }

    /// Returns whether `mac` is the MAC of that request, comparing in
    /// constant time.
    fn verifies(
        &self,
        method: Method,
        id: u64,
        hash: &[u8; HASH_LEN],
        mac: &[u8; MAC_LEN],
    ) -> bool {
        self.tag(method, id, hash) == blake3::Hash::from_bytes(*mac)
    }
}

/// The key a connection's worker MACs its responses under, which the key
/// holder derives for the reply and the worker derives again.
pub struct ResponseKey(Zeroizing<[u8; Self::LEN]>);

impl ResponseKey {
    pub const LEN: usize = 32;
    const RESPONSE: &[u8] = b"taipe response v1";
    const END: &[u8] = b"taipe end v1";

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    pub(crate) fn as_bytes(&self) -> &[u8; Self::LEN] {
        &self.0
    }

    /// Returns `message`, the bytes of a response to the request of `id`
    /// whose messages, as sent, hash to `hash`, with its MAC.
    #[must_use]
    pub fn response(&self, id: u64, hash: &[u8; HASH_LEN], message: Vec<u8>) -> Authenticated {
        let tag = *self.response_tag(id, hash, &message).as_bytes();
        Authenticated { message, tag }
    }

    /// Returns `message`, the bytes of an `End`, with its MAC.
    #[must_use]
    pub fn end(&self, message: Vec<u8>) -> Authenticated {
        let tag = *self.end_tag(&message).as_bytes();
        Authenticated { message, tag }
    }

    /// Returns whether `tag` is the MAC of `message` as a response to the
    /// request of `id` whose messages hash to `hash`, comparing in constant
    /// time.
    pub(crate) fn verifies_response(
        &self,
        id: u64,
        hash: &[u8; HASH_LEN],
        message: &[u8],
        tag: &[u8; MAC_LEN],
    ) -> bool {
        self.response_tag(id, hash, message) == blake3::Hash::from_bytes(*tag)
    }

    /// Returns whether `tag` is the MAC of `message` as an `End`, comparing
    /// in constant time.
    pub(crate) fn verifies_end(&self, message: &[u8], tag: &[u8; MAC_LEN]) -> bool {
        self.end_tag(message) == blake3::Hash::from_bytes(*tag)
    }

    fn response_tag(&self, id: u64, hash: &[u8; HASH_LEN], message: &[u8]) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::RESPONSE)
            .update(&id.to_le_bytes())
            .update(hash)
            .update(message)
            .finalize()
    }

    fn end_tag(&self, message: &[u8]) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::END)
            .update(message)
            .finalize()
    }
}

/// A message its worker MACs for a connection's client under the
/// connection's response key: its bytes, length prefix excluded, which the
/// front sends as they are, and the MAC it sends after them. It has no
/// `PartialEq`, as [`Voucher`] has none.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Authenticated {
    message: Vec<u8>,
    tag: [u8; MAC_LEN],
}

impl Authenticated {
    #[must_use]
    pub fn message(&self) -> &[u8] {
        &self.message
    }

    #[must_use]
    pub fn tag(&self) -> &[u8; MAC_LEN] {
        &self.tag
    }
}

/// The keys of one connection, which its reply announces.
pub struct ConnectionKeys {
    pub request: RequestKey,
    pub response: ResponseKey,
}

/// The root every request and response key of a group's start derives
/// from, with the connection's id.
pub struct ConnectionKeyRoot(Zeroizing<[u8; Self::LEN]>);

impl ConnectionKeyRoot {
    pub const LEN: usize = 32;
    const REQUEST: &str = "taipe request key v1";
    const RESPONSE: &str = "taipe response key v1";

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    /// Returns the keys of the connection `connection`.
    #[must_use]
    pub fn keys(&self, connection: ConnectionId) -> ConnectionKeys {
        ConnectionKeys {
            request: self.request_key(connection),
            response: self.response_key(connection),
        }
    }

    /// Returns the request key of the connection `connection`.
    #[must_use]
    pub fn request_key(&self, connection: ConnectionId) -> RequestKey {
        RequestKey(self.derive(Self::REQUEST, connection))
    }

    /// Returns the response key of the connection `connection`.
    #[must_use]
    pub fn response_key(&self, connection: ConnectionId) -> ResponseKey {
        ResponseKey(self.derive(Self::RESPONSE, connection))
    }

    fn derive(&self, context: &str, connection: ConnectionId) -> Zeroizing<[u8; Self::LEN]> {
        let mut key = Zeroizing::new([0; Self::LEN]);
        blake3::Hasher::new_derive_key(context)
            .update(&*self.0)
            .update(&connection.0)
            .finalize_xof()
            .fill(&mut *key);
        key
    }
}

/// What a voucher says the ACL server authorized: the request of `method`
/// and `id` on `connection`, whose messages hash to `hash`, to run as
/// `identity` on `topic` until `expiry`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Authorized {
    pub connection: ConnectionId,
    pub identity: IdentityId,
    pub topic: TopicId,
    /// The front named `topic`; `false` for a search or a show naming no
    /// topic, which runs on the identity's only allowed topic, and for a
    /// head or an append.
    pub named: bool,
    pub method: Method,
    pub id: u64,
    pub hash: [u8; HASH_LEN],
    /// In nanoseconds of `CLOCK_MONOTONIC`.
    pub expiry: u64,
}

/// The ACL server's word to the worker that a request may run as
/// [`Authorized`] says, carried by the front, which cannot forge it. It
/// has no `PartialEq`: a tag is compared only as a [`blake3::Hash`], in
/// constant time.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Voucher {
    pub authorized: Authorized,
    pub tag: [u8; MAC_LEN],
}

/// The ACL server's word to the worker that it denies the request of
/// `method` and `id` on `connection`, whose messages hash to `hash`, on
/// `topic`, the topic its front named, if any, carried by the front, which
/// cannot forge it. It has no `PartialEq`, as [`Voucher`] has none.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DenialVoucher {
    pub connection: ConnectionId,
    pub topic: Option<TopicId>,
    pub method: Method,
    pub id: u64,
    pub hash: [u8; HASH_LEN],
    pub tag: [u8; MAC_LEN],
}

/// The ACL server's word to the worker that `page` answers the list request
/// of `id` on `connection`, whose messages hash to `hash`, until `expiry`,
/// carried by the front, which cannot forge it. It has no `PartialEq`, as
/// [`Voucher`] has none.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ListVoucher {
    pub connection: ConnectionId,
    pub id: u64,
    pub hash: [u8; HASH_LEN],
    /// In nanoseconds of `CLOCK_MONOTONIC`.
    pub expiry: u64,
    pub page: TopicPage,
    pub tag: [u8; MAC_LEN],
}

/// The ACL server's word to the worker that the connection `connection`
/// was fenced by a hello sent at `hello`, in nanoseconds since the Unix
/// epoch, carried by the front, which cannot forge it. It has no
/// `PartialEq`, as [`Voucher`] has none.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FenceVoucher {
    pub connection: ConnectionId,
    pub hello: u64,
    pub tag: [u8; MAC_LEN],
}

/// The key the ACL server tags vouchers, denial vouchers, list vouchers and
/// fence vouchers under and the worker checks them with.
pub struct VoucherKey(Zeroizing<[u8; Self::LEN]>);

impl VoucherKey {
    pub const LEN: usize = 32;
    const VOUCHER: &[u8] = b"taipe voucher v1";
    const DENIAL: &[u8] = b"taipe denial v1";
    const FENCE: &[u8] = b"taipe fence v1";
    const LIST: &[u8] = b"taipe list v1";

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    /// Returns the voucher for what the ACL server `authorized`.
    #[must_use]
    pub fn issue(&self, authorized: Authorized) -> Voucher {
        Voucher {
            authorized,
            tag: *self.tag(&authorized).as_bytes(),
        }
    }

    /// Returns the denial voucher for the request of `method` and `id` on
    /// `connection` whose messages hash to `hash`, on `topic`, the topic its
    /// front named, if any.
    #[must_use]
    pub fn deny(
        &self,
        connection: ConnectionId,
        topic: Option<TopicId>,
        method: Method,
        id: u64,
        hash: [u8; HASH_LEN],
    ) -> DenialVoucher {
        let mut voucher = DenialVoucher {
            connection,
            topic,
            method,
            id,
            hash,
            tag: [0; MAC_LEN],
        };
        voucher.tag = *self.denial_tag(&voucher).as_bytes();
        voucher
    }

    /// Returns the list voucher for `page`, the answer to the list request
    /// of `id` on `connection` whose messages hash to `hash`, holding until
    /// `expiry`.
    #[must_use]
    pub fn list(
        &self,
        connection: ConnectionId,
        id: u64,
        hash: [u8; HASH_LEN],
        expiry: u64,
        page: TopicPage,
    ) -> ListVoucher {
        let mut voucher = ListVoucher {
            connection,
            id,
            hash,
            expiry,
            page,
            tag: [0; MAC_LEN],
        };
        voucher.tag = *self.list_tag(&voucher).as_bytes();
        voucher
    }

    /// Returns the fence voucher for the connection `connection`, fenced by
    /// a hello sent at `hello`, in nanoseconds since the Unix epoch.
    #[must_use]
    pub fn fence(&self, connection: ConnectionId, hello: u64) -> FenceVoucher {
        FenceVoucher {
            connection,
            hello,
            tag: *self.fence_tag(connection, hello).as_bytes(),
        }
    }

    fn tag(&self, authorized: &Authorized) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::VOUCHER)
            .update(&authorized.connection.0)
            .update(&authorized.identity.0)
            .update(&authorized.topic.0)
            .update(&[u8::from(authorized.named)])
            .update(&[authorized.method as u8])
            .update(&authorized.id.to_le_bytes())
            .update(&authorized.hash)
            .update(&authorized.expiry.to_le_bytes())
            .finalize()
    }

    fn denial_tag(&self, voucher: &DenialVoucher) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.0);
        hasher.update(Self::DENIAL).update(&voucher.connection.0);
        match voucher.topic {
            Some(topic) => hasher.update(&[1]).update(&topic.0),
            None => hasher.update(&[0]),
        };
        hasher
            .update(&[voucher.method as u8])
            .update(&voucher.id.to_le_bytes())
            .update(&voucher.hash)
            .finalize()
    }

    fn list_tag(&self, voucher: &ListVoucher) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.0);
        hasher
            .update(Self::LIST)
            .update(&voucher.connection.0)
            .update(&[Method::List as u8])
            .update(&voucher.id.to_le_bytes())
            .update(&voucher.hash)
            .update(&voucher.expiry.to_le_bytes())
            .update(&Self::count(voucher.page.topics.len()).to_le_bytes());
        for topic in &voucher.page.topics {
            let Capabilities { read, search } = topic.capabilities;
            hasher
                .update(&topic.id.0)
                .update(&[u8::from(read) | (u8::from(search) << 1)])
                .update(&Self::count(topic.name.len()).to_le_bytes())
                .update(topic.name.as_bytes());
        }
        hasher.update(&[u8::from(voucher.page.more)]).finalize()
    }

    /// Returns `count`, a page's topics or a name's bytes, as its tag input
    /// holds it. A page and its names fit a channel frame, far below the
    /// largest `u32`.
    fn count(count: usize) -> u32 {
        u32::try_from(count).expect("a list voucher fits a channel frame")
    }

    fn fence_tag(&self, connection: ConnectionId, hello: u64) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::FENCE)
            .update(&connection.0)
            .update(&hello.to_le_bytes())
            .finalize()
    }

    /// Returns whether `voucher` is one this key issued, comparing in
    /// constant time.
    fn verifies(&self, voucher: &Voucher) -> bool {
        self.tag(&voucher.authorized) == blake3::Hash::from_bytes(voucher.tag)
    }

    /// Returns whether `voucher` is one this key issued, comparing in
    /// constant time.
    fn verifies_denial(&self, voucher: &DenialVoucher) -> bool {
        self.denial_tag(voucher) == blake3::Hash::from_bytes(voucher.tag)
    }

    /// Returns whether `voucher` is one this key issued, comparing in
    /// constant time.
    fn verifies_list(&self, voucher: &ListVoucher) -> bool {
        self.list_tag(voucher) == blake3::Hash::from_bytes(voucher.tag)
    }

    /// Returns whether `voucher` is one this key issued, comparing in
    /// constant time.
    fn verifies_fence(&self, voucher: &FenceVoucher) -> bool {
        self.fence_tag(voucher.connection, voucher.hello) == blake3::Hash::from_bytes(voucher.tag)
    }
}

/// A request as its client sent it: what its MAC covers, its messages'
/// bytes, prefixes included, and the MAC. It has no `PartialEq`, as
/// [`Voucher`] has none.
#[derive(Clone, Debug)]
pub struct Sent {
    pub method: Method,
    pub id: u64,
    /// BLAKE3 over `bytes`.
    pub hash: [u8; HASH_LEN],
    pub bytes: Bytes,
    pub mac: [u8; MAC_LEN],
}

/// A request as a front passes it to its worker: its client's bytes and
/// MAC, and what its ACL server gave for it, a [`Voucher`] or a
/// [`DenialVoucher`]. It has no `PartialEq`, as [`Voucher`] has none.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Forwarded<V = Voucher> {
    pub voucher: V,
    pub bytes: Bytes,
    pub mac: [u8; MAC_LEN],
}

impl<V> Forwarded<V> {
    /// Returns `sent` as its front passes it on under `voucher`.
    #[must_use]
    pub fn new(voucher: V, sent: Sent) -> Self {
        Self {
            voucher,
            bytes: sent.bytes,
            mac: sent.mac,
        }
    }
}

/// The keys a worker checks forwarded requests and answers them with: the
/// voucher key, and the root it derives each connection's request and
/// response keys from.
pub struct WorkerKeys {
    voucher: VoucherKey,
    root: ConnectionKeyRoot,
}

/// Why a worker does not run a forwarded request.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// The voucher is genuine but expired: the request may be sent again.
    #[error("the voucher has expired")]
    Expired,
    #[error(transparent)]
    Rejected(#[from] Rejection),
}

/// Which check a forwarded request, or a fence voucher, failed, other than
/// a voucher's expiry. An honest front forwards what its client sent with
/// what its ACL server gave, so only [`Rejection::Mac`] is its client's
/// doing.
#[derive(Debug, thiserror::Error)]
pub enum Rejection {
    #[error("the voucher's tag does not verify")]
    Voucher,
    #[error("the request's bytes are not messages: {0}")]
    Message(message::Error),
    #[error("the request's bytes hold an empty message, or more than its request")]
    Messages,
    #[error("the request's messages are not those the voucher names")]
    Hash,
    #[error("the client's MAC does not verify")]
    Mac,
    #[error("the request is not the one the voucher names")]
    Request,
    #[error("the request breaks the ingest protocol: {0}")]
    IngestViolation(#[from] ingest::Violation),
}

impl WorkerKeys {
    #[must_use]
    pub fn new(voucher: VoucherKey, root: ConnectionKeyRoot) -> Self {
        Self { voucher, root }
    }

    /// Checks that its ACL server vouched for `forwarded` and its client
    /// sent it, and returns its messages, decoded as `M`, for the caller to
    /// check that they are the request the voucher names. In order: the
    /// voucher's tag, its expiry against `now`, the hash of the messages,
    /// taken as each is decoded, and the client's MAC under its
    /// connection's request key. `most` says how many messages the request
    /// that opens with a message holds at most: decoding stops at an empty
    /// message, or at one past them.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Expired`] past the voucher's expiry, and
    /// [`CheckError::Rejected`] if any other check fails.
    pub fn open<M: Message + Default>(
        &self,
        forwarded: &Forwarded,
        now: u64,
        most: &dyn Fn(&M) -> usize,
    ) -> Result<Vec<M>, CheckError> {
        let voucher = &forwarded.voucher;
        if !self.voucher.verifies(voucher) {
            return Err(Rejection::Voucher.into());
        }
        let authorized = &voucher.authorized;
        if now >= authorized.expiry {
            return Err(CheckError::Expired);
        }
        let named = Named {
            connection: authorized.connection,
            method: authorized.method,
            id: authorized.id,
            hash: &authorized.hash,
        };
        Ok(self.read(named, &forwarded.bytes, &forwarded.mac, most)?)
    }

    /// Checks that its ACL server denied `denied` and its client sent it,
    /// and returns its messages, as [`Self::open`] does for a voucher: in
    /// order, the denial voucher's tag, the hash of the messages and the
    /// client's MAC.
    ///
    /// # Errors
    ///
    /// Returns the [`Rejection`] of the first check that fails.
    pub fn open_denied<M: Message + Default>(
        &self,
        denied: &Forwarded<DenialVoucher>,
        most: &dyn Fn(&M) -> usize,
    ) -> Result<Vec<M>, Rejection> {
        let voucher = &denied.voucher;
        if !self.voucher.verifies_denial(voucher) {
            return Err(Rejection::Voucher);
        }
        let named = Named {
            connection: voucher.connection,
            method: voucher.method,
            id: voucher.id,
            hash: &voucher.hash,
        };
        self.read(named, &denied.bytes, &denied.mac, most)
    }

    /// Checks that its ACL server answered `listed` with its list voucher and
    /// its client sent it, and returns its messages, as [`Self::open`] does
    /// for a voucher, with the list voucher's tag and expiry.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Expired`] past the list voucher's expiry, and
    /// [`CheckError::Rejected`] if any other check fails.
    pub fn open_list<M: Message + Default>(
        &self,
        listed: &Forwarded<ListVoucher>,
        now: u64,
        most: &dyn Fn(&M) -> usize,
    ) -> Result<Vec<M>, CheckError> {
        let voucher = &listed.voucher;
        if !self.voucher.verifies_list(voucher) {
            return Err(Rejection::Voucher.into());
        }
        if now >= voucher.expiry {
            return Err(CheckError::Expired);
        }
        let named = Named {
            connection: voucher.connection,
            method: Method::List,
            id: voucher.id,
            hash: &voucher.hash,
        };
        Ok(self.read(named, &listed.bytes, &listed.mac, most)?)
    }

    /// Returns the response key of the connection `voucher` names, once
    /// its tag verifies.
    ///
    /// # Errors
    ///
    /// Returns [`Rejection::Voucher`] if the tag does not verify.
    pub fn open_fence(&self, voucher: &FenceVoucher) -> Result<ResponseKey, Rejection> {
        if !self.voucher.verifies_fence(voucher) {
            return Err(Rejection::Voucher);
        }
        Ok(self.response_key(voucher.connection))
    }

    /// Returns the response key of the connection `connection`, which the
    /// worker MACs its answers to that connection's requests under.
    #[must_use]
    pub fn response_key(&self, connection: ConnectionId) -> ResponseKey {
        self.root.response_key(connection)
    }

    /// Decodes `bytes` as the messages of the request `named`, hashing each
    /// as it is decoded, and checks their hash and the client's `mac`.
    fn read<M: Message + Default>(
        &self,
        named: Named<'_>,
        bytes: &Bytes,
        mac: &[u8; MAC_LEN],
        most: &dyn Fn(&M) -> usize,
    ) -> Result<Vec<M>, Rejection> {
        let mut reader = MessageReader::new();
        reader.push(bytes);
        let mut hasher = blake3::Hasher::new();
        let mut messages = Vec::new();
        let mut limit = 1;
        while let Some(framed) = reader.next_framed::<M>().map_err(Rejection::Message)? {
            if messages.is_empty() {
                limit = most(&framed.message);
            }
            if messages.len() == limit || framed.message.encoded_len() == 0 {
                return Err(Rejection::Messages);
            }
            hasher.update(&framed.bytes);
            messages.push(framed.message);
        }
        reader.end().map_err(Rejection::Message)?;
        if hasher.finalize() != blake3::Hash::from_bytes(*named.hash) {
            return Err(Rejection::Hash);
        }
        let key = self.root.request_key(named.connection);
        if !key.verifies(named.method, named.id, named.hash, mac) {
            return Err(Rejection::Mac);
        }
        Ok(messages)
    }
}

/// The request a voucher or a denial voucher names.
#[derive(Clone, Copy)]
struct Named<'a> {
    connection: ConnectionId,
    method: Method,
    id: u64,
    hash: &'a [u8; HASH_LEN],
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_id_formats_as_lowercase_hex_and_compact_debug() {
        let id = ConnectionId([
            0x00, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76,
            0x54, 0xff,
        ]);
        let hex = "000123456789abcdeffedcba987654ff";
        assert_eq!(id.to_string(), hex);
        assert_eq!(format!("{id:?}"), format!("ConnectionId({hex})"));
    }
}
