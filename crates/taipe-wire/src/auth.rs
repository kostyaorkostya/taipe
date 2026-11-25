//! What a front carries between its clients, its key holder, its ACL
//! server and its worker, and can neither read nor forge: tickets, which
//! the key holder seals for the ACL server about a connection; the MAC a
//! client sends after each request under its connection's request key;
//! and vouchers, the ACL server's word to the worker that a request may
//! run.

use bytes::Bytes;
use chacha20poly1305::aead::AeadInPlace;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use prost::Message;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, PublicKey};
use zeroize::Zeroizing;

use crate::message::{self, MessageReader};
use crate::noise::{HASH_LEN, Hello, KEY_LEN};
use crate::{ingest, query};

/// Names one connection, drawn at random by the key holder when it answers
/// the connection's hello.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ConnectionId(pub [u8; ConnectionId::LEN]);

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
/// it names, its listener and its mint time in the clear, bound to the
/// sealed part as associated data.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Ticket {
    pub connection: ConnectionId,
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
    const MINTED_LEN: usize = size_of::<u64>();
    const AD_LEN: usize = Self::LABEL.len() + ConnectionId::LEN + 1 + Self::MINTED_LEN;
    const TIMESTAMP_LEN: usize = 8;
    const PLAINTEXT_LEN: usize = KEY_LEN + Self::TIMESTAMP_LEN + HASH_LEN + KEY_LEN;
    const TAG_LEN: usize = 16;

    /// Seals `hello` under `key` with `nonce`, which must never seal another
    /// ticket under the same key, for the connection `connection` of
    /// `listener` at `minted`.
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
            listener,
            minted,
            nonce,
            sealed: Vec::new(),
        };
        let tag = key
            .cipher()
            .encrypt_in_place_detached(&nonce.into(), &ticket.associated_data(), &mut sealed)
            .expect("a ticket is far below XChaCha20-Poly1305's message limit");
        sealed.extend_from_slice(&tag);
        ticket.sealed = sealed;
        ticket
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
            .decrypt_in_place_detached(
                &self.nonce.into(),
                &self.associated_data(),
                &mut plaintext,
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
}

impl Method {
    /// Returns the listener whose clients ask it.
    #[must_use]
    pub fn listener(self) -> Listener {
        match self {
            Self::Head | Self::Append => Listener::Ingest,
            Self::Search | Self::Show => Listener::Query,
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
        }
    }

    /// Returns the access whose capability it needs.
    #[must_use]
    pub fn access(self) -> Access {
        match self {
            Self::Head | Self::Append => Access::Write,
            Self::Search => Access::Search,
            Self::Show => Access::Read,
        }
    }
}

/// Length of a request's MAC and of a voucher's tag.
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

/// The root every request key of a group's start derives from, with the
/// connection's id.
pub struct ConnectionKeyRoot(Zeroizing<[u8; Self::LEN]>);

impl ConnectionKeyRoot {
    pub const LEN: usize = 32;
    const CONTEXT: &str = "taipe request key v1";

    #[must_use]
    pub fn new(key: Zeroizing<[u8; Self::LEN]>) -> Self {
        Self(key)
    }

    /// Returns the request key of the connection `connection`.
    #[must_use]
    pub fn request_key(&self, connection: ConnectionId) -> RequestKey {
        let mut key = Zeroizing::new([0; RequestKey::LEN]);
        blake3::Hasher::new_derive_key(Self::CONTEXT)
            .update(&*self.0)
            .update(&connection.0)
            .finalize_xof()
            .fill(&mut *key);
        RequestKey(key)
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
    pub method: Method,
    pub id: u64,
    pub hash: [u8; HASH_LEN],
    /// In nanoseconds of `CLOCK_MONOTONIC`; `u64::MAX` for never.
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

/// The key the ACL server tags vouchers under and the worker checks them
/// with.
pub struct VoucherKey(Zeroizing<[u8; Self::LEN]>);

impl VoucherKey {
    pub const LEN: usize = 32;
    const LABEL: &[u8] = b"taipe voucher v1";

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

    fn tag(&self, authorized: &Authorized) -> blake3::Hash {
        blake3::Hasher::new_keyed(&self.0)
            .update(Self::LABEL)
            .update(&authorized.connection.0)
            .update(&authorized.identity.0)
            .update(&authorized.topic.0)
            .update(&[authorized.method as u8])
            .update(&authorized.id.to_le_bytes())
            .update(&authorized.hash)
            .update(&authorized.expiry.to_le_bytes())
            .finalize()
    }

    /// Returns whether `voucher` is one this key issued, comparing in
    /// constant time.
    fn verifies(&self, voucher: &Voucher) -> bool {
        self.tag(&voucher.authorized) == blake3::Hash::from_bytes(voucher.tag)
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
/// MAC, and the voucher its ACL server gave for it. It has no `PartialEq`,
/// as [`Voucher`] has none.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Forwarded {
    pub voucher: Voucher,
    pub bytes: Bytes,
    pub mac: [u8; MAC_LEN],
}

impl Forwarded {
    /// Returns `sent` as its front passes it on under `voucher`.
    #[must_use]
    pub fn new(voucher: Voucher, sent: Sent) -> Self {
        Self {
            voucher,
            bytes: sent.bytes,
            mac: sent.mac,
        }
    }
}

/// The keys a worker checks forwarded requests with: the voucher key, and
/// the root it derives each connection's request key from.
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

/// Which check a forwarded request failed, other than its voucher's
/// expiry. An honest front forwards what its client sent with what its
/// ACL server gave, so only [`Rejection::Mac`] is always its client's
/// doing; a violation is its client's when its front does not check the
/// rule, as a query front checks none of those of [`QueryViolation`].
///
/// [`QueryViolation`]: Rejection::QueryViolation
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
    #[error("the request breaks the query protocol: {0}")]
    QueryViolation(#[from] query::Violation),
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
        let mut reader = MessageReader::new();
        reader.push(&forwarded.bytes);
        let mut hasher = blake3::Hasher::new();
        let mut messages = Vec::new();
        let mut limit = 1;
        while let Some(framed) = reader.next_framed::<M>().map_err(Rejection::Message)? {
            if messages.is_empty() {
                limit = most(&framed.message);
            }
            if messages.len() == limit || framed.message.encoded_len() == 0 {
                return Err(Rejection::Messages.into());
            }
            hasher.update(&framed.bytes);
            messages.push(framed.message);
        }
        reader.end().map_err(Rejection::Message)?;
        if hasher.finalize() != blake3::Hash::from_bytes(authorized.hash) {
            return Err(Rejection::Hash.into());
        }
        let key = self.root.request_key(authorized.connection);
        if !key.verifies(
            authorized.method,
            authorized.id,
            &authorized.hash,
            &forwarded.mac,
        ) {
            return Err(Rejection::Mac.into());
        }
        Ok(messages)
    }
}
