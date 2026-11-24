//! Tickets: what the key holder seals for the ACL server about a
//! connection, carried by its front, which cannot open them.

use chacha20poly1305::aead::AeadInPlace;
use chacha20poly1305::{KeyInit, XChaCha20Poly1305};
use taipe_core::registry::PublicKey;
use zeroize::Zeroizing;

use crate::noise::{HASH_LEN, Hello, KEY_LEN};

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
