use std::marker::PhantomData;
use std::mem;
use std::ops::{Add, RangeInclusive};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use blake3::Hasher;
use snow::{Builder, HandshakeState};
use taipe_core::registry::PublicKey;
use zeroize::Zeroizing;

use super::resolver::{HiddenResolver, MlKem};
use super::transport::{Split, Transport};
use super::{HASH_LEN, KEY_LEN, Padding, TAG_LEN};
use crate::auth::{ConnectionKeys, Listener, RequestKey, ResponseKey};
use crate::{Random, RandomError};

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error(transparent)]
    Noise(#[from] snow::Error),
    #[error("cannot draw randomness: {0}")]
    Random(RandomError),
    #[error("the clock is outside what a handshake can carry")]
    Clock,
    #[error("the server's reply is malformed")]
    Malformed,
    #[error("the handshake finished already")]
    Finished,
    #[error("an ephemeral key has no Elligator2 representative")]
    Unrepresentable,
}

/// The limits a service's reply announces, which the client keeps to on the
/// connection.
pub trait Limits: Sized {
    /// The listener that announces them, as the prologue names it.
    const LISTENER: Listener;
    /// Bytes they take in the reply's payload.
    const LEN: usize;

    /// Writes them into `out`.
    ///
    /// # Panics
    ///
    /// Panics if `out` is not [`Self::LEN`] bytes.
    fn write(&self, out: &mut [u8]);

    /// Reads them from `bytes`; `None` if a limit is zero.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` is not [`Self::LEN`] bytes.
    fn read(bytes: &[u8]) -> Option<Self>;
}

/// How long a connection lasts from its reply, as the reply announces it,
/// to the millisecond.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Lifetime(Duration);

impl Lifetime {
    /// How long before the end of its connection's lifetime a client starts
    /// no more requests: the default search budget and time for its answer
    /// to arrive.
    pub const MARGIN: Duration = Duration::from_secs(10);
    /// Bytes it takes in the reply's payload: milliseconds, big-endian.
    const LEN: usize = size_of::<u64>();

    /// Returns the lifetime a reply announces for `nanoseconds`, as its
    /// client reads it.
    fn announced(nanoseconds: u64) -> u64 {
        nanoseconds / 1_000_000
    }

    /// Returns when the client of a connection whose reply arrived at
    /// `replied`, by its clock, starts no more requests on it.
    #[must_use]
    pub fn last_start<T: Add<Duration, Output = T>>(self, replied: T) -> T {
        replied + self.0.saturating_sub(Self::MARGIN)
    }
}

/// The value a key holder puts in every reply it writes, by which a
/// collector tells that the ingest key holder restarted since the last reply
/// it read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct StartNonce(pub [u8; Self::LEN]);

impl StartNonce {
    pub const LEN: usize = 8;

    /// Returns the start nonce a key holder of `listener` writes as it
    /// starts: drawn from `random` on the ingest listener, zero on the query
    /// listener, whose clients ignore it.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] if `random` fails.
    pub fn draw(listener: Listener, random: &dyn Random) -> Result<Self, RandomError> {
        let mut nonce = [0; Self::LEN];
        match listener {
            Listener::Ingest => random.fill(&mut nonce)?,
            Listener::Query => {}
        }
        Ok(Self(nonce))
    }
}

/// The Noise protocol the listener of `L`'s service speaks, its prologue
/// naming the service.
struct Protocol<L> {
    prologue: Vec<u8>,
    limits: PhantomData<L>,
}

impl<L: Limits> Protocol<L> {
    const PARAMS: &str = "Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s";
    const MAJOR: u32 = 1;
    /// The reply's payload without padding: the mask seed, the request key,
    /// the response key, the lifetime, the start nonce, then the limits.
    const REPLY_PAYLOAD: usize = Transport::MASK_SEED_LEN
        + RequestKey::LEN
        + ResponseKey::LEN
        + Lifetime::LEN
        + StartNonce::LEN
        + L::LEN;
    /// Message 2 after its representative, without padding: the KEM
    /// ciphertext and the payload, each encrypted.
    const REPLY_REST: usize = MlKem::CIPHERTEXT_LEN + TAG_LEN + Self::REPLY_PAYLOAD + TAG_LEN;

    fn new() -> Self {
        Self {
            prologue: format!("taipe/{}/{}", L::LISTENER.name(), Self::MAJOR).into_bytes(),
            limits: PhantomData,
        }
    }

    /// Returns the mask seed, the connection's keys, its lifetime, the start
    /// nonce and the limits at the front of a reply's `payload`.
    fn reply_fields(
        payload: &[u8],
    ) -> (
        &[u8; Transport::MASK_SEED_LEN],
        ConnectionKeys,
        Lifetime,
        StartNonce,
        &[u8],
    ) {
        const FIELDS: &str = "a reply of a length it can have holds the mask seed, the keys, the \
                              lifetime, the start nonce and the limits";
        let (seed, rest) = payload
            .get(..Self::REPLY_PAYLOAD)
            .and_then(<[u8]>::split_first_chunk)
            .expect(FIELDS);
        let (request, rest) = rest.split_first_chunk().expect(FIELDS);
        let (response, rest) = rest.split_first_chunk().expect(FIELDS);
        let (lifetime, rest) = rest.split_first_chunk().expect(FIELDS);
        let (start_nonce, limits) = rest.split_first_chunk().expect(FIELDS);
        let keys = ConnectionKeys {
            request: RequestKey::new(Zeroizing::new(*request)),
            response: ResponseKey::new(Zeroizing::new(*response)),
        };
        let lifetime = Lifetime(Duration::from_millis(u64::from_be_bytes(*lifetime)));
        (seed, keys, lifetime, StartNonce(*start_nonce), limits)
    }

    fn builder(&self, random: &Arc<dyn Random + Send + Sync>) -> Result<Builder<'_>, snow::Error> {
        let resolver = HiddenResolver {
            random: Arc::clone(random),
        };
        Builder::with_resolver(Self::PARAMS.parse()?, Box::new(resolver)).prologue(&self.prologue)
    }
}

/// How a handshake message travels: its representative, its remaining
/// length masked under a key from the server's static public key, then the
/// rest of snow's message.
#[derive(Clone, Copy)]
struct HelloFraming {
    server: [u8; KEY_LEN],
}

impl HelloFraming {
    const LEN_FIELD: usize = 2;
    /// The representative and the masked length that open a message.
    const HEADER: usize = KEY_LEN + Self::LEN_FIELD;
    const TIMESTAMP_LEN: usize = 8;
    const MAX_PADDING: usize = Padding::HELLO.max();
    /// Message 1 after its representative, without padding: the KEM public
    /// key, the static key and the timestamp, each encrypted.
    const HELLO_REST: usize =
        MlKem::PUBLIC_KEY_LEN + TAG_LEN + KEY_LEN + TAG_LEN + Self::TIMESTAMP_LEN + TAG_LEN;

    fn padding(random: &dyn Random) -> Result<usize, HandshakeError> {
        Padding::HELLO.draw(random).map_err(HandshakeError::Random)
    }

    fn mask(&self, representative: &[u8; KEY_LEN]) -> [u8; Self::LEN_FIELD] {
        let hash = Hasher::new_derive_key("taipe hello length v1")
            .update(&self.server)
            .update(representative)
            .finalize();
        [hash.as_bytes()[0], hash.as_bytes()[1]]
    }

    /// Writes the next handshake message of `noise` with `payload` as the
    /// wire carries it. snow writes after the length field, and the point it
    /// writes first is then overwritten by the representative and the masked
    /// length, so the message is built in place.
    ///
    /// The representative is drawn afresh from the point, as
    /// `elligator2::generate` draws it: a random tweak picks the map's branch
    /// and fills the high bits, and any tweak encodes the same point.
    fn write(
        &self,
        noise: &mut HandshakeState,
        payload: &[u8],
        longest_rest: usize,
        random: &dyn Random,
    ) -> Result<Vec<u8>, HandshakeError> {
        let mut wire = vec![0; Self::HEADER + longest_rest];
        let len = noise.write_message(payload, &mut wire[Self::LEN_FIELD..])?;
        wire.truncate(Self::LEN_FIELD + len);
        let point = wire[Self::LEN_FIELD..Self::HEADER]
            .try_into()
            .map_err(|_| HandshakeError::Malformed)?;
        let mut tweak = [0; 1];
        random.fill(&mut tweak).map_err(HandshakeError::Random)?;
        let representative = elligator2::to_representative(&point, tweak[0])
            .ok_or(HandshakeError::Unrepresentable)?;
        let rest = u16::try_from(len - KEY_LEN).map_err(|_| HandshakeError::Malformed)?;
        let mask = self.mask(&representative);
        wire[..KEY_LEN].copy_from_slice(&representative);
        for (byte, (len, mask)) in wire[KEY_LEN..Self::HEADER]
            .iter_mut()
            .zip(rest.to_be_bytes().into_iter().zip(mask))
        {
            *byte = len ^ mask;
        }
        Ok(wire)
    }

    /// Returns the wire length of the message at the front of `inbound`, once
    /// its header has arrived.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the rest of it would be outside `rest`.
    fn wire_len(&self, inbound: &[u8], rest: RangeInclusive<usize>) -> Result<Option<usize>, ()> {
        let Some((representative, after)) = inbound.split_first_chunk::<KEY_LEN>() else {
            return Ok(None);
        };
        let Some(masked) = after.first_chunk::<{ Self::LEN_FIELD }>() else {
            return Ok(None);
        };
        let mask = self.mask(representative);
        let len = usize::from(u16::from_be_bytes([
            masked[0] ^ mask[0],
            masked[1] ^ mask[1],
        ]));
        if rest.contains(&len) {
            Ok(Some(Self::HEADER + len))
        } else {
            Err(())
        }
    }

    /// Turns the header at the front of `wire` back into what snow wrote:
    /// the representative's point in place of its last 32 bytes, over the
    /// masked length. A message of `wire_len` bytes on the wire is then
    /// `wire[LEN_FIELD..wire_len]` to snow.
    fn restore(wire: &mut [u8]) {
        let representative: [u8; KEY_LEN] = wire[..KEY_LEN]
            .try_into()
            .expect("a header holds a representative");
        wire[Self::LEN_FIELD..Self::HEADER]
            .copy_from_slice(&elligator2::from_representative(&representative));
    }
}

/// The client's end of a handshake with the listener of `L`'s service.
pub struct ClientHandshake<L> {
    noise: Option<HandshakeState>,
    framing: HelloFraming,
    inbound: Vec<u8>,
    limits: PhantomData<L>,
    random: Arc<dyn Random + Send + Sync>,
}

impl<L: Limits> ClientHandshake<L> {
    /// Starts a handshake with the server whose static public key is
    /// `server`, as the client whose static private key is `private`, at
    /// `now` by the client's clock, drawing what it and its transport need
    /// from `random`. Returns it with message 1, to send.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if snow or randomness fails, or `now` is
    /// before the epoch.
    pub fn start(
        private: &[u8; KEY_LEN],
        server: &[u8; KEY_LEN],
        now: jiff::Timestamp,
        random: Arc<dyn Random + Send + Sync>,
    ) -> Result<(Self, Vec<u8>), HandshakeError> {
        let protocol = Protocol::<L>::new();
        let mut noise = protocol
            .builder(&random)?
            .local_private_key(private)?
            .remote_public_key(server)?
            .build_initiator()?;
        let timestamp = u64::try_from(now.as_nanosecond()).map_err(|_| HandshakeError::Clock)?;
        let mut payload = [0; HelloFraming::TIMESTAMP_LEN + HelloFraming::MAX_PADDING];
        payload[..HelloFraming::TIMESTAMP_LEN].copy_from_slice(&timestamp.to_be_bytes());
        let payload = &payload[..HelloFraming::TIMESTAMP_LEN + HelloFraming::padding(&*random)?];
        let framing = HelloFraming { server: *server };
        let hello = framing.write(
            &mut noise,
            payload,
            HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING,
            &*random,
        )?;
        Ok((
            Self {
                noise: Some(noise),
                framing,
                inbound: Vec::new(),
                limits: PhantomData,
                random,
            },
            hello,
        ))
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.inbound.extend_from_slice(bytes);
    }

    /// Returns the transport and what the reply announces, once the server's
    /// reply has arrived.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if the reply is malformed, fails to
    /// decrypt or announces a zero limit, or the transport was returned
    /// already; the connection is then of no further use.
    pub fn finish(&mut self) -> Result<Option<Established<L>>, HandshakeError> {
        if self.noise.is_none() {
            return Err(HandshakeError::Finished);
        }
        let rest = Protocol::<L>::REPLY_REST;
        let Some(wire_len) = self
            .framing
            .wire_len(&self.inbound, rest..=rest + HelloFraming::MAX_PADDING)
            .map_err(|()| HandshakeError::Malformed)?
        else {
            return Ok(None);
        };
        if self.inbound.len() < wire_len {
            return Ok(None);
        }
        let mut noise = self.noise.take().ok_or(HandshakeError::Finished)?;
        HelloFraming::restore(&mut self.inbound);
        let reply = &self.inbound[HelloFraming::LEN_FIELD..wire_len];
        let mut payload = Zeroizing::new(vec![
            0;
            Protocol::<L>::REPLY_PAYLOAD
                + HelloFraming::MAX_PADDING
        ]);
        let len = noise.read_message(reply, &mut payload)?;
        let (seed, keys, lifetime, start_nonce, limits) =
            Protocol::<L>::reply_fields(&payload[..len]);
        let limits = L::read(limits).ok_or(HandshakeError::Malformed)?;
        let (split, hash) = split(&mut noise);
        let random: Rc<dyn Random> = Rc::new(Arc::clone(&self.random));
        let mut transport = Transport::new(&split, &hash, seed, true, random);
        transport.push(&self.inbound[wire_len..]);
        self.inbound = Vec::new();
        Ok(Some(Established {
            transport,
            limits,
            keys,
            lifetime,
            start_nonce,
        }))
    }
}

/// What a client's finished handshake gives: the transport, holding the bytes
/// that followed the reply, and what the reply announces.
pub struct Established<L> {
    pub transport: Transport,
    pub limits: L,
    pub keys: ConnectionKeys,
    pub lifetime: Lifetime,
    pub start_nonce: StartNonce,
}

/// Returns the transport keys of `noise`'s end of its finished handshake,
/// with the handshake hash.
///
/// # Panics
///
/// Panics if the handshake of `noise` is not finished.
pub(super) fn split(noise: &mut HandshakeState) -> (Split, [u8; HASH_LEN]) {
    assert!(
        noise.is_handshake_finished(),
        "a handshake is split only once finished"
    );
    let keys = Zeroizing::new(noise.dangerously_get_raw_split());
    let (send, receive) = if noise.is_initiator() {
        (&keys.0, &keys.1)
    } else {
        (&keys.1, &keys.0)
    };
    let hash = noise
        .get_handshake_hash()
        .try_into()
        .expect("a BLAKE2s hash is 32 bytes");
    (
        Split {
            send: Zeroizing::new(*send),
            receive: Zeroizing::new(*receive),
        },
        hash,
    )
}

/// The server's static key pair. The public key is derived from the private
/// one, so that the two cannot disagree: a server holding a public key of
/// another pair would discard every hello, since each is masked and
/// encrypted to the key its clients pin.
#[derive(Clone)]
pub struct ServerKey {
    private: Zeroizing<[u8; KEY_LEN]>,
    public: [u8; KEY_LEN],
}

impl ServerKey {
    #[must_use]
    pub fn new(private: Zeroizing<[u8; KEY_LEN]>) -> Self {
        let public = PublicKey::of(&private).0;
        Self { private, public }
    }

    #[must_use]
    pub fn public(&self) -> &[u8; KEY_LEN] {
        &self.public
    }
}

/// The static keys a server answers hellos to: its primary key, which the
/// credentials it issues carry, then its previous keys, which clients still
/// pinning one of them reach until the server drops it.
pub struct ServerKeys(Vec<ServerKey>);

impl ServerKeys {
    /// Holds `keys`, the primary key first and then the previous ones.
    ///
    /// # Panics
    ///
    /// Panics if `keys` is empty.
    #[must_use]
    pub fn new(keys: Vec<ServerKey>) -> Self {
        assert!(!keys.is_empty(), "a server has a primary key");
        Self(keys)
    }
}

impl From<ServerKey> for ServerKeys {
    fn from(primary: ServerKey) -> Self {
        Self(vec![primary])
    }
}

/// What a hello says, as the key holder decrypted it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Hello {
    /// The client's static key.
    pub key: PublicKey,
    /// When the client sent it, by its clock.
    pub timestamp: jiff::Timestamp,
    /// The handshake hash after it, which a replay repeats and no other hello
    /// shares.
    pub hash: [u8; HASH_LEN],
    /// The public key of the server's key it decrypted under.
    pub server: [u8; KEY_LEN],
}

/// A hello the key holder answered.
pub struct Answered {
    pub hello: Hello,
    pub answer: Answer,
}

/// The server's answer to a hello: the reply, and what the server's end of
/// the connection runs its transport from.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Answer {
    /// Message 2, as the wire carries it.
    pub reply: Vec<u8>,
    secrets: Box<Secrets>,
}

/// What the server's end of a finished handshake starts its transport from.
/// Kept boxed, so that moving an [`Answer`] copies no secret.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct Secrets {
    keys: Split,
    /// The handshake hash once the reply is written.
    hash: [u8; HASH_LEN],
    seed: Zeroizing<[u8; Transport::MASK_SEED_LEN]>,
}

impl Answer {
    /// Starts the server's end of the connection's transport, drawing its
    /// padding from `random`, and returns it with the reply. Taking the
    /// answer whole means one answer starts one transport, as a key must not
    /// seal twice under one nonce.
    #[must_use]
    pub fn into_parts(self, random: Rc<dyn Random>) -> (Transport, Vec<u8>) {
        let secrets = &*self.secrets;
        let transport = Transport::new(&secrets.keys, &secrets.hash, &secrets.seed, false, random);
        (transport, self.reply)
    }
}

impl ServerKeys {
    /// Answers `hello`, a hello as [`HelloReader`] passes it on, with a reply
    /// announcing `limits`, the connection's `keys`, its `lifetime`, in
    /// nanoseconds, and `start_nonce`, if it decrypts under one of the keys
    /// whose indices are `candidates`, tried in turn. It draws what the
    /// reply needs from `random`.
    /// Returns `None` if it decrypts under none, if it is longer than any
    /// hello, or if a candidate names no key or the same key as another.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if snow or randomness fails writing the
    /// reply.
    #[allow(
        clippy::too_many_arguments,
        reason = "the hello, the keys to try, each field of the reply and its randomness"
    )]
    pub fn answer<L: Limits>(
        &self,
        hello: &[u8],
        candidates: &[u32],
        limits: &L,
        connection_keys: &ConnectionKeys,
        lifetime: u64,
        start_nonce: StartNonce,
        random: &Arc<dyn Random + Send + Sync>,
    ) -> Result<Option<Answered>, HandshakeError> {
        if hello.len() > KEY_LEN + HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING {
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(self.0.len());
        for &candidate in candidates {
            match usize::try_from(candidate)
                .ok()
                .filter(|&at| at < self.0.len())
            {
                Some(at) if !keys.contains(&at) => keys.push(at),
                _ => return Ok(None),
            }
        }
        let protocol = Protocol::<L>::new();
        for at in keys {
            if let Some((noise, hello)) = Self::decrypt(&protocol, &self.0[at], hello, random) {
                return Self::reply(
                    noise,
                    hello,
                    limits,
                    connection_keys,
                    lifetime,
                    start_nonce,
                    &**random,
                )
                .map(Some);
            }
        }
        Ok(None)
    }

    fn decrypt<L: Limits>(
        protocol: &Protocol<L>,
        key: &ServerKey,
        hello: &[u8],
        random: &Arc<dyn Random + Send + Sync>,
    ) -> Option<(HandshakeState, Hello)> {
        let mut noise = protocol
            .builder(random)
            .ok()?
            .local_private_key(&*key.private)
            .ok()?
            .build_responder()
            .ok()?;
        let mut payload =
            Zeroizing::new([0; HelloFraming::TIMESTAMP_LEN + HelloFraming::MAX_PADDING]);
        let len = noise.read_message(hello, &mut payload[..]).ok()?;
        let client = <[u8; KEY_LEN]>::try_from(noise.get_remote_static()?).ok()?;
        let timestamp = payload[..len].first_chunk::<{ HelloFraming::TIMESTAMP_LEN }>()?;
        let nanos = i128::from(u64::from_be_bytes(*timestamp));
        let timestamp = jiff::Timestamp::from_nanosecond(nanos).ok()?;
        let hash = <[u8; HASH_LEN]>::try_from(noise.get_handshake_hash()).ok()?;
        Some((
            noise,
            Hello {
                key: PublicKey(client),
                timestamp,
                hash,
                server: key.public,
            },
        ))
    }

    fn reply<L: Limits>(
        mut noise: HandshakeState,
        hello: Hello,
        limits: &L,
        connection_keys: &ConnectionKeys,
        lifetime: u64,
        start_nonce: StartNonce,
        random: &dyn Random,
    ) -> Result<Answered, HandshakeError> {
        let framing = HelloFraming {
            server: hello.server,
        };
        let mut seed = Zeroizing::new([0; Transport::MASK_SEED_LEN]);
        random.fill(&mut *seed).map_err(HandshakeError::Random)?;
        let mut payload = Zeroizing::new(vec![
            0;
            Protocol::<L>::REPLY_PAYLOAD
                + HelloFraming::MAX_PADDING
        ]);
        let (seed_field, rest) = payload.split_at_mut(Transport::MASK_SEED_LEN);
        seed_field.copy_from_slice(&*seed);
        let (request_field, rest) = rest.split_at_mut(RequestKey::LEN);
        request_field.copy_from_slice(connection_keys.request.as_bytes());
        let (response_field, rest) = rest.split_at_mut(ResponseKey::LEN);
        response_field.copy_from_slice(connection_keys.response.as_bytes());
        let (lifetime_field, rest) = rest.split_at_mut(Lifetime::LEN);
        lifetime_field.copy_from_slice(&Lifetime::announced(lifetime).to_be_bytes());
        let (start_nonce_field, rest) = rest.split_at_mut(StartNonce::LEN);
        start_nonce_field.copy_from_slice(&start_nonce.0);
        limits.write(&mut rest[..L::LEN]);
        let payload = &payload[..Protocol::<L>::REPLY_PAYLOAD + HelloFraming::padding(random)?];
        let reply = framing.write(
            &mut noise,
            payload,
            Protocol::<L>::REPLY_REST + HelloFraming::MAX_PADDING,
            random,
        )?;
        let (keys, hash) = split(&mut noise);
        Ok(Answered {
            hello,
            answer: Answer {
                reply,
                secrets: Box::new(Secrets { keys, hash, seed }),
            },
        })
    }
}

/// A hello whose bytes so far are as long as it is to some of the server's
/// keys: the message as snow reads it, its header restored, with the indices
/// of those keys.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Reached {
    pub hello: Vec<u8>,
    pub candidates: Vec<u32>,
}

enum Reading {
    /// The header has not all arrived.
    Header,
    /// The header has arrived and been restored. Each candidate is a key's
    /// index with the wire length the hello has if it is to that key, for
    /// each key under which that length is one a hello can have and the
    /// bytes so far have not reached.
    Candidates(Vec<Candidate>),
    Discarding,
}

#[derive(Clone, Copy)]
struct Candidate {
    server: u32,
    wire_len: usize,
}

/// The front's end of a hello: it finds where the hello ends, holding no
/// private key, for the key holder to decrypt it. It never reacts to a bad
/// hello: one that no key could take leaves it discarding everything the
/// client sends.
///
/// A hello's length is masked under the key its client pins, which only
/// decrypting the hello tells. So it unmasks the length under each of the
/// server's public keys, and passes the hello on each time the bytes so far
/// are as long as it would be under some of them. A key whose length the
/// bytes pass is ruled out, since a client sends nothing between its hello
/// and the reply.
///
/// Until a whole hello has arrived it holds only the bytes so far, at most
/// the longest hello, so a probe that never completes one costs no more.
pub struct HelloReader {
    keys: Vec<[u8; KEY_LEN]>,
    inbound: Vec<u8>,
    state: Reading,
}

impl HelloReader {
    /// Waits for a hello to one of `keys`, the public keys of the server's
    /// keys, in the order of their indices.
    #[must_use]
    pub fn new(keys: &[[u8; KEY_LEN]]) -> Self {
        Self {
            keys: keys.to_vec(),
            inbound: Vec::new(),
            state: Reading::Header,
        }
    }

    /// Takes `bytes` the client sent, and returns the hello if the bytes so
    /// far reach its length under some keys.
    pub fn push(&mut self, bytes: &[u8]) -> Option<Reached> {
        let candidates = match &mut self.state {
            Reading::Discarding => return None,
            Reading::Candidates(candidates) => {
                let candidates = mem::take(candidates);
                self.inbound.extend_from_slice(bytes);
                candidates
            }
            Reading::Header => {
                self.inbound.extend_from_slice(bytes);
                self.candidates()?
            }
        };
        let len = self.inbound.len();
        let reached: Vec<_> = candidates
            .iter()
            .filter(|candidate| candidate.wire_len == len)
            .map(|candidate| candidate.server)
            .collect();
        let hello = (!reached.is_empty()).then(|| Reached {
            hello: self.inbound[HelloFraming::LEN_FIELD..].to_vec(),
            candidates: reached,
        });
        let left: Vec<_> = candidates
            .into_iter()
            .filter(|candidate| candidate.wire_len > len)
            .collect();
        if let Some(longest) = left.iter().map(|candidate| candidate.wire_len).max() {
            self.inbound.reserve_exact(longest - len);
            self.state = Reading::Candidates(left);
        } else {
            self.state = Reading::Discarding;
            self.inbound = Vec::new();
        }
        hello
    }

    /// Returns whether every key is ruled out, so that everything the client
    /// sends is discarded.
    #[must_use]
    pub fn is_discarding(&self) -> bool {
        matches!(self.state, Reading::Discarding)
    }

    /// Returns a candidate for each key under which the header's length is
    /// one a hello can have, and restores the header; `None` while the
    /// header has not all arrived.
    fn candidates(&mut self) -> Option<Vec<Candidate>> {
        let rest = HelloFraming::HELLO_REST..=HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING;
        let mut candidates = Vec::with_capacity(self.keys.len());
        for (server, key) in (0..).zip(&self.keys) {
            let framing = HelloFraming { server: *key };
            match framing.wire_len(&self.inbound, rest.clone()) {
                Ok(Some(wire_len)) => candidates.push(Candidate { server, wire_len }),
                Ok(None) => return None,
                Err(()) => {}
            }
        }
        HelloFraming::restore(&mut self.inbound);
        Some(candidates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OsRandom, ingest, query};

    fn random() -> Arc<dyn Random + Send + Sync> {
        Arc::new(OsRandom)
    }

    fn connection_keys() -> ConnectionKeys {
        ConnectionKeys {
            request: RequestKey::new(Zeroizing::new([3; RequestKey::LEN])),
            response: ResponseKey::new(Zeroizing::new([4; ResponseKey::LEN])),
        }
    }

    /// Runs a handshake of `L`'s service whose reply announces `limits`, and
    /// returns the reply's payload as the client's snow state reads it.
    fn payload_of<L: Limits>(limits: &L) -> Vec<u8> {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (mut client, hello) =
            ClientHandshake::<L>::start(&[7; KEY_LEN], server.public(), SENT, Counted::from(0))
                .unwrap();
        let reached = HelloReader::new(&[*server.public()]).push(&hello).unwrap();
        let mut reply = ServerKeys::from(server)
            .answer(
                &reached.hello,
                &reached.candidates,
                limits,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &Counted::from(1 << 40),
            )
            .unwrap()
            .unwrap()
            .answer
            .reply;
        HelloFraming::restore(&mut reply);
        let mut noise = client.noise.take().unwrap();
        let mut payload = vec![0; reply.len()];
        let len = noise
            .read_message(&reply[HelloFraming::LEN_FIELD..], &mut payload)
            .unwrap();
        payload.truncate(len);
        payload
    }

    const LIFETIME_MS: u64 = 0x0102_0304_0506;
    /// A lifetime of [`LIFETIME_MS`] and a fraction of a millisecond.
    const LIFETIME: u64 = LIFETIME_MS * 1_000_000 + 999_999;

    /// When the hellos of the deterministic handshakes are sent.
    const SENT: jiff::Timestamp = jiff::Timestamp::constant(1_800_000_000, 0);

    /// Draws the same bytes in every run: BLAKE3's output over the number of
    /// draws so far, counted from its start.
    struct Counted(std::sync::atomic::AtomicU64);

    impl Counted {
        fn from(start: u64) -> Arc<dyn Random + Send + Sync> {
            Arc::new(Self(std::sync::atomic::AtomicU64::new(start)))
        }
    }

    impl Random for Counted {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            let draw = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Hasher::new()
                .update(&draw.to_le_bytes())
                .finalize_xof()
                .fill(bytes);
            Ok(())
        }
    }

    const START_NONCE: StartNonce = StartNonce([0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28]);

    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1,
        max_in_flight: 1,
    };

    /// Returns a genuine hello with `payload` to the server whose public key
    /// is `server`, as a front passes it on to the key holder.
    fn hello_with(server: &[u8; KEY_LEN], payload: &[u8]) -> Vec<u8> {
        let mut noise = Protocol::<ingest::Limits>::new()
            .builder(&random())
            .unwrap()
            .local_private_key(&[7; KEY_LEN])
            .unwrap()
            .remote_public_key(server)
            .unwrap()
            .build_initiator()
            .unwrap();
        let longest = HelloFraming::HELLO_REST + payload.len();
        let mut hello = HelloFraming { server: *server }
            .write(&mut noise, payload, longest, &OsRandom)
            .unwrap();
        HelloFraming::restore(&mut hello);
        hello.split_off(HelloFraming::LEN_FIELD)
    }

    #[test]
    fn a_hello_whose_payload_is_too_short_for_a_timestamp_gets_no_answer() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let public = *server.public();
        let keys = ServerKeys::from(server);
        for payload in [7, 8] {
            let hello = hello_with(&public, &vec![0; payload]);
            let answered = keys
                .answer(
                    &hello,
                    &[0],
                    &LIMITS,
                    &connection_keys(),
                    LIFETIME,
                    START_NONCE,
                    &random(),
                )
                .unwrap();
            assert_eq!(answered.is_some(), payload == 8, "{payload}");
        }
    }

    #[test]
    fn a_hello_as_long_as_a_hello_can_be_is_answered_and_one_a_byte_longer_is_not() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let public = *server.public();
        let keys = ServerKeys::from(server);
        let longest = KEY_LEN + HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING;
        for (len, answered) in [(longest, true), (longest + 1, false)] {
            let padding = len - (KEY_LEN + HelloFraming::HELLO_REST);
            let hello = hello_with(&public, &vec![0; HelloFraming::TIMESTAMP_LEN + padding]);
            assert_eq!(hello.len(), len);
            let answer = keys
                .answer(
                    &hello,
                    &[0],
                    &LIMITS,
                    &connection_keys(),
                    LIFETIME,
                    START_NONCE,
                    &random(),
                )
                .unwrap();
            assert_eq!(answer.is_some(), answered, "{len}");
        }
    }

    #[test]
    fn an_answer_holds_its_secrets_boxed_in_memory_it_wipes() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (_, hello) = ClientHandshake::<ingest::Limits>::start(
            &[7; KEY_LEN],
            server.public(),
            jiff::Timestamp::now(),
            Arc::new(OsRandom),
        )
        .unwrap();
        let reached = HelloReader::new(&[*server.public()]).push(&hello).unwrap();
        let answer = ServerKeys::from(server)
            .answer(
                &reached.hello,
                &reached.candidates,
                &LIMITS,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &random(),
            )
            .unwrap()
            .unwrap()
            .answer;
        let secrets: Box<Secrets> = answer.secrets;
        let wiped: [&Zeroizing<[u8; 32]>; 3] =
            [&secrets.keys.send, &secrets.keys.receive, &secrets.seed];
        assert!(
            wiped
                .iter()
                .all(|secret| secret.iter().any(|&byte| byte != 0))
        );
    }

    #[test]
    fn an_ingest_reply_carries_the_seed_the_keys_the_lifetime_the_nonce_and_the_limits() {
        let payload = payload_of(&ingest::Limits {
            line_ceiling: 0x1112_1314_1516_1718,
            max_in_flight: 0x090a_0b0c,
        });
        assert!(
            (124..=124 + 1023).contains(&payload.len()),
            "{}",
            payload.len()
        );
        assert_eq!(payload[32..64], [3; 32]);
        assert_eq!(payload[64..96], [4; 32]);
        assert_eq!(payload[96..104], [0, 0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(payload[104..112], START_NONCE.0);
        assert_eq!(
            payload[112..124],
            [
                0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 9, 10, 11, 12
            ]
        );
    }

    #[test]
    fn a_query_reply_carries_the_mask_seed_both_keys_the_lifetime_the_nonce_and_the_cap() {
        let payload = payload_of(&query::Limits {
            max_in_flight: 0x090a_0b0c,
        });
        assert!(
            (116..=116 + 1023).contains(&payload.len()),
            "{}",
            payload.len()
        );
        assert_eq!(payload[32..64], [3; 32]);
        assert_eq!(payload[64..96], [4; 32]);
        assert_eq!(payload[96..104], [0, 0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(payload[104..112], START_NONCE.0);
        assert_eq!(payload[112..116], [9, 10, 11, 12]);
    }

    #[test]
    fn a_client_reads_the_lifetime_to_the_millisecond_and_the_start_nonce_of_its_reply() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (mut client, hello) = ClientHandshake::<ingest::Limits>::start(
            &[7; KEY_LEN],
            server.public(),
            SENT,
            Counted::from(0),
        )
        .unwrap();
        let reached = HelloReader::new(&[*server.public()]).push(&hello).unwrap();
        let limits = ingest::Limits {
            line_ceiling: 1 << 20,
            max_in_flight: 1,
        };
        let answer = ServerKeys::from(server)
            .answer(
                &reached.hello,
                &reached.candidates,
                &limits,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &Counted::from(1 << 40),
            )
            .unwrap()
            .unwrap()
            .answer;
        client.push(&answer.reply);
        let Established {
            lifetime,
            start_nonce,
            ..
        } = client.finish().unwrap().unwrap();
        assert_eq!(lifetime, Lifetime(Duration::from_millis(LIFETIME_MS)));
        assert_eq!(start_nonce, START_NONCE);
    }

    struct Repeating(u8);

    impl Random for Repeating {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            bytes.fill(self.0);
            Ok(())
        }
    }

    #[test]
    fn an_ingest_start_nonce_is_drawn_and_a_query_one_is_zero() {
        assert_eq!(
            StartNonce::draw(Listener::Ingest, &Repeating(9)).unwrap(),
            StartNonce([9; StartNonce::LEN])
        );
        assert_eq!(
            StartNonce::draw(Listener::Query, &Repeating(9)).unwrap(),
            StartNonce([0; StartNonce::LEN])
        );
    }

    struct Failing;

    impl Random for Failing {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
            Err(RandomError("no randomness".into()))
        }
    }

    #[test]
    fn an_ingest_start_nonce_fails_with_its_source_and_a_query_one_needs_none() {
        assert!(StartNonce::draw(Listener::Ingest, &Failing).is_err());
        assert_eq!(
            StartNonce::draw(Listener::Query, &Failing).unwrap(),
            StartNonce([0; StartNonce::LEN])
        );
    }

    #[test]
    fn the_last_start_is_the_margin_before_the_end_of_the_lifetime_or_the_reply() {
        let replied = Duration::from_secs(1000);
        for (lifetime, last_start) in [
            (Duration::from_secs(60), Duration::from_secs(50)),
            (Lifetime::MARGIN, Duration::ZERO),
            (Duration::from_secs(3), Duration::ZERO),
        ] {
            assert_eq!(
                Lifetime(lifetime).last_start(replied),
                replied + last_start,
                "{lifetime:?}"
            );
        }
    }
}
