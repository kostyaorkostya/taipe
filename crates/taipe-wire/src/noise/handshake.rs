use std::marker::PhantomData;
use std::mem;
use std::ops::Add;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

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
    /// The reply's payload without the padding's length: the mask seed, the
    /// request key, the response key, the lifetime, the start nonce, then
    /// the limits.
    const REPLY_PAYLOAD: usize = Transport::MASK_SEED_LEN
        + RequestKey::LEN
        + ResponseKey::LEN
        + Lifetime::LEN
        + StartNonce::LEN
        + L::LEN;
    /// Message 2 as Noise writes it: the ephemeral key, then the KEM
    /// ciphertext and the payload, each encrypted.
    const REPLY: usize = KEY_LEN
        + MlKem::CIPHERTEXT_LEN
        + TAG_LEN
        + Self::REPLY_PAYLOAD
        + HelloFraming::PADDING_LEN
        + TAG_LEN;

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
        const FIELDS: &str = "a reply's payload holds the mask seed, the keys, the lifetime, the \
                              start nonce and the limits";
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

/// How a handshake message travels: the message Noise writes, its point
/// replaced by a representative, then padding outside Noise, whose length
/// ends the message's payload.
struct HelloFraming;

impl HelloFraming {
    /// The padding's length at the end of a payload, big-endian.
    const PADDING_LEN: usize = 2;
    const TIMESTAMP_LEN: usize = 8;
    const MAX_PADDING: usize = Padding::HELLO.max();
    /// Message 1 as Noise writes it: the ephemeral key, then the KEM public
    /// key, the static key and the payload, each encrypted.
    const HELLO: usize = KEY_LEN
        + MlKem::PUBLIC_KEY_LEN
        + TAG_LEN
        + KEY_LEN
        + TAG_LEN
        + Self::TIMESTAMP_LEN
        + Self::PADDING_LEN
        + TAG_LEN;
    const LONGEST_HELLO: usize = Self::HELLO + Self::MAX_PADDING;

    /// Writes the next handshake message of `noise`, `len` bytes as Noise
    /// writes it, whose payload is `fields` then the length of the padding,
    /// drawing the padding and the representative from `random`, and
    /// returns it as the wire carries it.
    ///
    /// The representative is drawn afresh from the point, as
    /// `elligator2::generate` draws it: a random tweak picks the map's branch
    /// and fills the high bits, and any tweak encodes the same point.
    fn write(
        noise: &mut HandshakeState,
        fields: &[u8],
        len: usize,
        random: &dyn Random,
    ) -> Result<Vec<u8>, HandshakeError> {
        let padding = Padding::HELLO
            .draw(random)
            .map_err(HandshakeError::Random)?;
        let mut payload = Zeroizing::new(Vec::with_capacity(fields.len() + Self::PADDING_LEN));
        payload.extend_from_slice(fields);
        payload.extend_from_slice(
            &u16::try_from(padding)
                .expect("padding fits its length field")
                .to_be_bytes(),
        );
        let mut wire = vec![0; len + padding];
        noise.write_message(&payload, &mut wire[..len])?;
        let point = wire[..KEY_LEN]
            .try_into()
            .expect("a handshake message starts with its ephemeral key");
        let mut tweak = [0; 1];
        random.fill(&mut tweak).map_err(HandshakeError::Random)?;
        let representative = elligator2::to_representative(&point, tweak[0])
            .ok_or(HandshakeError::Unrepresentable)?;
        wire[..KEY_LEN].copy_from_slice(&representative);
        random
            .fill(&mut wire[len..])
            .map_err(HandshakeError::Random)?;
        Ok(wire)
    }

    /// Returns the padding that `field`, a payload's last bytes, names;
    /// `None` if more than a message carries.
    fn padding(field: [u8; Self::PADDING_LEN]) -> Option<usize> {
        let padding = usize::from(u16::from_be_bytes(field));
        (padding <= Self::MAX_PADDING).then_some(padding)
    }

    /// Turns the representative at the front of `wire` back into the point
    /// Noise wrote.
    fn restore(wire: &mut [u8]) {
        let representative: [u8; KEY_LEN] = wire[..KEY_LEN]
            .try_into()
            .expect("a message holds a representative");
        wire[..KEY_LEN].copy_from_slice(&elligator2::from_representative(&representative));
    }
}

/// The client's end of a handshake with the listener of `L`'s service.
pub struct ClientHandshake<L> {
    replying: Replying<L>,
    inbound: Vec<u8>,
    random: Arc<dyn Random + Send + Sync>,
}

/// How far the server's reply has arrived.
enum Replying<L> {
    /// Its Noise message has not all arrived.
    Waiting(Box<HandshakeState>),
    /// Its Noise message has arrived and been read; the reply ends after
    /// `len` bytes.
    Opened {
        established: Box<Established<L>>,
        len: usize,
    },
    Finished,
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
        let hello = HelloFraming::write(
            &mut noise,
            &timestamp.to_be_bytes(),
            HelloFraming::HELLO,
            &*random,
        )?;
        Ok((
            Self {
                replying: Replying::Waiting(Box::new(noise)),
                inbound: Vec::new(),
                random,
            },
            hello,
        ))
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.inbound.extend_from_slice(bytes);
    }

    /// Returns the transport and what the reply announces, once the server's
    /// reply has arrived with its padding.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if the reply fails to decrypt, names more
    /// padding than a message carries or announces a zero limit, or the
    /// transport was returned already; the connection is then of no further
    /// use.
    pub fn finish(&mut self) -> Result<Option<Established<L>>, HandshakeError> {
        let (established, len) = match mem::replace(&mut self.replying, Replying::Finished) {
            Replying::Finished => return Err(HandshakeError::Finished),
            Replying::Waiting(noise) if self.inbound.len() < Protocol::<L>::REPLY => {
                self.replying = Replying::Waiting(noise);
                return Ok(None);
            }
            Replying::Waiting(noise) => self.open(*noise)?,
            Replying::Opened { established, len } => (established, len),
        };
        if self.inbound.len() < len {
            self.replying = Replying::Opened { established, len };
            return Ok(None);
        }
        let mut established = *established;
        established.transport.push(&self.inbound[len..]);
        self.inbound = Vec::new();
        Ok(Some(established))
    }

    /// Reads the reply's Noise message, which has arrived, and returns what
    /// it announces with the length of the whole reply.
    fn open(
        &mut self,
        mut noise: HandshakeState,
    ) -> Result<(Box<Established<L>>, usize), HandshakeError> {
        HelloFraming::restore(&mut self.inbound);
        let mut payload = Zeroizing::new(vec![
            0;
            Protocol::<L>::REPLY_PAYLOAD
                + HelloFraming::PADDING_LEN
        ]);
        noise.read_message(&self.inbound[..Protocol::<L>::REPLY], &mut payload)?;
        let padding = payload
            .last_chunk()
            .and_then(|field| HelloFraming::padding(*field))
            .ok_or(HandshakeError::Malformed)?;
        let (seed, keys, lifetime, start_nonce, limits) = Protocol::<L>::reply_fields(&payload);
        let limits = L::read(limits).ok_or(HandshakeError::Malformed)?;
        let (split, hash) = split(&mut noise);
        let random: Rc<dyn Random> = Rc::new(Arc::clone(&self.random));
        let transport = Transport::new(&split, &hash, seed, true, random);
        Ok((
            Box::new(Established {
                transport,
                limits,
                keys,
                lifetime,
                start_nonce,
            }),
            Protocol::<L>::REPLY + padding,
        ))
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
/// another pair would discard every hello, since each is encrypted to the
/// key its clients pin.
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
    /// Reads the Noise message at the front of `hello`, a hello as
    /// [`HelloReader::held`] returns it, under the keys whose indices are
    /// `candidates`, tried in turn. It draws nothing itself: `random` is the
    /// source the reply's ephemeral key and KEM encapsulation are drawn
    /// from once [`Opened::reply`] writes it. Returns `None` if it
    /// decrypts under none, names more padding than a hello carries, is
    /// shorter than its Noise message or longer than any hello, or if a
    /// candidate names no key or the same key as another.
    #[must_use]
    pub fn open<L: Limits>(
        &self,
        hello: &[u8],
        candidates: &[u32],
        random: &Arc<dyn Random + Send + Sync>,
    ) -> Option<Opened<L>> {
        if !(HelloFraming::HELLO..=HelloFraming::LONGEST_HELLO).contains(&hello.len()) {
            return None;
        }
        let mut keys = Vec::with_capacity(self.0.len());
        for &candidate in candidates {
            match usize::try_from(candidate)
                .ok()
                .filter(|&at| at < self.0.len())
            {
                Some(at) if !keys.iter().any(|&(_, kept)| kept == at) => keys.push((candidate, at)),
                _ => return None,
            }
        }
        let protocol = Protocol::<L>::new();
        keys.into_iter().find_map(|(key, at)| {
            Self::decrypt(
                &protocol,
                &self.0[at],
                &hello[..HelloFraming::HELLO],
                random,
            )
            .map(|(noise, hello, padding)| Opened {
                noise: Box::new(noise),
                hello,
                key,
                len: HelloFraming::HELLO + padding,
                limits: PhantomData,
            })
        })
    }

    fn decrypt<L: Limits>(
        protocol: &Protocol<L>,
        key: &ServerKey,
        hello: &[u8],
        random: &Arc<dyn Random + Send + Sync>,
    ) -> Option<(HandshakeState, Hello, usize)> {
        let mut noise = protocol
            .builder(random)
            .ok()?
            .local_private_key(&*key.private)
            .ok()?
            .build_responder()
            .ok()?;
        let mut payload =
            Zeroizing::new([0; HelloFraming::TIMESTAMP_LEN + HelloFraming::PADDING_LEN]);
        noise.read_message(hello, &mut payload[..]).ok()?;
        let client = <[u8; KEY_LEN]>::try_from(noise.get_remote_static()?).ok()?;
        let (timestamp, padding) = payload.split_at(HelloFraming::TIMESTAMP_LEN);
        let padding = HelloFraming::padding(padding.try_into().expect("a padding length field"))?;
        let nanos = i128::from(u64::from_be_bytes(
            timestamp.try_into().expect("a timestamp field"),
        ));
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
            padding,
        ))
    }
}

/// A hello whose Noise message the key holder read, which it has not yet
/// replied to.
pub struct Opened<L> {
    noise: Box<HandshakeState>,
    pub hello: Hello,
    /// The index of the server's key it decrypted under.
    pub key: u32,
    /// Its length on the wire, its padding included.
    pub len: usize,
    limits: PhantomData<L>,
}

impl<L: Limits> Opened<L> {
    /// Replies to the hello announcing `limits`, the connection's `keys`,
    /// its `lifetime`, in nanoseconds, and `start_nonce`, drawing the mask
    /// seed, the padding and the representative's tweak from `random`, and
    /// the ephemeral key and KEM encapsulation from the source the hello
    /// was opened with.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if snow or randomness fails.
    pub fn reply(
        self,
        limits: &L,
        connection_keys: &ConnectionKeys,
        lifetime: u64,
        start_nonce: StartNonce,
        random: &dyn Random,
    ) -> Result<Answered, HandshakeError> {
        let Self {
            mut noise, hello, ..
        } = self;
        let mut seed = Zeroizing::new([0; Transport::MASK_SEED_LEN]);
        random.fill(&mut *seed).map_err(HandshakeError::Random)?;
        let mut fields = Zeroizing::new(vec![0; Protocol::<L>::REPLY_PAYLOAD]);
        let (seed_field, rest) = fields.split_at_mut(Transport::MASK_SEED_LEN);
        seed_field.copy_from_slice(&*seed);
        let (request_field, rest) = rest.split_at_mut(RequestKey::LEN);
        request_field.copy_from_slice(connection_keys.request.as_bytes());
        let (response_field, rest) = rest.split_at_mut(ResponseKey::LEN);
        response_field.copy_from_slice(connection_keys.response.as_bytes());
        let (lifetime_field, rest) = rest.split_at_mut(Lifetime::LEN);
        lifetime_field.copy_from_slice(&Lifetime::announced(lifetime).to_be_bytes());
        let (start_nonce_field, rest) = rest.split_at_mut(StartNonce::LEN);
        start_nonce_field.copy_from_slice(&start_nonce.0);
        limits.write(rest);
        let reply = HelloFraming::write(&mut noise, &fields, Protocol::<L>::REPLY, random)?;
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

/// The front's end of a hello: it holds what the client sends, at most the
/// longest hello and holding no private key, for the key holder to decrypt.
/// It never reacts to a bad hello: one longer than a hello can be, or than
/// the key holder found it to be, leaves it discarding everything the client
/// sends, since a client sends nothing between its hello and the reply.
#[derive(Default)]
pub struct HelloReader {
    inbound: Vec<u8>,
    /// The hello's length on the wire, once the key holder has told it.
    len: Option<usize>,
    discarding: bool,
}

impl HelloReader {
    /// Takes `bytes` the client sent.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.discarding {
            return;
        }
        let before = self.inbound.len();
        if before + bytes.len() > self.len.unwrap_or(HelloFraming::LONGEST_HELLO) {
            self.discard();
            return;
        }
        self.inbound.extend_from_slice(bytes);
        if before < HelloFraming::HELLO && self.is_reached() {
            HelloFraming::restore(&mut self.inbound);
        }
    }

    /// Records that the hello is `len` bytes long, as the key holder found.
    pub fn told(&mut self, len: usize) {
        self.len = Some(len);
        if self.inbound.len() > len {
            self.discard();
        }
    }

    /// Returns whether the bytes so far hold the hello's Noise message, for
    /// the key holder to read.
    #[must_use]
    pub fn is_reached(&self) -> bool {
        self.inbound.len() >= HelloFraming::HELLO
    }

    /// Returns whether the bytes so far are the whole hello, as long as the
    /// key holder found it to be.
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.len == Some(self.inbound.len())
    }

    /// Returns whether the client sent more than its hello, so that
    /// everything it sends is discarded.
    #[must_use]
    pub fn is_discarding(&self) -> bool {
        self.discarding
    }

    /// Returns the bytes so far, the representative turned back into its
    /// point once the Noise message has arrived.
    #[must_use]
    pub fn held(&self) -> &[u8] {
        &self.inbound
    }

    fn discard(&mut self) {
        self.discarding = true;
        self.inbound = Vec::new();
    }
}

#[cfg(test)]
mod tests {
    use blake3::Hasher;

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

    /// Returns the reply a key holder holding `server` writes to `hello`,
    /// read whole by a front, announcing `limits`.
    fn reply_to<L: Limits>(server: ServerKey, hello: &[u8], limits: &L) -> Answered {
        let mut reader = HelloReader::default();
        reader.push(hello);
        ServerKeys::from(server)
            .open::<L>(reader.held(), &[0], &random())
            .unwrap()
            .reply(
                limits,
                &connection_keys(),
                LIFETIME,
                START_NONCE,
                &*Counted::from(1 << 40),
            )
            .unwrap()
    }

    /// Runs a handshake of `L`'s service whose reply announces `limits`, and
    /// returns the reply's payload as the client's snow state reads it, with
    /// the reply's padding.
    fn payload_of<L: Limits>(limits: &L) -> (Vec<u8>, usize) {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (client, hello) =
            ClientHandshake::<L>::start(&[7; KEY_LEN], server.public(), SENT, Counted::from(0))
                .unwrap();
        let mut reply = reply_to(server, &hello, limits).answer.reply;
        HelloFraming::restore(&mut reply);
        let Replying::Waiting(mut noise) = client.replying else {
            panic!("the client waits for its reply");
        };
        let mut payload = vec![0; reply.len()];
        let len = noise
            .read_message(&reply[..Protocol::<L>::REPLY], &mut payload)
            .unwrap();
        payload.truncate(len);
        (payload, reply.len() - Protocol::<L>::REPLY)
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

    /// Returns the Noise message of a genuine hello to the server whose
    /// public key is `server`, whose payload names `padding`, as a front
    /// holds it.
    fn hello_naming(server: &[u8; KEY_LEN], padding: u16) -> Vec<u8> {
        let mut noise = Protocol::<ingest::Limits>::new()
            .builder(&random())
            .unwrap()
            .local_private_key(&[7; KEY_LEN])
            .unwrap()
            .remote_public_key(server)
            .unwrap()
            .build_initiator()
            .unwrap();
        let mut payload = SENT.as_nanosecond().to_be_bytes()[8..].to_vec();
        payload.extend_from_slice(&padding.to_be_bytes());
        let mut hello = vec![0; HelloFraming::HELLO];
        noise.write_message(&payload, &mut hello).unwrap();
        hello
    }

    #[test]
    fn a_hello_naming_more_padding_than_a_hello_carries_is_not_opened() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let public = *server.public();
        let keys = ServerKeys::from(server);
        for (padding, opened) in [(0, true), (1023, true), (1024, false), (u16::MAX, false)] {
            let opened_as =
                keys.open::<ingest::Limits>(&hello_naming(&public, padding), &[0], &random());
            assert_eq!(
                opened_as.map(|opened| (opened.len, opened.hello.timestamp)),
                opened.then_some((HelloFraming::HELLO + usize::from(padding), SENT)),
                "{padding}"
            );
        }
    }

    #[test]
    fn a_hello_is_opened_from_its_noise_message_to_the_longest_hello_and_no_further() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let public = *server.public();
        let keys = ServerKeys::from(server);
        let hello = hello_naming(&public, 5);
        for (len, opened) in [
            (HelloFraming::HELLO - 1, false),
            (HelloFraming::HELLO, true),
            (HelloFraming::LONGEST_HELLO, true),
            (HelloFraming::LONGEST_HELLO + 1, false),
        ] {
            let mut held = hello.clone();
            held.resize(len, 0);
            assert_eq!(
                keys.open::<ingest::Limits>(&held, &[0], &random())
                    .map(|opened| opened.len),
                opened.then_some(HelloFraming::HELLO + 5),
                "{len}"
            );
        }
    }

    #[test]
    fn a_hello_carries_the_clock_then_the_length_of_its_padding() {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (_, hello) = ClientHandshake::<query::Limits>::start(
            &[7; KEY_LEN],
            server.public(),
            SENT,
            Counted::from(0),
        )
        .unwrap();
        let mut held = hello.clone();
        HelloFraming::restore(&mut held);
        let mut noise = Protocol::<query::Limits>::new()
            .builder(&random())
            .unwrap()
            .local_private_key(&[42; KEY_LEN])
            .unwrap()
            .build_responder()
            .unwrap();
        let mut payload = [0; 64];
        let len = noise
            .read_message(&held[..HelloFraming::HELLO], &mut payload)
            .unwrap();
        let padding = u16::try_from(hello.len() - HelloFraming::HELLO).unwrap();
        let mut expected = SENT.as_nanosecond().to_be_bytes()[8..].to_vec();
        expected.extend_from_slice(&padding.to_be_bytes());
        assert_eq!(payload[..len], expected);
    }

    /// Returns what a client of the ingest service makes of a reply whose
    /// payload names `padding`, followed by that many bytes.
    fn finish_a_reply_naming(padding: u16) -> Result<bool, HandshakeError> {
        let server = ServerKey::new(Zeroizing::new([42; KEY_LEN]));
        let (mut client, hello) = ClientHandshake::<ingest::Limits>::start(
            &[7; KEY_LEN],
            server.public(),
            SENT,
            Counted::from(0),
        )
        .unwrap();
        let mut reader = HelloReader::default();
        reader.push(&hello);
        let mut noise = ServerKeys::from(server)
            .open::<ingest::Limits>(reader.held(), &[0], &random())
            .unwrap()
            .noise;
        let mut payload = vec![0; Protocol::<ingest::Limits>::REPLY_PAYLOAD];
        ingest::Limits {
            line_ceiling: 1 << 20,
            max_in_flight: 1,
        }
        .write(&mut payload[Protocol::<ingest::Limits>::REPLY_PAYLOAD - 12..]);
        payload.extend_from_slice(&padding.to_be_bytes());
        let mut reply = vec![0; Protocol::<ingest::Limits>::REPLY + usize::from(padding)];
        noise
            .write_message(&payload, &mut reply[..Protocol::<ingest::Limits>::REPLY])
            .unwrap();
        let point = reply[..KEY_LEN].try_into().unwrap();
        reply[..KEY_LEN].copy_from_slice(&elligator2::to_representative(&point, 0).unwrap());
        client.push(&reply);
        client.finish().map(|established| established.is_some())
    }

    #[test]
    fn a_reply_naming_more_padding_than_a_reply_carries_is_malformed() {
        assert!(finish_a_reply_naming(1023).unwrap());
        assert!(matches!(
            finish_a_reply_naming(1024),
            Err(HandshakeError::Malformed)
        ));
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
        let answer = reply_to(server, &hello, &LIMITS).answer;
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
    fn an_ingest_reply_carries_the_seed_the_keys_the_lifetime_the_nonce_the_limits_and_padding() {
        let (payload, padding) = payload_of(&ingest::Limits {
            line_ceiling: 0x1112_1314_1516_1718,
            max_in_flight: 0x090a_0b0c,
        });
        assert_eq!(payload.len(), 126);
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
        assert_eq!(
            payload[124..],
            u16::try_from(padding).unwrap().to_be_bytes()
        );
    }

    #[test]
    fn a_query_reply_carries_the_mask_seed_both_keys_the_lifetime_the_nonce_the_cap_and_padding() {
        let (payload, padding) = payload_of(&query::Limits {
            max_in_flight: 0x090a_0b0c,
        });
        assert_eq!(payload.len(), 118);
        assert_eq!(payload[32..64], [3; 32]);
        assert_eq!(payload[64..96], [4; 32]);
        assert_eq!(payload[96..104], [0, 0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(payload[104..112], START_NONCE.0);
        assert_eq!(payload[112..116], [9, 10, 11, 12]);
        assert_eq!(
            payload[116..],
            u16::try_from(padding).unwrap().to_be_bytes()
        );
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
        let limits = ingest::Limits {
            line_ceiling: 1 << 20,
            max_in_flight: 1,
        };
        let answer = reply_to(server, &hello, &limits).answer;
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
