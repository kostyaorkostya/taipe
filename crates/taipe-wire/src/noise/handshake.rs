use std::mem;
use std::ops::RangeInclusive;

use blake3::Hasher;
use snow::{Builder, HandshakeState};
use taipe_core::registry::PublicKey;
use zeroize::Zeroizing;

use super::resolver::{HiddenResolver, MlKem};
use super::transport::{Split, Transport};
use super::{HASH_LEN, KEY_LEN, Padding, TAG_LEN};

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error(transparent)]
    Noise(#[from] snow::Error),
    #[error("cannot draw randomness: {0}")]
    Random(getrandom::Error),
    #[error("the clock is outside what a handshake can carry")]
    Clock,
    #[error("the server's reply is malformed")]
    Malformed,
    #[error("no hello to answer, or the handshake finished already")]
    Finished,
    #[error("an ephemeral key has no Elligator2 representative")]
    Unrepresentable,
}

/// The Noise protocol one listener speaks, its prologue naming the service.
struct Protocol {
    prologue: Vec<u8>,
}

impl Protocol {
    const PARAMS: &str = "Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s";
    const MAJOR: u32 = 1;

    fn new(service: &str) -> Self {
        Self {
            prologue: format!("taipe/{service}/{}", Self::MAJOR).into_bytes(),
        }
    }

    fn builder(&self) -> Result<Builder<'_>, snow::Error> {
        Builder::with_resolver(Self::PARAMS.parse()?, Box::new(HiddenResolver))
            .prologue(&self.prologue)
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
    /// Message 2 after its representative, without padding: the KEM
    /// ciphertext and the mask seed, each encrypted.
    const REPLY_REST: usize = MlKem::CIPHERTEXT_LEN + TAG_LEN + Transport::MASK_SEED_LEN + TAG_LEN;

    fn padding() -> Result<usize, HandshakeError> {
        Padding::HELLO.draw().map_err(HandshakeError::Random)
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
    ) -> Result<Vec<u8>, HandshakeError> {
        let mut wire = vec![0; Self::HEADER + longest_rest];
        let len = noise.write_message(payload, &mut wire[Self::LEN_FIELD..])?;
        wire.truncate(Self::LEN_FIELD + len);
        let point = wire[Self::LEN_FIELD..Self::HEADER]
            .try_into()
            .map_err(|_| HandshakeError::Malformed)?;
        let mut tweak = [0; 1];
        getrandom::fill(&mut tweak).map_err(HandshakeError::Random)?;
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

/// The client's end of a handshake.
pub struct ClientHandshake {
    noise: Option<HandshakeState>,
    framing: HelloFraming,
    inbound: Vec<u8>,
}

impl ClientHandshake {
    /// Starts a handshake with the server of `service` whose static public key
    /// is `server`, as the client whose static private key is `private`, at
    /// `now` by the client's clock. Returns it with message 1, to send.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if snow or randomness fails, or `now` is
    /// before the epoch.
    pub fn start(
        service: &str,
        private: &[u8; KEY_LEN],
        server: &[u8; KEY_LEN],
        now: jiff::Timestamp,
    ) -> Result<(Self, Vec<u8>), HandshakeError> {
        let protocol = Protocol::new(service);
        let mut noise = protocol
            .builder()?
            .local_private_key(private)?
            .remote_public_key(server)?
            .build_initiator()?;
        let timestamp = u64::try_from(now.as_nanosecond()).map_err(|_| HandshakeError::Clock)?;
        let mut payload = [0; HelloFraming::TIMESTAMP_LEN + HelloFraming::MAX_PADDING];
        payload[..HelloFraming::TIMESTAMP_LEN].copy_from_slice(&timestamp.to_be_bytes());
        let payload = &payload[..HelloFraming::TIMESTAMP_LEN + HelloFraming::padding()?];
        let framing = HelloFraming { server: *server };
        let hello = framing.write(
            &mut noise,
            payload,
            HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING,
        )?;
        Ok((
            Self {
                noise: Some(noise),
                framing,
                inbound: Vec::new(),
            },
            hello,
        ))
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.inbound.extend_from_slice(bytes);
    }

    /// Returns the transport once the server's reply has arrived, with the
    /// bytes that followed it in the transport's input.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if the reply is malformed or fails to
    /// decrypt, or the transport was returned already; the connection is then
    /// of no further use.
    pub fn finish(&mut self) -> Result<Option<Transport>, HandshakeError> {
        if self.noise.is_none() {
            return Err(HandshakeError::Finished);
        }
        let Some(wire_len) = self
            .framing
            .wire_len(
                &self.inbound,
                HelloFraming::REPLY_REST..=HelloFraming::REPLY_REST + HelloFraming::MAX_PADDING,
            )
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
        let mut payload = Zeroizing::new([0; Transport::MASK_SEED_LEN + HelloFraming::MAX_PADDING]);
        let len = noise.read_message(reply, &mut payload[..])?;
        let seed = payload[..len]
            .first_chunk::<{ Transport::MASK_SEED_LEN }>()
            .ok_or(HandshakeError::Malformed)?;
        let (keys, hash) = split(&mut noise);
        let mut transport = Transport::new(keys, &hash, seed, true);
        transport.push(&self.inbound[wire_len..]);
        self.inbound = Vec::new();
        Ok(Some(transport))
    }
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
#[derive(Clone)]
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

    #[must_use]
    pub fn primary(&self) -> &ServerKey {
        &self.0[0]
    }

    #[must_use]
    pub fn previous(&self) -> &[ServerKey] {
        &self.0[1..]
    }
}

impl From<ServerKey> for ServerKeys {
    fn from(primary: ServerKey) -> Self {
        Self(vec![primary])
    }
}

/// What a server's handshake has read of the client's hello.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Hello {
    /// Not all of it has arrived.
    Pending,
    /// It decrypted, naming the client's static key and its clock, with the
    /// handshake hash so far, which no two hellos share, and the public key
    /// of the server's key it decrypted under; the ACL server decides
    /// whether to [`ServerHandshake::accept`] it.
    Arrived {
        key: [u8; KEY_LEN],
        timestamp: jiff::Timestamp,
        hash: [u8; HASH_LEN],
        server: [u8; KEY_LEN],
    },
    /// It cannot be answered, and everything the client sends is discarded.
    Discarding,
}

enum State {
    /// The header has not all arrived.
    Reading,
    /// The header has arrived and been restored. Each candidate is a key's
    /// index with the wire length the hello has if it is to that key, for
    /// each key under which that length is one a hello can have and the
    /// bytes so far have not passed.
    Candidates(Vec<Candidate>),
    Arrived {
        noise: Box<HandshakeState>,
        key: [u8; KEY_LEN],
        timestamp: jiff::Timestamp,
        hash: [u8; HASH_LEN],
        server: usize,
    },
    Discarding,
}

#[derive(Clone, Copy)]
struct Candidate {
    server: usize,
    wire_len: usize,
}

/// The server's end of a handshake. It never reacts to a bad hello: one that
/// does not decode or decrypt, or that the ACL server refuses, leaves it
/// discarding everything the client sends.
///
/// A hello's length is masked under the key its client pins, which the
/// server learns only by decrypting the hello. So it unmasks the length
/// under each of its keys, and tries a key once the bytes so far are as long
/// as the hello would be under it. A key whose length the bytes pass is
/// ruled out, since a client sends nothing between its hello and the reply.
///
/// Until a whole hello has arrived it holds only the bytes so far, at most
/// the longest hello, so a probe that never completes one costs no more.
pub struct ServerHandshake {
    protocol: Protocol,
    keys: ServerKeys,
    inbound: Vec<u8>,
    state: State,
}

impl ServerHandshake {
    /// Waits for a hello to the server of `service` whose static keys are
    /// `keys`.
    #[must_use]
    pub fn new(service: &str, keys: &ServerKeys) -> Self {
        Self {
            protocol: Protocol::new(service),
            keys: keys.clone(),
            inbound: Vec::new(),
            state: State::Reading,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        match self.state {
            State::Reading | State::Candidates(_) => {
                self.inbound.extend_from_slice(bytes);
                self.read();
            }
            State::Arrived { .. } if !bytes.is_empty() => self.refuse(),
            State::Arrived { .. } | State::Discarding => {}
        }
    }

    #[must_use]
    pub fn hello(&self) -> Hello {
        match self.state {
            State::Reading | State::Candidates(_) => Hello::Pending,
            State::Arrived {
                key,
                timestamp,
                hash,
                server,
                ..
            } => Hello::Arrived {
                key,
                timestamp,
                hash,
                server: self.keys.0[server].public,
            },
            State::Discarding => Hello::Discarding,
        }
    }

    /// Discards everything from now on, as for a hello that did not decrypt.
    pub fn refuse(&mut self) {
        self.state = State::Discarding;
        self.inbound = Vec::new();
    }

    /// Answers a hello that [`Arrived`](Hello::Arrived), and returns the
    /// transport with message 2, to send.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if no hello arrived, or snow or randomness
    /// fails.
    pub fn accept(self) -> Result<(Transport, Vec<u8>), HandshakeError> {
        let State::Arrived {
            mut noise, server, ..
        } = self.state
        else {
            return Err(HandshakeError::Finished);
        };
        let framing = HelloFraming {
            server: self.keys.0[server].public,
        };
        let mut seed = Zeroizing::new([0; Transport::MASK_SEED_LEN]);
        getrandom::fill(&mut *seed).map_err(HandshakeError::Random)?;
        let mut payload = Zeroizing::new([0; Transport::MASK_SEED_LEN + HelloFraming::MAX_PADDING]);
        payload[..Transport::MASK_SEED_LEN].copy_from_slice(&*seed);
        let payload = &payload[..Transport::MASK_SEED_LEN + HelloFraming::padding()?];
        let reply = framing.write(
            &mut noise,
            payload,
            HelloFraming::REPLY_REST + HelloFraming::MAX_PADDING,
        )?;
        let (keys, hash) = split(&mut noise);
        Ok((Transport::new(keys, &hash, &seed, false), reply))
    }

    fn read(&mut self) {
        let candidates = if let State::Candidates(candidates) = &mut self.state {
            mem::take(candidates)
        } else {
            let Some(candidates) = self.candidates() else {
                return;
            };
            candidates
        };
        let len = self.inbound.len();
        for candidate in candidates
            .iter()
            .filter(|candidate| candidate.wire_len == len)
        {
            if let Some(state) = self.decrypt(*candidate) {
                self.state = state;
                self.inbound = Vec::new();
                return;
            }
        }
        let left: Vec<_> = candidates
            .into_iter()
            .filter(|candidate| candidate.wire_len > len)
            .collect();
        let Some(longest) = left.iter().map(|candidate| candidate.wire_len).max() else {
            return self.refuse();
        };
        self.inbound.reserve_exact(longest - len);
        self.state = State::Candidates(left);
    }

    /// Returns a candidate for each key under which the header's length is
    /// one a hello can have, and restores the header; `None` while the
    /// header has not all arrived.
    fn candidates(&mut self) -> Option<Vec<Candidate>> {
        let rest = HelloFraming::HELLO_REST..=HelloFraming::HELLO_REST + HelloFraming::MAX_PADDING;
        let mut candidates = Vec::with_capacity(self.keys.0.len());
        for (server, key) in self.keys.0.iter().enumerate() {
            let framing = HelloFraming { server: key.public };
            match framing.wire_len(&self.inbound, rest.clone()) {
                Ok(Some(wire_len)) => candidates.push(Candidate { server, wire_len }),
                Ok(None) => return None,
                Err(()) => {}
            }
        }
        HelloFraming::restore(&mut self.inbound);
        Some(candidates)
    }

    fn decrypt(&self, candidate: Candidate) -> Option<State> {
        let mut noise = self
            .protocol
            .builder()
            .ok()?
            .local_private_key(&*self.keys.0[candidate.server].private)
            .ok()?
            .build_responder()
            .ok()?;
        let hello = &self.inbound[HelloFraming::LEN_FIELD..candidate.wire_len];
        let mut payload =
            Zeroizing::new([0; HelloFraming::TIMESTAMP_LEN + HelloFraming::MAX_PADDING]);
        let len = noise.read_message(hello, &mut payload[..]).ok()?;
        let key = <[u8; KEY_LEN]>::try_from(noise.get_remote_static()?).ok()?;
        let timestamp = payload[..len].first_chunk::<{ HelloFraming::TIMESTAMP_LEN }>()?;
        let nanos = i128::from(u64::from_be_bytes(*timestamp));
        let timestamp = jiff::Timestamp::from_nanosecond(nanos).ok()?;
        let hash = <[u8; HASH_LEN]>::try_from(noise.get_handshake_hash()).ok()?;
        Some(State::Arrived {
            noise: Box::new(noise),
            key,
            timestamp,
            hash,
            server: candidate.server,
        })
    }
}
