use std::ops::RangeInclusive;

use blake3::Hasher;
use snow::{Builder, HandshakeState};
use zeroize::Zeroizing;

use super::resolver::{HiddenResolver, MlKem, RepresentativeSlot};
use super::transport::{MASK_SEED_LEN, Transport};
use super::{KEY_LEN, TAG_LEN, random_below};

const PARAMS: &str = "Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s";
const MAJOR: u32 = 1;
const LEN_FIELD: usize = 2;
/// The representative and the masked length that open a handshake message.
const HEADER: usize = KEY_LEN + LEN_FIELD;
const TIMESTAMP_LEN: usize = 8;
const PADDING_CHOICES: u32 = 1024;
const MAX_PADDING: usize = PADDING_CHOICES as usize - 1;
/// Message 1 after its representative, without padding: the KEM public key,
/// the static key and the timestamp, each encrypted.
const HELLO_REST: usize =
    MlKem::PUBLIC_KEY_LEN + TAG_LEN + KEY_LEN + TAG_LEN + TIMESTAMP_LEN + TAG_LEN;
/// Message 2 after its representative, without padding: the KEM ciphertext
/// and the mask seed, each encrypted.
const REPLY_REST: usize = MlKem::CIPHERTEXT_LEN + TAG_LEN + MASK_SEED_LEN + TAG_LEN;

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
}

/// The server's static public key, which keys the masks of both handshake
/// messages' lengths.
#[derive(Clone, Copy)]
struct ServerPublic([u8; KEY_LEN]);

impl ServerPublic {
    fn mask(&self, representative: &[u8; KEY_LEN]) -> [u8; LEN_FIELD] {
        let hash = Hasher::new_derive_key("taipe hello length v1")
            .update(&self.0)
            .update(representative)
            .finalize();
        [hash.as_bytes()[0], hash.as_bytes()[1]]
    }

    /// Writes the next handshake message of `noise` with `payload` as the
    /// wire carries it. snow writes after the length field, and the point it
    /// writes first is then overwritten by the representative and the masked
    /// length, so the message is built in place.
    fn write(
        &self,
        noise: &mut HandshakeState,
        slot: &RepresentativeSlot,
        payload: &[u8],
        longest_rest: usize,
    ) -> Result<Vec<u8>, HandshakeError> {
        let mut wire = vec![0; HEADER + longest_rest];
        let len = noise.write_message(payload, &mut wire[LEN_FIELD..])?;
        wire.truncate(LEN_FIELD + len);
        let representative = slot.take().ok_or(snow::Error::Rng)?;
        let rest = u16::try_from(len - KEY_LEN).map_err(|_| HandshakeError::Malformed)?;
        let mask = self.mask(&representative);
        wire[..KEY_LEN].copy_from_slice(&representative);
        for (byte, (len, mask)) in wire[KEY_LEN..HEADER]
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
        let Some(masked) = after.first_chunk::<LEN_FIELD>() else {
            return Ok(None);
        };
        let mask = self.mask(representative);
        let len = usize::from(u16::from_be_bytes([
            masked[0] ^ mask[0],
            masked[1] ^ mask[1],
        ]));
        if rest.contains(&len) {
            Ok(Some(HEADER + len))
        } else {
            Err(())
        }
    }

    /// Turns the whole message at the front of `wire` back into what snow
    /// wrote: the representative's point in place of the header's last 32
    /// bytes. Returns that message.
    fn restore(wire: &mut [u8], wire_len: usize) -> &[u8] {
        let representative: [u8; KEY_LEN] = wire[..KEY_LEN]
            .try_into()
            .expect("a header holds a representative");
        wire[LEN_FIELD..HEADER].copy_from_slice(&elligator2::from_representative(&representative));
        &wire[LEN_FIELD..wire_len]
    }
}

fn prologue(service: &str) -> Vec<u8> {
    format!("taipe/{service}/{MAJOR}").into_bytes()
}

fn builder<'a>(prologue: &'a [u8], slot: &RepresentativeSlot) -> Result<Builder<'a>, snow::Error> {
    Builder::with_resolver(PARAMS.parse()?, Box::new(HiddenResolver::new(slot.clone())))
        .prologue(prologue)
}

fn padding() -> Result<usize, HandshakeError> {
    random_below(PADDING_CHOICES).map_err(HandshakeError::Random)
}

/// The client's end of a handshake.
pub struct ClientHandshake {
    noise: Option<HandshakeState>,
    server: ServerPublic,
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
        let slot = RepresentativeSlot::default();
        let prologue = prologue(service);
        let mut noise = builder(&prologue, &slot)?
            .local_private_key(private)?
            .remote_public_key(server)?
            .build_initiator()?;
        let timestamp = u64::try_from(now.as_nanosecond()).map_err(|_| HandshakeError::Clock)?;
        let mut payload = [0; TIMESTAMP_LEN + MAX_PADDING];
        payload[..TIMESTAMP_LEN].copy_from_slice(&timestamp.to_be_bytes());
        let payload = &payload[..TIMESTAMP_LEN + padding()?];
        let server = ServerPublic(*server);
        let hello = server.write(&mut noise, &slot, payload, HELLO_REST + MAX_PADDING)?;
        Ok((
            Self {
                noise: Some(noise),
                server,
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
        let Some(wire_len) = self
            .server
            .wire_len(&self.inbound, REPLY_REST..=REPLY_REST + MAX_PADDING)
            .map_err(|()| HandshakeError::Malformed)?
        else {
            return Ok(None);
        };
        if self.inbound.len() < wire_len {
            return Ok(None);
        }
        let mut noise = self.noise.take().ok_or(HandshakeError::Finished)?;
        let reply = ServerPublic::restore(&mut self.inbound, wire_len);
        let mut payload = Zeroizing::new([0; MASK_SEED_LEN + MAX_PADDING]);
        let len = noise.read_message(reply, &mut payload[..])?;
        let seed = payload[..len]
            .first_chunk::<MASK_SEED_LEN>()
            .ok_or(HandshakeError::Malformed)?;
        let mut transport = Transport::new(noise, true, seed)?;
        transport.push(&self.inbound[wire_len..]);
        self.inbound = Vec::new();
        Ok(Some(transport))
    }
}

/// What a server's handshake has read of the client's hello.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Hello {
    /// Not all of it has arrived.
    Pending,
    /// It decrypted, naming the client's static key and its clock; the ACL
    /// server decides whether to [`ServerHandshake::accept`] it.
    Arrived {
        key: [u8; KEY_LEN],
        timestamp: jiff::Timestamp,
    },
    /// It cannot be answered, and everything the client sends is discarded.
    Discarding,
}

enum State {
    Reading,
    Arrived {
        noise: Box<HandshakeState>,
        slot: RepresentativeSlot,
        key: [u8; KEY_LEN],
        timestamp: jiff::Timestamp,
    },
    Discarding,
}

/// The server's end of a handshake. It never reacts to a bad hello: one that
/// does not decode or decrypt, or that the ACL server refuses, leaves it
/// discarding everything the client sends.
///
/// Until a whole hello has arrived it holds only the bytes so far, at most
/// the longest hello, so a probe that never completes one costs no more.
pub struct ServerHandshake {
    prologue: Vec<u8>,
    private: Zeroizing<[u8; KEY_LEN]>,
    server: ServerPublic,
    inbound: Vec<u8>,
    state: State,
}

impl ServerHandshake {
    /// Waits for a hello to the server of `service` with the static key pair
    /// `private`, `public`.
    #[must_use]
    pub fn new(service: &str, private: &[u8; KEY_LEN], public: &[u8; KEY_LEN]) -> Self {
        Self {
            prologue: prologue(service),
            private: Zeroizing::new(*private),
            server: ServerPublic(*public),
            inbound: Vec::new(),
            state: State::Reading,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        match self.state {
            State::Reading => {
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
            State::Reading => Hello::Pending,
            State::Arrived { key, timestamp, .. } => Hello::Arrived { key, timestamp },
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
            mut noise, slot, ..
        } = self.state
        else {
            return Err(HandshakeError::Finished);
        };
        let mut seed = Zeroizing::new([0; MASK_SEED_LEN]);
        getrandom::fill(&mut *seed).map_err(HandshakeError::Random)?;
        let mut payload = Zeroizing::new([0; MASK_SEED_LEN + MAX_PADDING]);
        payload[..MASK_SEED_LEN].copy_from_slice(&*seed);
        let payload = &payload[..MASK_SEED_LEN + padding()?];
        let reply = self
            .server
            .write(&mut noise, &slot, payload, REPLY_REST + MAX_PADDING)?;
        Ok((Transport::new(*noise, false, &seed)?, reply))
    }

    fn read(&mut self) {
        let wire_len = match self
            .server
            .wire_len(&self.inbound, HELLO_REST..=HELLO_REST + MAX_PADDING)
        {
            Ok(Some(wire_len)) => wire_len,
            Ok(None) => return,
            Err(()) => return self.refuse(),
        };
        if self.inbound.len() < wire_len {
            self.inbound.reserve_exact(wire_len - self.inbound.len());
            return;
        }
        if self.inbound.len() > wire_len {
            return self.refuse();
        }
        match self.decrypt(wire_len) {
            Some(state) => {
                self.state = state;
                self.inbound = Vec::new();
            }
            None => self.refuse(),
        }
    }

    fn decrypt(&mut self, wire_len: usize) -> Option<State> {
        let slot = RepresentativeSlot::default();
        let mut noise = builder(&self.prologue, &slot)
            .ok()?
            .local_private_key(&*self.private)
            .ok()?
            .build_responder()
            .ok()?;
        let hello = ServerPublic::restore(&mut self.inbound, wire_len);
        let mut payload = Zeroizing::new([0; TIMESTAMP_LEN + MAX_PADDING]);
        let len = noise.read_message(hello, &mut payload[..]).ok()?;
        let key = <[u8; KEY_LEN]>::try_from(noise.get_remote_static()?).ok()?;
        let timestamp = payload[..len].first_chunk::<TIMESTAMP_LEN>()?;
        let nanos = i128::from(u64::from_be_bytes(*timestamp));
        let timestamp = jiff::Timestamp::from_nanosecond(nanos).ok()?;
        Some(State::Arrived {
            noise: Box::new(noise),
            slot,
            key,
            timestamp,
        })
    }
}
