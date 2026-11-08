use blake3::Hasher;
use snow::{Builder, HandshakeState};
use zeroize::Zeroizing;

use super::resolver::{HiddenResolver, RepresentativeSlot};
use super::transport::Transport;
use super::{KEY_LEN, MAX_NOISE_MESSAGE, TAG_LEN, random_below};

const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";
const MAJOR: u32 = 1;
const LEN_FIELD: usize = 2;
const TIMESTAMP_LEN: usize = 8;
const PADDING_CHOICES: u32 = 1024;
/// Shortest message 1 after its representative: the encrypted static key and
/// the encrypted timestamp.
const MIN_HELLO_REST: usize = KEY_LEN + TAG_LEN + TIMESTAMP_LEN + TAG_LEN;
/// Shortest message 2 after its representative: an empty encrypted payload.
const MIN_REPLY_REST: usize = TAG_LEN;
const MAX_REST: usize = MAX_NOISE_MESSAGE - KEY_LEN;

#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    #[error(transparent)]
    Noise(#[from] snow::Error),
    #[error("cannot draw random padding: {0}")]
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

    /// Returns `noise`, a message snow wrote, as the wire carries it: its point
    /// replaced by `representative`, then the rest's masked length.
    fn seal(&self, representative: &[u8; KEY_LEN], noise: &[u8]) -> Vec<u8> {
        let rest = &noise[KEY_LEN..];
        let len = u16::try_from(rest.len()).expect("a Noise message fits 65535 bytes");
        let mask = self.mask(representative);
        let mut wire = Vec::with_capacity(KEY_LEN + LEN_FIELD + rest.len());
        wire.extend_from_slice(representative);
        wire.extend(
            len.to_be_bytes()
                .iter()
                .zip(mask)
                .map(|(byte, mask)| byte ^ mask),
        );
        wire.extend_from_slice(rest);
        wire
    }

    /// Returns the message at the front of `inbound` as snow reads it, with
    /// the point restored, and the bytes it took, once all of it has arrived.
    ///
    /// # Errors
    ///
    /// Returns `Err` if its length is outside `min..=MAX_REST`.
    fn open(&self, inbound: &[u8], min: usize) -> Result<Option<(Vec<u8>, usize)>, ()> {
        let Some((representative, rest)) = inbound.split_first_chunk::<KEY_LEN>() else {
            return Ok(None);
        };
        let Some((masked, rest)) = rest.split_first_chunk::<LEN_FIELD>() else {
            return Ok(None);
        };
        let mask = self.mask(representative);
        let len = usize::from(u16::from_be_bytes([
            masked[0] ^ mask[0],
            masked[1] ^ mask[1],
        ]));
        if !(min..=MAX_REST).contains(&len) {
            return Err(());
        }
        let Some(rest) = rest.get(..len) else {
            return Ok(None);
        };
        let mut noise = Vec::with_capacity(KEY_LEN + len);
        noise.extend_from_slice(&elligator2::from_representative(representative));
        noise.extend_from_slice(rest);
        Ok(Some((noise, KEY_LEN + LEN_FIELD + len)))
    }
}

fn prologue(service: &str) -> Vec<u8> {
    format!("taipe/{service}/{MAJOR}").into_bytes()
}

fn builder<'a>(prologue: &'a [u8], slot: &RepresentativeSlot) -> Result<Builder<'a>, snow::Error> {
    Builder::with_resolver(PARAMS.parse()?, Box::new(HiddenResolver::new(slot.clone())))
        .prologue(prologue)
}

/// Returns a payload of `prefix` and up to 1023 bytes of padding.
fn padded(prefix: &[u8]) -> Result<Zeroizing<Vec<u8>>, HandshakeError> {
    let padding = random_below(PADDING_CHOICES).map_err(HandshakeError::Random)?;
    let mut payload = Zeroizing::new(vec![0; prefix.len() + padding]);
    payload[..prefix.len()].copy_from_slice(prefix);
    Ok(payload)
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
    /// Returns [`HandshakeError`] if a key is malformed, randomness fails, or
    /// `now` is before the epoch.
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
        let payload = padded(&timestamp.to_be_bytes())?;
        let mut message = vec![0; MAX_NOISE_MESSAGE];
        let len = noise.write_message(&payload, &mut message)?;
        let representative = slot.take().ok_or(snow::Error::Rng)?;
        let server = ServerPublic(*server);
        let hello = server.seal(&representative, &message[..len]);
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
        let Some((reply, taken)) = self
            .server
            .open(&self.inbound, MIN_REPLY_REST)
            .map_err(|()| HandshakeError::Malformed)?
        else {
            return Ok(None);
        };
        let mut noise = self.noise.take().ok_or(HandshakeError::Finished)?;
        let mut payload = Zeroizing::new(vec![0; reply.len()]);
        noise.read_message(&reply, &mut payload)?;
        let mut transport = Transport::new(noise, true)?;
        transport.push(&self.inbound[taken..]);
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

/// The server's end of a handshake. It never reacts to a bad hello: one that
/// does not decode or decrypt, or that the ACL server refuses, leaves it
/// discarding everything the client sends.
pub struct ServerHandshake {
    noise: HandshakeState,
    slot: RepresentativeSlot,
    server: ServerPublic,
    inbound: Vec<u8>,
    hello: Hello,
}

impl ServerHandshake {
    /// Waits for a hello to the server of `service` with the static key pair
    /// `private`, `public`.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if the key is malformed.
    pub fn new(
        service: &str,
        private: &[u8; KEY_LEN],
        public: &[u8; KEY_LEN],
    ) -> Result<Self, HandshakeError> {
        let slot = RepresentativeSlot::default();
        let prologue = prologue(service);
        let noise = builder(&prologue, &slot)?
            .local_private_key(private)?
            .build_responder()?;
        Ok(Self {
            noise,
            slot,
            server: ServerPublic(*public),
            inbound: Vec::new(),
            hello: Hello::Pending,
        })
    }

    pub fn push(&mut self, bytes: &[u8]) {
        match self.hello {
            Hello::Pending => {
                self.inbound.extend_from_slice(bytes);
                self.read();
            }
            Hello::Arrived { .. } if !bytes.is_empty() => self.refuse(),
            Hello::Arrived { .. } | Hello::Discarding => {}
        }
    }

    #[must_use]
    pub fn hello(&self) -> Hello {
        self.hello
    }

    /// Discards everything from now on, as for a hello that did not decrypt.
    pub fn refuse(&mut self) {
        self.hello = Hello::Discarding;
        self.inbound = Vec::new();
    }

    /// Answers a hello that [`Arrived`](Hello::Arrived), and returns the
    /// transport with message 2, to send.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeError`] if no hello arrived, or snow or randomness
    /// fails.
    pub fn accept(mut self) -> Result<(Transport, Vec<u8>), HandshakeError> {
        if !matches!(self.hello, Hello::Arrived { .. }) {
            return Err(HandshakeError::Finished);
        }
        let payload = padded(&[])?;
        let mut message = vec![0; MAX_NOISE_MESSAGE];
        let len = self.noise.write_message(&payload, &mut message)?;
        let representative = self.slot.take().ok_or(snow::Error::Rng)?;
        let reply = self.server.seal(&representative, &message[..len]);
        Ok((Transport::new(self.noise, false)?, reply))
    }

    fn read(&mut self) {
        let hello = match self.server.open(&self.inbound, MIN_HELLO_REST) {
            Ok(Some((hello, taken))) if taken == self.inbound.len() => hello,
            Ok(None) => return,
            Ok(Some(_)) | Err(()) => return self.refuse(),
        };
        let mut payload = Zeroizing::new(vec![0; hello.len()]);
        let arrived = self
            .noise
            .read_message(&hello, &mut payload)
            .ok()
            .and_then(|len| payload[..len].first_chunk::<TIMESTAMP_LEN>().copied())
            .and_then(|timestamp| {
                let nanos = i128::from(u64::from_be_bytes(timestamp));
                jiff::Timestamp::from_nanosecond(nanos).ok()
            })
            .zip(
                self.noise
                    .get_remote_static()
                    .and_then(|key| <[u8; KEY_LEN]>::try_from(key).ok()),
            );
        match arrived {
            Some((timestamp, key)) => {
                self.hello = Hello::Arrived { key, timestamp };
                self.inbound = Vec::new();
            }
            None => self.refuse(),
        }
    }
}
