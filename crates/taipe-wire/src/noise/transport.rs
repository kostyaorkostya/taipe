use std::rc::Rc;

use blake3::{Hasher, OutputReader};
use zeroize::Zeroizing;

use super::cipher::CipherState;
use super::{HASH_LEN, MAX_NOISE_MESSAGE, Padding, TAG_LEN};
use crate::{Random, RandomError};

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("a frame fails to decrypt")]
    Decrypt,
    #[error("every nonce of a direction is used")]
    NonceExhausted,
    #[error("cannot draw random padding: {0}")]
    Random(RandomError),
    #[error("a frame is malformed")]
    Malformed,
    #[error("the stream ends inside a frame")]
    Truncated,
    #[error("the session failed earlier")]
    Poisoned,
}

/// One direction's mask stream: two bytes for each frame's length.
struct Masks(OutputReader);

impl Masks {
    fn new(context: &str, seed: &[u8; Transport::MASK_SEED_LEN], handshake_hash: &[u8]) -> Self {
        Self(
            Hasher::new_derive_key(context)
                .update(seed)
                .update(handshake_hash)
                .finalize_xof(),
        )
    }

    fn apply(&mut self, len: [u8; Transport::LEN_FIELD]) -> [u8; Transport::LEN_FIELD] {
        let mut mask = [0; Transport::LEN_FIELD];
        self.0.fill(&mut mask);
        [len[0] ^ mask[0], len[1] ^ mask[1]]
    }
}

/// The transport keys one end of a finished handshake holds: the key it
/// seals frames with and the key it opens them with.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub(super) struct Split {
    pub(super) send: Zeroizing<[u8; CipherState::KEY_LEN]>,
    pub(super) receive: Zeroizing<[u8; CipherState::KEY_LEN]>,
}

/// Both ends of an established Noise session: data sealed into frames whose
/// lengths are masked and whose plaintext carries padding, with the keys
/// ratcheted after every frame.
///
/// Any error poisons it, as the masks and nonces of the two ends no longer
/// agree; every later call fails with [`TransportError::Poisoned`].
pub struct Transport {
    outgoing: CipherState,
    incoming: CipherState,
    sending: Masks,
    receiving: Masks,
    inbound: Vec<u8>,
    start: usize,
    /// The unmasked length of the frame at `start`, once read.
    frame: Option<usize>,
    poisoned: bool,
    random: Rc<dyn Random>,
}

impl Transport {
    const LEN_FIELD: usize = 2;
    /// Length of the seed the server sends in message 2 for the frames'
    /// length masks.
    pub(super) const MASK_SEED_LEN: usize = 32;
    /// Most data one frame carries, with its length and the most padding.
    pub const MAX_FRAME_DATA: usize =
        MAX_NOISE_MESSAGE - TAG_LEN - Self::LEN_FIELD - Padding::FRAME.max();

    /// Starts one end's transport from its finished handshake's `keys` and
    /// `handshake_hash`, and the reply's mask `seed`; the client's end is the
    /// `initiator`. It draws its padding from `random`.
    pub(super) fn new(
        keys: &Split,
        handshake_hash: &[u8; HASH_LEN],
        seed: &[u8; Transport::MASK_SEED_LEN],
        initiator: bool,
        random: Rc<dyn Random>,
    ) -> Self {
        let client = Masks::new("taipe frame length v1 client", seed, handshake_hash);
        let server = Masks::new("taipe frame length v1 server", seed, handshake_hash);
        let (sending, receiving) = if initiator {
            (client, server)
        } else {
            (server, client)
        };
        Self {
            outgoing: CipherState::new(&keys.send),
            incoming: CipherState::new(&keys.receive),
            sending,
            receiving,
            inbound: Vec::new(),
            start: 0,
            frame: None,
            poisoned: false,
            random,
        }
    }

    /// Appends `data`, sealed into frames, to `out`; on error `out` is left as
    /// it was.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if randomness or encryption fails, or the
    /// session failed earlier.
    pub fn seal(&mut self, data: &[u8], out: &mut Vec<u8>) -> Result<(), TransportError> {
        let at = out.len();
        let sealed = self.unpoisoned().and_then(|()| {
            data.chunks(Self::MAX_FRAME_DATA)
                .try_for_each(|chunk| self.seal_frame(chunk, out))
        });
        if sealed.is_err() {
            out.truncate(at);
            self.poisoned = true;
        }
        sealed
    }

    pub fn push(&mut self, bytes: &[u8]) {
        let mut inbound = self.inbound(bytes.len());
        inbound.extend_from_slice(bytes);
        self.received(inbound);
    }

    /// Takes the bytes that arrived and are not yet opened, with spare
    /// capacity for at least `min` more to be read into before they are
    /// given back with [`Self::received`].
    #[must_use]
    pub fn inbound(&mut self, min: usize) -> Vec<u8> {
        self.inbound.drain(..self.start);
        self.start = 0;
        self.inbound.reserve(min);
        std::mem::take(&mut self.inbound)
    }

    /// Gives back what [`Self::inbound`] took, with the bytes read into it.
    pub fn received(&mut self, inbound: Vec<u8>) {
        self.inbound = inbound;
    }

    /// Opens every frame that has arrived whole, appending its data to
    /// `data`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if a frame is malformed or fails to
    /// decrypt, the direction's nonces are used up, or an earlier call
    /// failed.
    pub fn open(&mut self, data: &mut Vec<u8>) -> Result<(), TransportError> {
        let opened = self.unpoisoned().and_then(|()| self.open_frames(data));
        if opened.is_err() {
            self.poisoned = true;
        }
        opened
    }

    /// Checks that the stream ended between frames.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Truncated`] if part of a frame arrived.
    pub fn end(&self) -> Result<(), TransportError> {
        if self.frame.is_none() && self.start == self.inbound.len() {
            Ok(())
        } else {
            Err(TransportError::Truncated)
        }
    }

    fn unpoisoned(&self) -> Result<(), TransportError> {
        if self.poisoned {
            Err(TransportError::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Appends one frame of `chunk` to `out`, its plaintext sealed in place:
    /// data, padding, then the data's length.
    fn seal_frame(&mut self, chunk: &[u8], out: &mut Vec<u8>) -> Result<(), TransportError> {
        let padding = Padding::FRAME
            .draw(&*self.random)
            .map_err(TransportError::Random)?;
        let plaintext_len = chunk.len() + padding + Self::LEN_FIELD;
        let frame_len = plaintext_len + TAG_LEN;
        let at = out.len();
        out.resize(at + Self::LEN_FIELD + frame_len, 0);
        let (len, frame) = out[at..].split_at_mut(Self::LEN_FIELD);
        len.copy_from_slice(&self.sending.apply(Self::len_field(frame_len)));
        let (plaintext, tag) = frame.split_at_mut(plaintext_len);
        plaintext[..chunk.len()].copy_from_slice(chunk);
        plaintext[plaintext_len - Self::LEN_FIELD..].copy_from_slice(&Self::len_field(chunk.len()));
        tag.copy_from_slice(&self.outgoing.seal(plaintext)?);
        self.outgoing.rekey();
        Ok(())
    }

    fn open_frames(&mut self, data: &mut Vec<u8>) -> Result<(), TransportError> {
        loop {
            let frame = if let Some(frame) = self.frame {
                frame
            } else {
                let Some(masked) = self.inbound[self.start..].first_chunk::<{ Self::LEN_FIELD }>()
                else {
                    return Ok(());
                };
                let frame = usize::from(u16::from_be_bytes(self.receiving.apply(*masked)));
                if frame < TAG_LEN + Self::LEN_FIELD {
                    return Err(TransportError::Malformed);
                }
                self.start += Self::LEN_FIELD;
                self.frame = Some(frame);
                frame
            };
            let Some(sealed) = self.inbound.get(self.start..self.start + frame) else {
                return Ok(());
            };
            let (ciphertext, tag) = sealed
                .split_last_chunk::<TAG_LEN>()
                .expect("a frame is longer than its tag");
            let at = data.len();
            data.extend_from_slice(ciphertext);
            let data_len = self
                .incoming
                .open(&mut data[at..], tag)
                .and_then(|()| Self::data_len(&data[at..]));
            let Ok(data_len) = data_len else {
                data.truncate(at);
                return data_len.map(drop);
            };
            self.incoming.rekey();
            self.start += frame;
            self.frame = None;
            data.truncate(at + data_len);
        }
    }

    /// Returns the length of the data at the front of a frame's `plaintext`,
    /// which its last two bytes give.
    fn data_len(plaintext: &[u8]) -> Result<usize, TransportError> {
        let (rest, len) = plaintext
            .split_last_chunk::<{ Self::LEN_FIELD }>()
            .expect("a frame's plaintext holds its length field");
        let len = usize::from(u16::from_be_bytes(*len));
        if len > rest.len() {
            return Err(TransportError::Malformed);
        }
        Ok(len)
    }

    /// Encodes the length of part of a frame, which is never longer than a
    /// Noise message.
    fn len_field(len: usize) -> [u8; Self::LEN_FIELD] {
        u16::try_from(len)
            .expect("a frame is at most 65535 bytes")
            .to_be_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OsRandom;

    fn key(byte: u8) -> Zeroizing<[u8; CipherState::KEY_LEN]> {
        Zeroizing::new([byte; CipherState::KEY_LEN])
    }

    /// Returns a client's and a server's transport sharing their keys.
    fn pair() -> (Transport, Transport) {
        let (hash, seed) = ([3; HASH_LEN], [4; Transport::MASK_SEED_LEN]);
        let client = Split {
            send: key(1),
            receive: key(2),
        };
        let server = Split {
            send: key(2),
            receive: key(1),
        };
        (
            Transport::new(&client, &hash, &seed, true, Rc::new(OsRandom)),
            Transport::new(&server, &hash, &seed, false, Rc::new(OsRandom)),
        )
    }

    #[test]
    fn a_transport_out_of_nonces_refuses_to_seal_and_fails() {
        let (mut client, _) = pair();
        client.outgoing = CipherState::at(&key(1), u64::MAX);
        let mut out = vec![9];
        assert!(matches!(
            client.seal(b"data", &mut out),
            Err(TransportError::NonceExhausted)
        ));
        assert_eq!(out, [9]);
        assert!(matches!(
            client.seal(b"data", &mut out),
            Err(TransportError::Poisoned)
        ));
    }

    #[test]
    fn a_transport_out_of_nonces_refuses_to_open_and_fails() {
        let (mut client, mut server) = pair();
        let mut frames = Vec::new();
        client.seal(b"data", &mut frames).unwrap();
        server.incoming = CipherState::at(&key(1), u64::MAX);
        server.push(&frames);
        let mut data = Vec::new();
        assert!(matches!(
            server.open(&mut data),
            Err(TransportError::NonceExhausted)
        ));
        assert_eq!(data, b"");
        assert!(matches!(
            server.open(&mut data),
            Err(TransportError::Poisoned)
        ));
    }

    #[test]
    fn an_authentic_frame_claiming_more_data_than_it_holds_is_malformed() {
        let (mut client, mut server) = pair();
        let mut plaintext = *b"data\x00\x05";
        let mut frame = client
            .sending
            .apply(Transport::len_field(plaintext.len() + TAG_LEN))
            .to_vec();
        let tag = client.outgoing.seal(&mut plaintext).unwrap();
        frame.extend_from_slice(&plaintext);
        frame.extend_from_slice(&tag);
        server.push(&frame);
        let mut data = b"before".to_vec();
        assert!(matches!(
            server.open(&mut data),
            Err(TransportError::Malformed)
        ));
        assert_eq!(data, b"before");
        assert!(matches!(
            server.open(&mut data),
            Err(TransportError::Poisoned)
        ));
    }

    #[test]
    fn a_failed_open_keeps_no_byte_of_the_frame_that_failed() {
        let (mut client, mut server) = pair();
        let mut frames = Vec::new();
        client.seal(b"first", &mut frames).unwrap();
        let mut second = Vec::new();
        client.seal(b"second", &mut second).unwrap();
        second[Transport::LEN_FIELD] ^= 1;
        frames.extend_from_slice(&second);
        server.push(&frames);
        let mut data = Vec::new();
        assert!(matches!(
            server.open(&mut data),
            Err(TransportError::Decrypt)
        ));
        assert_eq!(data, b"first");
    }
}
