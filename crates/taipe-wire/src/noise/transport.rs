use blake3::{Hasher, OutputReader};
use snow::{HandshakeState, TransportState};

use super::{MAX_NOISE_MESSAGE, Padding, TAG_LEN};

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error(transparent)]
    Noise(#[from] snow::Error),
    #[error("cannot draw random padding: {0}")]
    Random(getrandom::Error),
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

/// Both ends of an established Noise session: data sealed into frames whose
/// lengths are masked and whose plaintext carries padding, with the keys
/// ratcheted after every frame.
///
/// Any error poisons it, as the masks and nonces of the two ends no longer
/// agree; every later call fails with [`TransportError::Poisoned`].
pub struct Transport {
    noise: TransportState,
    sending: Masks,
    receiving: Masks,
    inbound: Vec<u8>,
    start: usize,
    /// The unmasked length of the frame at `start`, once read.
    frame: Option<usize>,
    poisoned: bool,
}

impl Transport {
    const LEN_FIELD: usize = 2;
    /// Length of the seed the server sends in message 2 for the frames'
    /// length masks.
    pub(super) const MASK_SEED_LEN: usize = 32;
    /// Most data one frame carries, with its length and the most padding.
    pub const MAX_FRAME_DATA: usize =
        MAX_NOISE_MESSAGE - TAG_LEN - Self::LEN_FIELD - Padding::FRAME.max();

    pub(super) fn new(
        handshake: HandshakeState,
        initiator: bool,
        seed: &[u8; Transport::MASK_SEED_LEN],
    ) -> Result<Self, snow::Error> {
        let client = Masks::new(
            "taipe frame length v1 client",
            seed,
            handshake.get_handshake_hash(),
        );
        let server = Masks::new(
            "taipe frame length v1 server",
            seed,
            handshake.get_handshake_hash(),
        );
        let (sending, receiving) = if initiator {
            (client, server)
        } else {
            (server, client)
        };
        Ok(Self {
            noise: handshake.into_transport_mode()?,
            sending,
            receiving,
            inbound: Vec::new(),
            start: 0,
            frame: None,
            poisoned: false,
        })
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
    /// decrypt, or the session failed earlier.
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

    /// Appends one frame of `chunk` to `out`, its plaintext staged in `out`'s
    /// own tail: data, padding, then the data's length.
    fn seal_frame(&mut self, chunk: &[u8], out: &mut Vec<u8>) -> Result<(), TransportError> {
        let padding = Padding::FRAME.draw().map_err(TransportError::Random)?;
        let plaintext_len = chunk.len() + padding + Self::LEN_FIELD;
        let frame_len = plaintext_len + TAG_LEN;
        let at = out.len();
        let staged = at + Self::LEN_FIELD + frame_len;
        out.resize(staged + plaintext_len, 0);
        let (frame, plaintext) = out.split_at_mut(staged);
        plaintext[..chunk.len()].copy_from_slice(chunk);
        plaintext[plaintext_len - Self::LEN_FIELD..].copy_from_slice(&Self::len_field(chunk.len()));
        frame[at..at + Self::LEN_FIELD]
            .copy_from_slice(&self.sending.apply(Self::len_field(frame_len)));
        self.noise
            .write_message(plaintext, &mut frame[at + Self::LEN_FIELD..])?;
        self.noise.rekey_outgoing();
        out.truncate(staged);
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
            let at = data.len();
            data.resize(at + frame - TAG_LEN, 0);
            let data_len = self
                .noise
                .read_message(sealed, &mut data[at..])
                .map_err(TransportError::from)
                .and_then(|len| Self::data_len(&data[at..at + len]));
            let Ok(data_len) = data_len else {
                data.truncate(at);
                return data_len.map(drop);
            };
            self.noise.rekey_incoming();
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
            .ok_or(TransportError::Malformed)?;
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
