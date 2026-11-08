use blake3::{Hasher, OutputReader};
use snow::{HandshakeState, TransportState};
use zeroize::Zeroizing;

use super::{MAX_NOISE_MESSAGE, TAG_LEN, random_below};

const LEN_FIELD: usize = 2;
const PADDING_CHOICES: u32 = 64;
/// Most data one frame carries, with its length and the most padding.
pub const MAX_FRAME_DATA: usize =
    MAX_NOISE_MESSAGE - TAG_LEN - LEN_FIELD - (PADDING_CHOICES as usize - 1);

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
}

/// One direction's mask stream: two bytes for each frame's length.
struct Masks(OutputReader);

impl Masks {
    fn new(direction: &str, handshake_hash: &[u8]) -> Self {
        let context = format!("taipe frame length v1 {direction}");
        Self(
            Hasher::new_derive_key(&context)
                .update(handshake_hash)
                .finalize_xof(),
        )
    }

    fn apply(&mut self, len: [u8; LEN_FIELD]) -> [u8; LEN_FIELD] {
        let mut mask = [0; LEN_FIELD];
        self.0.fill(&mut mask);
        [len[0] ^ mask[0], len[1] ^ mask[1]]
    }
}

/// Both ends of an established Noise session: data sealed into frames whose
/// lengths are masked and whose plaintext carries padding.
pub struct Transport {
    noise: TransportState,
    sending: Masks,
    receiving: Masks,
    inbound: Vec<u8>,
    start: usize,
    /// The unmasked length of the frame at `start`, once read.
    frame: Option<usize>,
    plaintext: Zeroizing<Vec<u8>>,
}

impl Transport {
    pub(super) fn new(handshake: HandshakeState, initiator: bool) -> Result<Self, snow::Error> {
        let hash = handshake.get_handshake_hash().to_vec();
        let (sending, receiving) = if initiator {
            ("client", "server")
        } else {
            ("server", "client")
        };
        Ok(Self {
            noise: handshake.into_transport_mode()?,
            sending: Masks::new(sending, &hash),
            receiving: Masks::new(receiving, &hash),
            inbound: Vec::new(),
            start: 0,
            frame: None,
            plaintext: Zeroizing::new(vec![0; MAX_NOISE_MESSAGE]),
        })
    }

    /// Appends `data`, sealed into frames, to `out`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if randomness or encryption fails.
    pub fn seal(&mut self, data: &[u8], out: &mut Vec<u8>) -> Result<(), TransportError> {
        for chunk in data.chunks(MAX_FRAME_DATA) {
            let padding = random_below(PADDING_CHOICES).map_err(TransportError::Random)?;
            let plaintext_len = LEN_FIELD + chunk.len() + padding;
            self.plaintext[..LEN_FIELD].copy_from_slice(&Self::len_field(chunk.len()));
            self.plaintext[LEN_FIELD..LEN_FIELD + chunk.len()].copy_from_slice(chunk);
            self.plaintext[LEN_FIELD + chunk.len()..plaintext_len].fill(0);
            let frame_len = plaintext_len + TAG_LEN;
            let masked = self.sending.apply(Self::len_field(frame_len));
            let at = out.len();
            out.extend_from_slice(&masked);
            out.resize(at + LEN_FIELD + frame_len, 0);
            self.noise
                .write_message(&self.plaintext[..plaintext_len], &mut out[at + LEN_FIELD..])?;
        }
        Ok(())
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if self.start > 0 && self.start >= self.inbound.len() / 2 {
            self.inbound.drain(..self.start);
            self.start = 0;
        }
        self.inbound.extend_from_slice(bytes);
    }

    /// Opens every frame that has arrived whole, appending its data to
    /// `data`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if a frame is malformed or fails to
    /// decrypt; the session is then of no further use.
    pub fn open(&mut self, data: &mut Vec<u8>) -> Result<(), TransportError> {
        loop {
            let frame = if let Some(frame) = self.frame {
                frame
            } else {
                let Some(masked) = self.inbound[self.start..].first_chunk::<LEN_FIELD>() else {
                    return Ok(());
                };
                let frame = usize::from(u16::from_be_bytes(self.receiving.apply(*masked)));
                if frame < TAG_LEN + LEN_FIELD {
                    return Err(TransportError::Malformed);
                }
                self.start += LEN_FIELD;
                self.frame = Some(frame);
                frame
            };
            let Some(sealed) = self.inbound.get(self.start..self.start + frame) else {
                return Ok(());
            };
            let len = self.noise.read_message(sealed, &mut self.plaintext)?;
            self.start += frame;
            self.frame = None;
            let (data_len, rest) = self.plaintext[..len]
                .split_first_chunk::<LEN_FIELD>()
                .ok_or(TransportError::Malformed)?;
            let chunk = rest
                .get(..usize::from(u16::from_be_bytes(*data_len)))
                .ok_or(TransportError::Malformed)?;
            data.extend_from_slice(chunk);
        }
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

    /// Encodes the length of part of a frame, which is never longer than a
    /// Noise message.
    fn len_field(len: usize) -> [u8; LEN_FIELD] {
        u16::try_from(len)
            .expect("a frame is at most 65535 bytes")
            .to_be_bytes()
    }
}
