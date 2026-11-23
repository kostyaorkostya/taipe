use std::sync::LazyLock;

use crate::writer::Writer;

static HEADER_KEY: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe backup chunk header v1", b""));
static DATA_KEY: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe backup chunk data v1", b""));

/// How a chunk's data is stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Codec {
    None,
    Zstd,
}

impl Codec {
    fn number(self) -> u32 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
        }
    }

    fn from_number(number: u32) -> Option<Self> {
        match number {
            0 => Some(Self::None),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }
}

/// What a chunk's header says of its data.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Header {
    pub codec: Codec,
    pub records: u32,
    pub data_len: u64,
    pub decoded_len: u64,
    pub data_digest: [u8; 32],
}

/// Why a chunk does not check.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum ChunkError {
    #[error("no chunk starts here")]
    Magic,
    #[error("the chunk's header does not match its digest")]
    HeaderDigest,
    #[error("the chunk's codec {0} is unknown")]
    Codec(u32),
    #[error("the chunk holds {0} bytes, more than a chunk may")]
    TooLarge(u64),
    #[error("the chunk's data does not match its digest")]
    DataDigest,
    #[error("the chunk's data does not decode: {0}")]
    Decode(String),
}

impl Header {
    /// Bytes of a chunk's header.
    pub const LEN: usize = 96;
    pub const MAGIC: [u8; 8] = [0x8a, 0x74, 0x61, 0x69, 0x70, 0x65, 0x0d, 0x0a];
    /// Most data, stored or decoded, that a chunk may hold: records short of
    /// [`Writer::CHUNK_BYTES`] and the one that passed them.
    pub const MAX_LEN: u64 = Writer::CHUNK_BYTES as u64 + Writer::MAX_RECORD;

    /// Returns the header of `data`, stored with `codec`, which decodes to
    /// `decoded_len` bytes of `records` records.
    pub fn of(codec: Codec, records: u32, data: &[u8], decoded_len: u64) -> Self {
        Self {
            codec,
            records,
            data_len: data.len() as u64,
            decoded_len,
            data_digest: Self::data_digest(data),
        }
    }

    #[must_use]
    pub fn data_digest(data: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&DATA_KEY, data).as_bytes()
    }

    #[must_use]
    pub fn encode(&self) -> [u8; Self::LEN] {
        let mut header = [0; Self::LEN];
        header[..8].copy_from_slice(&Self::MAGIC);
        header[40..44].copy_from_slice(&self.codec.number().to_le_bytes());
        header[44..48].copy_from_slice(&self.records.to_le_bytes());
        header[48..56].copy_from_slice(&self.data_len.to_le_bytes());
        header[56..64].copy_from_slice(&self.decoded_len.to_le_bytes());
        header[64..96].copy_from_slice(&self.data_digest);
        let digest = blake3::keyed_hash(&HEADER_KEY, &header[40..]);
        header[8..40].copy_from_slice(digest.as_bytes());
        header
    }

    /// Reads the header at the start of `bytes`.
    ///
    /// # Errors
    ///
    /// Returns the [`ChunkError`] of a header that does not check, or of a
    /// chunk larger than [`Self::MAX_LEN`].
    pub fn decode(bytes: &[u8; Self::LEN]) -> Result<Self, ChunkError> {
        if bytes[..8] != Self::MAGIC {
            return Err(ChunkError::Magic);
        }
        if blake3::keyed_hash(&HEADER_KEY, &bytes[40..]).as_bytes() != &bytes[8..40] {
            return Err(ChunkError::HeaderDigest);
        }
        let u32_at = |at: usize| u32::from_le_bytes(Self::array(bytes, at));
        let u64_at = |at: usize| u64::from_le_bytes(Self::array(bytes, at));
        let codec = u32_at(40);
        let header = Self {
            codec: Codec::from_number(codec).ok_or(ChunkError::Codec(codec))?,
            records: u32_at(44),
            data_len: u64_at(48),
            decoded_len: u64_at(56),
            data_digest: Self::array(bytes, 64),
        };
        for len in [header.data_len, header.decoded_len] {
            if len > Self::MAX_LEN {
                return Err(ChunkError::TooLarge(len));
            }
        }
        Ok(header)
    }

    fn array<const N: usize>(bytes: &[u8; Self::LEN], at: usize) -> [u8; N] {
        let mut array = [0; N];
        array.copy_from_slice(&bytes[at..at + N]);
        array
    }

    /// Checks `data` against the header's digest.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkError::DataDigest`] if it does not match.
    pub fn check(&self, data: &[u8]) -> Result<(), ChunkError> {
        if Self::data_digest(data) == self.data_digest {
            Ok(())
        } else {
            Err(ChunkError::DataDigest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_header_naming_an_unknown_codec_is_refused() {
        let mut header = Header::of(Codec::None, 1, b"x", 1).encode();
        header[40..44].copy_from_slice(&7u32.to_le_bytes());
        let digest = blake3::keyed_hash(&HEADER_KEY, &header[40..]);
        header[8..40].copy_from_slice(digest.as_bytes());
        assert_eq!(Header::decode(&header), Err(ChunkError::Codec(7)));
    }

    #[test]
    fn a_chunk_of_two_gibibytes_is_the_largest_admitted() {
        let largest = Header {
            codec: Codec::None,
            records: 1,
            data_len: Header::MAX_LEN,
            decoded_len: Header::MAX_LEN,
            data_digest: [0; 32],
        };
        assert_eq!(Header::decode(&largest.encode()), Ok(largest));
        let larger = Header {
            decoded_len: Header::MAX_LEN + 1,
            ..largest
        };
        assert_eq!(
            Header::decode(&larger.encode()),
            Err(ChunkError::TooLarge(Header::MAX_LEN + 1))
        );
    }
}
