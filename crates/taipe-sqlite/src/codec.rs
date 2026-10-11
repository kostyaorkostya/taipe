use std::borrow::Cow;
use std::io;

use bytes::Bytes;
use zstd::bulk::{Compressor, Decompressor};

const LEVEL: i32 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Codec {
    Raw,
    Zstd,
}

impl Codec {
    pub fn id(self) -> i64 {
        match self {
            Self::Raw => 0,
            Self::Zstd => 1,
        }
    }

    pub fn from_id(id: i64) -> Option<Self> {
        match id {
            0 => Some(Self::Raw),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }
}

pub struct Encoder(Compressor<'static>);

impl Encoder {
    pub fn new() -> io::Result<Self> {
        Compressor::new(LEVEL).map(Self)
    }

    /// Returns the stored form of `line`: compressed, unless that is no
    /// smaller.
    pub fn encode<'a>(&mut self, line: &'a [u8]) -> io::Result<(Codec, Cow<'a, [u8]>)> {
        let compressed = self.0.compress(line)?;
        Ok(if compressed.len() < line.len() {
            (Codec::Zstd, Cow::Owned(compressed))
        } else {
            (Codec::Raw, Cow::Borrowed(line))
        })
    }
}

pub struct Decoder(Decompressor<'static>);

impl Decoder {
    pub fn new() -> io::Result<Self> {
        Decompressor::new().map(Self)
    }

    pub fn decode(&mut self, codec: Codec, stored: &[u8]) -> io::Result<Bytes> {
        match codec {
            Codec::Raw => Ok(Bytes::copy_from_slice(stored)),
            Codec::Zstd => {
                let len = Decompressor::upper_bound(stored).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "zstd frame without a size")
                })?;
                self.0.decompress(stored, len).map(Bytes::from)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_falls_back_to_raw() {
        let mut encoder = Encoder::new().unwrap();
        let mut decoder = Decoder::new().unwrap();
        let repetitive = br#"{"type":"user","cwd":"/home/a"}"#.repeat(64);
        for line in [&repetitive[..], b"x\n", b""] {
            let (codec, stored) = encoder.encode(line).unwrap();
            let expected = if line.len() > 100 {
                Codec::Zstd
            } else {
                Codec::Raw
            };
            assert_eq!(codec, expected);
            assert_eq!(decoder.decode(codec, &stored).unwrap(), line);
        }
    }
}
