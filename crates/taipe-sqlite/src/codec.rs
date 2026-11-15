use std::borrow::Cow;
use std::io;

use bytes::Bytes;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use zstd::bulk::{Compressor, Decompressor};
use zstd::zstd_safe::CParameter;

const LEVEL: i32 = 3;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Codec {
    Raw,
    Zstd,
}

impl ToSql for Codec {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(match self {
            Self::Raw => 0,
            Self::Zstd => 1,
        }))
    }
}

impl FromSql for Codec {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_i64()? {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Zstd),
            id => Err(FromSqlError::OutOfRange(id)),
        }
    }
}

pub struct Encoder(Compressor<'static>);

impl Encoder {
    pub fn new() -> io::Result<Self> {
        let mut compressor = Compressor::new(LEVEL)?;
        compressor.set_parameter(CParameter::ContentSizeFlag(false))?;
        compressor.set_parameter(CParameter::DictIdFlag(false))?;
        Ok(Self(compressor))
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

    /// Decodes `stored` into at most `len` bytes, the length of the line it
    /// was stored for.
    pub fn decode(&mut self, codec: Codec, stored: &[u8], len: u64) -> io::Result<Bytes> {
        match codec {
            Codec::Raw => Ok(Bytes::copy_from_slice(stored)),
            Codec::Zstd => {
                let len = usize::try_from(len)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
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
            if codec == Codec::Zstd {
                assert!(matches!(
                    zstd::zstd_safe::get_frame_content_size(&stored),
                    Ok(None)
                ));
            }
            assert_eq!(
                decoder.decode(codec, &stored, line.len() as u64).unwrap(),
                line
            );
        }
    }
}
