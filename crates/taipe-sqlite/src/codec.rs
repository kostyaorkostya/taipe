use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::io;

use bytes::Bytes;
use rusqlite::types::{FromSql, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use zstd::bulk::{Compressor, Decompressor};
use zstd::zstd_safe::CParameter;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Codec {
    Raw,
    Zstd(Option<DictionaryId>),
}

impl Codec {
    pub const RAW: i64 = 0;
    pub const ZSTD: i64 = 1;

    pub fn dictionary(self) -> Option<DictionaryId> {
        match self {
            Self::Raw => None,
            Self::Zstd(dictionary) => dictionary,
        }
    }
}

impl ToSql for Codec {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(match self {
            Self::Raw => Self::RAW,
            Self::Zstd(_) => Self::ZSTD,
        }))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct DictionaryId(pub u64);

impl ToSql for DictionaryId {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        self.0.to_sql()
    }
}

impl FromSql for DictionaryId {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        u64::column_result(value).map(Self)
    }
}

pub struct Encoded<'a> {
    pub codec: Codec,
    pub bytes: Cow<'a, [u8]>,
}

pub struct Encoder {
    compressor: Compressor<'static>,
    dictionary: Option<DictionaryId>,
}

impl Encoder {
    const LEVEL: i32 = 3;

    pub fn new() -> io::Result<Self> {
        let mut compressor = Compressor::new(Self::LEVEL)?;
        compressor.set_parameter(CParameter::ContentSizeFlag(true))?;
        compressor.set_parameter(CParameter::DictIdFlag(false))?;
        Ok(Self {
            compressor,
            dictionary: None,
        })
    }

    /// Returns an encoder whose frames also carry a checksum of their
    /// content, which decoding verifies.
    pub fn checksummed() -> io::Result<Self> {
        let mut encoder = Self::new()?;
        encoder
            .compressor
            .set_parameter(CParameter::ChecksumFlag(true))?;
        Ok(encoder)
    }

    pub fn set_dictionary(&mut self, id: DictionaryId, dictionary: &[u8]) -> io::Result<()> {
        self.dictionary = None;
        self.compressor.set_dictionary(Self::LEVEL, dictionary)?;
        self.dictionary = Some(id);
        Ok(())
    }

    pub fn clear_dictionary(&mut self) -> io::Result<()> {
        self.dictionary = None;
        self.compressor.set_dictionary(Self::LEVEL, &[])
    }

    /// Returns the stored form of `line`: compressed, unless that is no
    /// smaller.
    pub fn encode<'a>(&mut self, line: &'a [u8]) -> io::Result<Encoded<'a>> {
        let compressed = self.compressor.compress(line)?;
        Ok(if compressed.len() < line.len() {
            Encoded {
                codec: Codec::Zstd(self.dictionary),
                bytes: Cow::Owned(compressed),
            }
        } else {
            Encoded {
                codec: Codec::Raw,
                bytes: Cow::Borrowed(line),
            }
        })
    }
}

pub struct Decoder {
    decompressor: Decompressor<'static>,
    loaded: Option<DictionaryId>,
}

impl Decoder {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            decompressor: Decompressor::new()?,
            loaded: None,
        })
    }

    /// Decodes `stored` into at most `len` bytes, the length of the line it
    /// was stored for.
    pub fn decode(
        &mut self,
        codec: Codec,
        stored: &[u8],
        len: u64,
        load: impl FnOnce(DictionaryId) -> io::Result<Vec<u8>>,
    ) -> io::Result<Bytes> {
        match codec {
            Codec::Raw => Ok(Bytes::copy_from_slice(stored)),
            Codec::Zstd(dictionary) => {
                let len = usize::try_from(len)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                if self.loaded != dictionary {
                    self.load(dictionary, load)?;
                }
                self.decompressor.decompress(stored, len).map(Bytes::from)
            }
        }
    }

    /// Frees the loaded dictionary before loading `dictionary`, so that one
    /// whose load fails leaves none rather than a stale one.
    fn load(
        &mut self,
        dictionary: Option<DictionaryId>,
        load: impl FnOnce(DictionaryId) -> io::Result<Vec<u8>>,
    ) -> io::Result<()> {
        self.decompressor.set_dictionary(&[])?;
        self.loaded = None;
        if let Some(id) = dictionary {
            self.decompressor.set_dictionary(&load(id)?)?;
            self.loaded = Some(id);
        }
        Ok(())
    }
}

/// Decodes zstd frames compressed with any of several dictionaries, keeping
/// each dictionary it loads until [`Self::clear`].
pub struct Decoders {
    plain: Decompressor<'static>,
    loaded: HashMap<DictionaryId, Decompressor<'static>>,
}

impl Decoders {
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            plain: Decompressor::new()?,
            loaded: HashMap::new(),
        })
    }

    /// Decodes `frame`, compressed with `dictionary`, into at most `len`
    /// bytes, calling `load` for a dictionary not loaded yet.
    pub fn decode(
        &mut self,
        dictionary: Option<DictionaryId>,
        frame: &[u8],
        len: u64,
        load: impl FnOnce(DictionaryId) -> io::Result<Vec<u8>>,
    ) -> io::Result<Vec<u8>> {
        let len = usize::try_from(len)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let decompressor = match dictionary {
            None => &mut self.plain,
            Some(id) => match self.loaded.entry(id) {
                Entry::Occupied(loaded) => loaded.into_mut(),
                Entry::Vacant(slot) => slot.insert(Decompressor::with_dictionary(&load(id)?)?),
            },
        };
        decompressor.decompress(frame, len)
    }

    pub fn clear(&mut self) {
        self.loaded.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    const LINE: &[u8] = br#"{"type":"user","cwd":"/home/a","message":"hello"}"#;

    fn no_dictionary(id: DictionaryId) -> io::Result<Vec<u8>> {
        panic!("loaded {id:?}")
    }

    #[test]
    fn round_trips_and_falls_back_to_raw() {
        let mut encoder = Encoder::new().unwrap();
        let mut decoder = Decoder::new().unwrap();
        let repetitive = br#"{"type":"user","cwd":"/home/a"}"#.repeat(64);
        for line in [&repetitive[..], b"x\n", b""] {
            let written = encoder.encode(line).unwrap();
            let expected = if line.len() > 100 {
                Codec::Zstd(None)
            } else {
                Codec::Raw
            };
            assert_eq!(written.codec, expected);
            if written.codec != Codec::Raw {
                assert_eq!(
                    zstd::zstd_safe::get_frame_content_size(&written.bytes).ok(),
                    Some(Some(line.len() as u64))
                );
            }
            let read = decoder
                .decode(
                    written.codec,
                    &written.bytes,
                    line.len() as u64,
                    no_dictionary,
                )
                .unwrap();
            assert_eq!(read, line);
        }
    }

    #[test]
    fn a_dictionary_shrinks_a_line_it_shares_text_with() {
        let mut encoder = Encoder::new().unwrap();
        let plain = encoder.encode(LINE).unwrap().bytes.len();
        encoder
            .set_dictionary(DictionaryId(1), &LINE.repeat(4))
            .unwrap();
        let written = encoder.encode(LINE).unwrap();
        assert_eq!(written.codec, Codec::Zstd(Some(DictionaryId(1))));
        assert!(written.bytes.len() < plain / 2, "{plain}");
        assert_eq!(
            zstd::zstd_safe::get_dict_id_from_frame(&written.bytes),
            None
        );
    }

    #[test]
    fn the_decoder_loads_a_dictionary_only_when_lines_switch_to_it() {
        let dictionaries = [LINE.repeat(4), [b"[1]".as_slice(), LINE].concat().repeat(4)];
        let mut stored = Vec::new();
        let mut encoder = Encoder::new().unwrap();
        let line = LINE.repeat(3);
        stored.push(encoder.encode(&line).unwrap());
        for (id, dictionary) in (1..).zip(&dictionaries) {
            encoder
                .set_dictionary(DictionaryId(id), dictionary)
                .unwrap();
            for _ in 0..2 {
                stored.push(encoder.encode(&line).unwrap());
            }
        }

        let loads = Cell::new(0);
        let mut decoder = Decoder::new().unwrap();
        for written in stored.iter().chain(stored.first()) {
            let read = decoder
                .decode(written.codec, &written.bytes, line.len() as u64, |id| {
                    loads.set(loads.get() + 1);
                    Ok(dictionaries[usize::try_from(id.0 - 1).unwrap()].clone())
                })
                .unwrap();
            assert_eq!(read, line);
        }
        assert_eq!(loads.get(), 2);
    }

    #[test]
    fn a_frame_declaring_more_than_the_capacity_fails_to_decode() {
        let line = LINE.repeat(3);
        let written = Encoder::new().unwrap().encode(&line).unwrap();
        assert_eq!(written.codec, Codec::Zstd(None));
        let len = line.len() as u64;
        let mut decoder = Decoder::new().unwrap();
        assert!(
            decoder
                .decode(written.codec, &written.bytes, len - 1, no_dictionary)
                .is_err()
        );
        let read = decoder.decode(written.codec, &written.bytes, len, no_dictionary);
        assert_eq!(read.unwrap(), line);
    }

    #[test]
    fn decoders_load_each_dictionary_once_until_cleared() {
        let dictionaries = [LINE.repeat(4), [b"[1]".as_slice(), LINE].concat().repeat(4)];
        let line = LINE.repeat(3);
        let mut encoder = Encoder::new().unwrap();
        let mut stored = vec![encoder.encode(&line).unwrap()];
        for (id, dictionary) in (1..).zip(&dictionaries) {
            encoder
                .set_dictionary(DictionaryId(id), dictionary)
                .unwrap();
            stored.push(encoder.encode(&line).unwrap());
        }
        encoder.clear_dictionary().unwrap();
        let plain = encoder.encode(&line).unwrap();
        assert_eq!(plain.codec, Codec::Zstd(None));

        let loads = Cell::new(0);
        let load = |id: DictionaryId| {
            loads.set(loads.get() + 1);
            Ok(dictionaries[usize::try_from(id.0 - 1).unwrap()].clone())
        };
        let mut decoders = Decoders::new().unwrap();
        let len = line.len() as u64;
        for _ in 0..2 {
            for written in stored.iter().rev().chain(&stored).chain([&plain]) {
                let read = decoders
                    .decode(written.codec.dictionary(), &written.bytes, len, load)
                    .unwrap();
                assert_eq!(read, line);
            }
        }
        assert_eq!(loads.get(), 2);
        decoders.clear();
        decoders
            .decode(stored[1].codec.dictionary(), &stored[1].bytes, len, load)
            .unwrap();
        assert_eq!(loads.get(), 3);
        let failed = decoders.decode(stored[2].codec.dictionary(), &stored[2].bytes, len, |_| {
            Err(io::Error::other("gone"))
        });
        assert!(failed.is_err());
        decoders
            .decode(stored[2].codec.dictionary(), &stored[2].bytes, len, load)
            .unwrap();
        assert_eq!(loads.get(), 4, "a failed load keeps nothing");
    }

    #[test]
    fn a_failed_load_leaves_no_dictionary_loaded() {
        let mut encoder = Encoder::new().unwrap();
        let line = LINE.repeat(3);
        encoder
            .set_dictionary(DictionaryId(1), &LINE.repeat(4))
            .unwrap();
        let with = encoder.encode(&line).unwrap();

        let loads = Cell::new(0);
        let load = |_| {
            loads.set(loads.get() + 1);
            Ok(LINE.repeat(4))
        };
        let mut decoder = Decoder::new().unwrap();
        let len = line.len() as u64;
        decoder.decode(with.codec, &with.bytes, len, load).unwrap();
        let other = Codec::Zstd(Some(DictionaryId(2)));
        let failed = decoder.decode(other, &with.bytes, len, |_| Err(io::Error::other("gone")));
        assert!(failed.is_err());
        assert_eq!(
            decoder.decode(with.codec, &with.bytes, len, load).unwrap(),
            line
        );
        assert_eq!(loads.get(), 2, "the first dictionary was loaded again");
    }
}
