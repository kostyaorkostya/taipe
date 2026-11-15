use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};

use rusqlite::Row;
use taipe_core::log::{Digest, Head, IdentityId, StreamId};

use crate::codec::Codec;

/// Clamps `n` into SQLite's integer range, for use as a bound only: stored
/// values never exceed `i64::MAX`.
pub fn bound(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}

/// The bytes a stream's path is stored as.
pub fn path_bytes(stream: &StreamId) -> &[u8] {
    stream.path.as_os_str().as_bytes()
}

/// Reads log values out of a row by column name.
pub trait RowExt {
    fn digest(&self, column: &str) -> rusqlite::Result<Digest>;

    /// Reads a stream from the `identity` and `path` columns.
    fn stream(&self) -> rusqlite::Result<StreamId>;

    /// Reads a head from the `generation`, `end`, `seq` and `chain` columns.
    fn head(&self) -> rusqlite::Result<Head>;

    /// Reads an entry's codec from the `codec` and `dictionary` columns.
    fn codec(&self) -> rusqlite::Result<Codec>;
}

impl RowExt for Row<'_> {
    fn digest(&self, column: &str) -> rusqlite::Result<Digest> {
        self.get(column).map(Digest::from_bytes)
    }

    fn stream(&self) -> rusqlite::Result<StreamId> {
        Ok(StreamId::new(
            IdentityId(self.get("identity")?),
            OsString::from_vec(self.get("path")?),
        ))
    }

    fn head(&self) -> rusqlite::Result<Head> {
        Ok(Head {
            generation: self.get("generation")?,
            end: self.get("end")?,
            seq: self.get("seq")?,
            chain: self.digest("chain")?,
        })
    }

    fn codec(&self) -> rusqlite::Result<Codec> {
        match self.get::<_, i64>("codec")? {
            Codec::RAW => Ok(Codec::Raw),
            Codec::ZSTD => Ok(Codec::Zstd(self.get("dictionary")?)),
            id => Err(rusqlite::Error::IntegralValueOutOfRange(
                self.as_ref().column_index("codec")?,
                id,
            )),
        }
    }
}
