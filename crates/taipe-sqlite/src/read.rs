use std::cell::RefCell;
use std::ffi::OsString;
use std::ops::Range;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;

use rusqlite::types::Type;
use rusqlite::{Connection, Row, named_params};
use taipe_core::log::{Digest, Entry, Harness, IdentityId, Lsn, StorageError, StreamId};

use crate::codec::{Codec, Decoder};

/// The [`LogRead`](taipe_core::log::LogRead) queries, shared by every
/// connection that reads a topic's log.
pub struct Reads {
    decoder: RefCell<Decoder>,
}

impl Reads {
    pub fn new() -> Result<Self, StorageError> {
        Ok(Self {
            decoder: RefCell::new(Decoder::new().map_err(StorageError::new)?),
        })
    }

    pub fn read(
        &self,
        conn: &Connection,
        from: Lsn,
        limit: usize,
    ) -> Result<Vec<Entry>, StorageError> {
        let Ok(from) = i64::try_from(from.0) else {
            return Ok(Vec::new());
        };
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        conn.prepare_cached(
            "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
                    e.digest, e.codec, e.bytes, e.len,
                    coalesce(e.stored_digest, e.digest)
             FROM entries e
             JOIN streams s ON s.id = e.stream
             JOIN harnesses h ON h.id = e.harness
             WHERE e.lsn >= :from
             ORDER BY e.lsn
             LIMIT :limit",
        )
        .and_then(|mut stmt| {
            stmt.query_map(named_params! { ":from": from, ":limit": limit }, |row| {
                entry(row, &mut decoder)
            })?
            .collect()
        })
        .map_err(StorageError::new)
    }

    pub fn read_stream(
        &self,
        conn: &Connection,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        let clamp = |seq: u64| i64::try_from(seq).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        conn.prepare_cached(
            "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
                    e.digest, e.codec, e.bytes, e.len,
                    coalesce(e.stored_digest, e.digest)
             FROM streams s
             JOIN entries e ON e.stream = s.id
             JOIN harnesses h ON h.id = e.harness
             WHERE s.identity = :identity AND s.path = :path
               AND e.generation = :generation
               AND e.seq >= :start AND e.seq < :end
             ORDER BY e.seq",
        )
        .and_then(|mut stmt| {
            stmt.query_map(
                named_params! {
                    ":identity": stream.identity.0,
                    ":path": stream.path.as_os_str().as_bytes(),
                    ":generation": generation,
                    ":start": clamp(seqs.start),
                    ":end": clamp(seqs.end),
                },
                |row| entry(row, &mut decoder),
            )?
            .collect()
        })
        .map_err(StorageError::new)
    }
}

fn entry(row: &Row<'_>, decoder: &mut Decoder) -> rusqlite::Result<Entry> {
    let id: i64 = row.get(8)?;
    let codec = Codec::from_id(id).ok_or(rusqlite::Error::IntegralValueOutOfRange(8, id))?;
    let bytes = decoder
        .decode(codec, row.get_ref(9)?.as_blob()?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(9, Type::Blob, Box::new(error))
        })?;
    Ok(Entry {
        lsn: Lsn(row.get(0)?),
        stream: StreamId {
            identity: IdentityId(row.get(1)?),
            path: PathBuf::from(OsString::from_vec(row.get(2)?)),
        },
        harness: Harness(row.get(3)?),
        generation: row.get(4)?,
        seq: row.get(5)?,
        offset: row.get(6)?,
        len: row.get(10)?,
        digest: Digest::from_bytes(row.get(7)?),
        bytes,
        stored_digest: Digest::from_bytes(row.get(11)?),
    })
}
