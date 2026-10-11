use std::cell::RefCell;
use std::ffi::OsString;
use std::ops::Range;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use taipe_core::log::{
    Append, AppendError, Appended, Digest, Entry, Harness, Head, IdentityId, LogRead, LogWrite,
    Lsn, StorageError, StoredDigests, StreamId, Verdict, classify, verify,
};

use crate::codec::{Codec, Decoder, Encoder};
use crate::schema;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// [`LogWrite`] and [`LogRead`] over one topic's SQLite database.
pub struct SqliteLog {
    conn: Connection,
    encoder: Encoder,
    decoder: RefCell<Decoder>,
}

impl SqliteLog {
    /// Opens the topic database at `path`, creating it if needed.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be opened, is not in
    /// WAL mode afterwards, or has a newer schema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let conn = Connection::open(path).map_err(StorageError::new)?;
        let mode: String = conn
            .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
            .map_err(StorageError::new)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StorageError::new(format!(
                "journal_mode is {mode}, not wal"
            )));
        }
        Self::init(conn)
    }

    /// # Errors
    ///
    /// Returns [`StorageError`] if SQLite fails.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Self::init(Connection::open_in_memory().map_err(StorageError::new)?)
    }

    fn init(mut conn: Connection) -> Result<Self, StorageError> {
        conn.busy_timeout(BUSY_TIMEOUT).map_err(StorageError::new)?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(StorageError::new)?;
        conn.pragma_update(None, "foreign_keys", true)
            .map_err(StorageError::new)?;
        schema::migrate(&mut conn)?;
        Ok(Self {
            conn,
            encoder: Encoder::new().map_err(StorageError::new)?,
            decoder: RefCell::new(Decoder::new().map_err(StorageError::new)?),
        })
    }
}

impl LogWrite for SqliteLog {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        let Some(id) = stream_id(&self.conn, stream).map_err(StorageError::new)? else {
            return Ok(None);
        };
        current_head(&self.conn, id).map_err(StorageError::new)
    }

    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, AppendError> {
        let digests = verify(&append)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StorageError::new)?;
        let appended = decide_and_store(&tx, &mut self.encoder, stream, &append, &digests)?;
        tx.commit().map_err(StorageError::new)?;
        Ok(appended)
    }
}

impl LogRead for SqliteLog {
    fn read(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>, StorageError> {
        let Ok(from) = i64::try_from(from.0) else {
            return Ok(Vec::new());
        };
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        self.conn
            .prepare_cached(
                "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
                        e.digest, e.codec, e.bytes, e.len,
                        coalesce(e.stored_digest, e.digest)
                 FROM entries e
                 JOIN streams s ON s.id = e.stream
                 JOIN harnesses h ON h.id = e.harness
                 WHERE e.lsn >= ?1
                 ORDER BY e.lsn
                 LIMIT ?2",
            )
            .and_then(|mut stmt| {
                stmt.query_map(params![from, limit], |row| entry(row, &mut decoder))?
                    .collect()
            })
            .map_err(StorageError::new)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        let clamp = |seq: u64| i64::try_from(seq).unwrap_or(i64::MAX);
        let mut decoder = self.decoder.borrow_mut();
        self.conn
            .prepare_cached(
                "SELECT e.lsn, s.identity, s.path, h.name, e.generation, e.seq, e.offset,
                        e.digest, e.codec, e.bytes, e.len,
                        coalesce(e.stored_digest, e.digest)
                 FROM streams s
                 JOIN entries e ON e.stream = s.id
                 JOIN harnesses h ON h.id = e.harness
                 WHERE s.identity = ?1 AND s.path = ?2 AND e.generation = ?3
                   AND e.seq >= ?4 AND e.seq < ?5
                 ORDER BY e.seq",
            )
            .and_then(|mut stmt| {
                stmt.query_map(
                    params![
                        stream.identity.0,
                        stream.path.as_os_str().as_bytes(),
                        generation,
                        clamp(seqs.start),
                        clamp(seqs.end),
                    ],
                    |row| entry(row, &mut decoder),
                )?
                .collect()
            })
            .map_err(StorageError::new)
    }
}

fn decide_and_store(
    conn: &Connection,
    encoder: &mut Encoder,
    stream: &StreamId,
    append: &Append,
    digests: &[Digest],
) -> Result<Appended, StorageError> {
    let id = stream_id(conn, stream).map_err(StorageError::new)?;
    let head = match id {
        Some(id) => current_head(conn, id).map_err(StorageError::new)?,
        None => None,
    };
    let stored = CurrentGeneration {
        conn,
        stream: id,
        generation: head.map_or(0, |head| head.generation),
    };
    Ok(match classify(head, append, digests, &stored)? {
        Verdict::Commit { base } => {
            let id = match id {
                Some(id) => id,
                None => insert_stream(conn, stream).map_err(StorageError::new)?,
            };
            Appended::Committed(
                store(conn, encoder, id, base, append, digests).map_err(StorageError::new)?,
            )
        }
        Verdict::Duplicate(head) => Appended::Duplicate(head),
        Verdict::Conflict(head) => Appended::Conflict(head),
    })
}

fn store(
    conn: &Connection,
    encoder: &mut Encoder,
    stream: i64,
    base: Head,
    append: &Append,
    digests: &[Digest],
) -> rusqlite::Result<Head> {
    let harness = harness_id(conn, &append.harness)?;
    let mut end = base;
    for (line, &digest) in append.lines.iter().zip(digests) {
        end.push(line.len(), digest);
    }
    conn.prepare_cached(
        "INSERT INTO heads (stream, generation, end, seq, chain) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (stream, generation) DO UPDATE
         SET end = excluded.end, seq = excluded.seq, chain = excluded.chain",
    )?
    .execute(params![
        stream,
        end.generation,
        end.end,
        end.seq,
        end.chain.as_bytes()
    ])?;

    let mut insert = conn.prepare_cached(
        "INSERT INTO entries
             (stream, generation, seq, offset, harness, digest, codec, bytes, len, stored_digest)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
    )?;
    let mut head = base;
    for (line, &digest) in append.lines.iter().zip(digests) {
        let (codec, stored) = encoder
            .encode(line.stored())
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let stored_digest = line.stored_digest(digest);
        insert.execute(params![
            stream,
            head.generation,
            head.seq,
            head.end,
            harness,
            digest.as_bytes(),
            codec.id(),
            stored.as_ref(),
            line.len(),
            (stored_digest != digest).then_some(stored_digest.as_bytes()),
        ])?;
        head.push(line.len(), digest);
    }
    Ok(end)
}

fn stream_id(conn: &Connection, stream: &StreamId) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached("SELECT id FROM streams WHERE identity = ?1 AND path = ?2")?
        .query_row(
            params![stream.identity.0, stream.path.as_os_str().as_bytes()],
            |row| row.get(0),
        )
        .optional()
}

fn insert_stream(conn: &Connection, stream: &StreamId) -> rusqlite::Result<i64> {
    conn.prepare_cached("INSERT INTO streams (identity, path) VALUES (?1, ?2)")?
        .insert(params![
            stream.identity.0,
            stream.path.as_os_str().as_bytes()
        ])
}

fn harness_id(conn: &Connection, harness: &Harness) -> rusqlite::Result<i64> {
    let existing = conn
        .prepare_cached("SELECT id FROM harnesses WHERE name = ?1")?
        .query_row([&harness.0], |row| row.get(0))
        .optional()?;
    match existing {
        Some(id) => Ok(id),
        None => conn
            .prepare_cached("INSERT INTO harnesses (name) VALUES (?1)")?
            .insert([&harness.0]),
    }
}

fn current_head(conn: &Connection, stream: i64) -> rusqlite::Result<Option<Head>> {
    conn.prepare_cached(
        "SELECT generation, end, seq, chain FROM heads
         WHERE stream = ?1
         ORDER BY generation DESC
         LIMIT 1",
    )?
    .query_row([stream], |row| {
        Ok(Head {
            generation: row.get(0)?,
            end: row.get(1)?,
            seq: row.get(2)?,
            chain: Digest::from_bytes(row.get(3)?),
        })
    })
    .optional()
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

struct CurrentGeneration<'a> {
    conn: &'a Connection,
    stream: Option<i64>,
    generation: u32,
}

impl CurrentGeneration<'_> {
    fn lookup(
        &self,
        stream: i64,
        offset: u64,
        count: usize,
    ) -> rusqlite::Result<Option<Vec<Digest>>> {
        let rows: Vec<(u64, [u8; 32])> = self
            .conn
            .prepare_cached(
                "SELECT offset, digest FROM entries
                 WHERE stream = ?1 AND generation = ?2 AND offset >= ?3
                 ORDER BY offset
                 LIMIT ?4",
            )?
            .query_map(params![stream, self.generation, offset, count], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        if rows.len() != count || rows.first().map(|&(first, _)| first) != Some(offset) {
            return Ok(None);
        }
        Ok(Some(
            rows.into_iter()
                .map(|(_, digest)| Digest::from_bytes(digest))
                .collect(),
        ))
    }
}

impl StoredDigests for CurrentGeneration<'_> {
    fn digests_from(&self, offset: u64, count: usize) -> Result<Option<Vec<Digest>>, StorageError> {
        let Some(stream) = self.stream else {
            return Ok(None);
        };
        self.lookup(stream, offset, count)
            .map_err(StorageError::new)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use bytes::Bytes;
    use rusqlite::Connection;
    use taipe_core::log::{
        Append, Appended, Digest, Harness, IdentityId, Line, LogRead, LogWrite, Lsn, StreamId,
    };

    use super::SqliteLog;
    use crate::codec::Codec;

    fn in_memory() -> SqliteLog {
        SqliteLog::open_in_memory().expect("open in-memory log")
    }

    taipe_core::log_conformance!(in_memory);

    #[test]
    fn reopened_file_keeps_entries_and_heads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = StreamId {
            identity: IdentityId(1),
            path: PathBuf::from("a"),
        };
        let line = Bytes::from_static(b"one\n");
        let append = Append {
            harness: Harness(String::from("claude-code")),
            generation: 0,
            start: 0,
            before: Digest::EMPTY_CHAIN,
            after: Digest::EMPTY_CHAIN.link(Digest::of(&line)),
            lines: vec![Line::Whole(line)],
        };

        let mut log = SqliteLog::open(&path).unwrap();
        let Appended::Committed(head) = log.append(&stream, append).unwrap() else {
            panic!("expected Committed");
        };
        let entries = log.read(Lsn(0), usize::MAX).unwrap();
        drop(log);

        let log = SqliteLog::open(&path).unwrap();
        assert_eq!(log.head(&stream).unwrap(), Some(head));
        assert_eq!(log.read(Lsn(0), usize::MAX).unwrap(), entries);
        let mode: String = log
            .conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
    }

    #[test]
    fn newer_schema_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        drop(SqliteLog::open(&path).unwrap());
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "user_version", 2)
            .unwrap();
        assert!(SqliteLog::open(&path).is_err());
    }

    #[test]
    fn lines_are_stored_compressed_only_when_smaller() {
        let mut log = in_memory();
        let stream = StreamId {
            identity: IdentityId(1),
            path: PathBuf::from("a"),
        };
        let repetitive = Bytes::from(br#"{"type":"user","cwd":"/home/a"}"#.repeat(64));
        let short = Bytes::from_static(b"x\n");
        let after = [&repetitive, &short]
            .iter()
            .fold(Digest::EMPTY_CHAIN, |chain, line| {
                chain.link(Digest::of(line))
            });
        let append = Append {
            harness: Harness(String::from("claude-code")),
            generation: 0,
            start: 0,
            before: Digest::EMPTY_CHAIN,
            after,
            lines: vec![Line::Whole(repetitive.clone()), Line::Whole(short.clone())],
        };
        log.append(&stream, append).unwrap();

        let stored: Vec<(i64, usize)> = log
            .conn
            .prepare("SELECT codec, length(bytes) FROM entries ORDER BY lsn")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(stored[0].0, Codec::Zstd.id());
        assert!(stored[0].1 < repetitive.len());
        assert_eq!(stored[1], (Codec::Raw.id(), short.len()));

        let read: Vec<Bytes> = log
            .read(Lsn(0), usize::MAX)
            .unwrap()
            .into_iter()
            .map(|entry| entry.bytes)
            .collect();
        assert_eq!(read, [repetitive, short]);
    }
}
