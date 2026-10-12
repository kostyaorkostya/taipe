use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, named_params};
use taipe_core::log::backend::{StoredDigests, Verdict, Verified};
use taipe_core::log::{
    Append, AppendError, Appended, Digest, Entry, Harness, Head, LogRead, LogWrite, Lsn, ReadLimit,
    Report, Scrub, StorageError, StreamId,
};

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::codec::Encoder;
use crate::error::Result;
use crate::read::LogDb;
use crate::schema;

/// [`LogWrite`] and [`LogRead`] over one topic's SQLite database.
pub struct SqliteLog {
    db: LogDb,
    encoder: Encoder,
}

impl SqliteLog {
    /// Opens the topic database at `path`, creating it if needed.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be opened, is not in
    /// WAL mode afterwards, or has a newer schema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self::new(schema::LOG.open(path.as_ref())?)?)
    }

    /// # Errors
    ///
    /// Returns [`StorageError`] if SQLite fails.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Ok(Self::new(schema::LOG.open_in_memory()?)?)
    }

    fn new(conn: Connection) -> Result<Self> {
        Ok(Self {
            db: LogDb::new(conn)?,
            encoder: Encoder::new()?,
        })
    }

    /// Copies committed pages from the WAL back into the database, returning
    /// `None` if the database is not in WAL mode.
    ///
    /// A [`CheckpointMode::Truncate`] can block this connection, and so the
    /// writer, for up to the busy timeout while readers finish.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if SQLite fails.
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<Option<WalCheckpoint>, StorageError> {
        Ok(checkpoint::checkpoint(self.db.conn(), mode)?)
    }

    fn stored_head(&self, stream: &StreamId) -> Result<Option<Head>> {
        let conn = self.db.conn();
        let Some(row) = conn.stream_row(stream)? else {
            return Ok(None);
        };
        Ok(conn.current_head(row)?)
    }

    fn append_verified(&mut self, stream: &StreamId, verified: &Verified) -> Result<Appended> {
        let writer = Writer::begin(&mut self.db)?;
        let appended = writer.append(&mut self.encoder, stream, verified)?;
        writer.commit()?;
        Ok(appended)
    }
}

impl LogWrite for SqliteLog {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.stored_head(stream)?)
    }

    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, AppendError> {
        let verified = append.verify()?;
        Ok(self.append_verified(stream, &verified)?)
    }
}

impl LogRead for SqliteLog {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        self.db.read(from, limit)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        self.db.read_stream(stream, generation, seqs)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.db.topic_chain(lsn)
    }
}

impl Scrub for SqliteLog {
    fn scrub(&self) -> Result<Report, StorageError> {
        self.db.scrub()
    }
}

/// Queries that read the log on any connection, inside a transaction or not.
trait LogLookups {
    fn stream_row(&self, stream: &StreamId) -> rusqlite::Result<Option<i64>>;

    fn current_head(&self, stream_row: i64) -> rusqlite::Result<Option<Head>>;
}

impl LogLookups for Connection {
    fn stream_row(&self, stream: &StreamId) -> rusqlite::Result<Option<i64>> {
        self.prepare_cached("SELECT id FROM streams WHERE identity = :identity AND path = :path")?
            .query_row(
                named_params! {
                    ":identity": stream.identity.0,
                    ":path": stream.path.as_os_str().as_bytes(),
                },
                |row| row.get(0),
            )
            .optional()
    }

    fn current_head(&self, stream_row: i64) -> rusqlite::Result<Option<Head>> {
        self.prepare_cached(
            "SELECT generation, end, seq, chain FROM heads
             WHERE stream = :stream
             ORDER BY generation DESC
             LIMIT 1",
        )?
        .query_row(named_params! { ":stream": stream_row }, |row| {
            Ok(Head {
                generation: row.get(0)?,
                end: row.get(1)?,
                seq: row.get(2)?,
                chain: Digest::from_bytes(row.get(3)?),
            })
        })
        .optional()
    }
}

/// The write transaction of one append, which decides it against the stored
/// head and stores it.
struct Writer<'c> {
    tx: Transaction<'c>,
    seed: Digest,
}

impl<'c> Writer<'c> {
    fn begin(db: &'c mut LogDb) -> Result<Self> {
        let seed = db.seed();
        let tx = db
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Ok(Self { tx, seed })
    }

    fn commit(self) -> Result<()> {
        Ok(self.tx.commit()?)
    }

    fn append(
        &self,
        encoder: &mut Encoder,
        stream: &StreamId,
        verified: &Verified,
    ) -> Result<Appended> {
        let row = self.tx.stream_row(stream)?;
        let head = match row {
            Some(row) => self.tx.current_head(row)?,
            None => None,
        };
        let stored = CurrentGeneration {
            conn: &self.tx,
            stream_row: row,
            generation: head.map_or(0, |head| head.generation),
        };
        Ok(match verified.decide(head, &stored)? {
            Verdict::Commit { base } => {
                let row = match row {
                    Some(row) => row,
                    None => self.insert_stream(stream)?,
                };
                Appended::Committed(self.store(encoder, row, stream, base, verified)?)
            }
            Verdict::Duplicate(head) => Appended::Duplicate(head),
            Verdict::Conflict(head) => Appended::Conflict(head),
        })
    }

    fn store(
        &self,
        encoder: &mut Encoder,
        stream_row: i64,
        stream: &StreamId,
        base: Head,
        verified: &Verified,
    ) -> Result<Head> {
        let harness = self.harness_row(&verified.append().harness)?;
        let (last, topic_chain) = self.last_entry()?;
        let end = verified.end(base);
        self.tx
            .prepare_cached(
                "INSERT INTO heads (stream, generation, end, seq, chain)
                 VALUES (:stream, :generation, :end, :seq, :chain)
                 ON CONFLICT (stream, generation) DO UPDATE
                 SET end = excluded.end, seq = excluded.seq, chain = excluded.chain",
            )?
            .execute(named_params! {
                ":stream": stream_row,
                ":generation": end.generation,
                ":end": end.end,
                ":seq": end.seq,
                ":chain": end.chain.as_bytes(),
            })?;

        let mut insert = self.tx.prepare_cached(
            "INSERT INTO entries
                 (lsn, stream, generation, seq, offset, harness, digest, codec, bytes, len,
                  stored_digest, topic_chain)
             VALUES (:lsn, :stream, :generation, :seq, :offset, :harness, :digest, :codec, :bytes,
                     :len, :stored_digest, :topic_chain)",
        )?;
        for entry in verified.commit(stream, base, last, topic_chain) {
            let (codec, stored) = encoder.encode(entry.bytes)?;
            let leaf = entry.leaf;
            insert.execute(named_params! {
                ":lsn": entry.lsn.0,
                ":topic_chain": entry.topic_chain.as_bytes(),
                ":stream": stream_row,
                ":generation": leaf.generation,
                ":seq": leaf.seq,
                ":offset": leaf.offset,
                ":harness": harness,
                ":digest": leaf.digest.as_bytes(),
                ":codec": codec,
                ":bytes": stored.as_ref(),
                ":len": leaf.len,
                ":stored_digest": (leaf.stored_digest != leaf.digest)
                    .then_some(leaf.stored_digest.as_bytes()),
            })?;
        }
        Ok(end)
    }

    /// Returns the last LSN and its topic chain, or `0` and the seed when there
    /// are no entries. Read inside the transaction rather than cached, so a
    /// rolled-back append leaves nothing ahead of the database.
    fn last_entry(&self) -> rusqlite::Result<(Lsn, Digest)> {
        Ok(self
            .tx
            .prepare_cached("SELECT lsn, topic_chain FROM entries ORDER BY lsn DESC LIMIT 1")?
            .query_row([], |row| {
                Ok((Lsn(row.get(0)?), Digest::from_bytes(row.get(1)?)))
            })
            .optional()?
            .unwrap_or((Lsn(0), self.seed)))
    }

    fn insert_stream(&self, stream: &StreamId) -> rusqlite::Result<i64> {
        self.tx
            .prepare_cached("INSERT INTO streams (identity, path) VALUES (:identity, :path)")?
            .insert(named_params! {
                ":identity": stream.identity.0,
                ":path": stream.path.as_os_str().as_bytes(),
            })
    }

    fn harness_row(&self, harness: &Harness) -> rusqlite::Result<i64> {
        let existing = self
            .tx
            .prepare_cached("SELECT id FROM harnesses WHERE name = :name")?
            .query_row(named_params! { ":name": harness.0 }, |row| row.get(0))
            .optional()?;
        match existing {
            Some(row) => Ok(row),
            None => self
                .tx
                .prepare_cached("INSERT INTO harnesses (name) VALUES (:name)")?
                .insert(named_params! { ":name": harness.0 }),
        }
    }
}

struct CurrentGeneration<'a> {
    conn: &'a Connection,
    stream_row: Option<i64>,
    generation: u32,
}

impl CurrentGeneration<'_> {
    fn lookup(&self, stream_row: i64, offset: u64, count: usize) -> Result<Option<Vec<Digest>>> {
        let rows: Vec<(u64, [u8; 32])> = self
            .conn
            .prepare_cached(
                "SELECT offset, digest FROM entries
                 WHERE stream = :stream AND generation = :generation AND offset >= :offset
                 ORDER BY offset
                 LIMIT :count",
            )?
            .query_map(
                named_params! {
                    ":stream": stream_row,
                    ":generation": self.generation,
                    ":offset": offset,
                    ":count": count,
                },
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?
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
        let Some(stream_row) = self.stream_row else {
            return Ok(None);
        };
        Ok(self.lookup(stream_row, offset, count)?)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rusqlite::Connection;
    use taipe_core::log::{
        Append, Appended, Digest, Harness, IdentityId, Line, LogRead, LogWrite, Lsn, ReadLimit,
        StreamId,
    };

    use super::SqliteLog;
    use crate::SqliteReader;
    use crate::codec::Codec;

    fn in_memory() -> SqliteLog {
        SqliteLog::open_in_memory().expect("open in-memory log")
    }

    taipe_core::log_conformance!(in_memory);

    #[test]
    fn reopened_file_keeps_entries_and_heads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = StreamId::new(IdentityId(1), "a");
        let line = Bytes::from_static(b"one\n");
        let append = Append {
            harness: Harness::from("claude-code"),
            generation: 0,
            start: 0,
            before: Digest::EMPTY_CHAIN,
            after: Digest::EMPTY_CHAIN.link_line(Digest::of(&line)),
            lines: vec![Line::Whole(line)],
        };

        let mut log = SqliteLog::open(&path).unwrap();
        let Appended::Committed(head) = log.append(&stream, append).unwrap() else {
            panic!("expected Committed");
        };
        let entries = log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap();
        drop(log);

        let log = SqliteLog::open(&path).unwrap();
        assert_eq!(log.head(&stream).unwrap(), Some(head));
        assert_eq!(log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(), entries);
        let mode: String = log
            .db
            .conn()
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
    }

    #[test]
    fn each_topic_file_keeps_its_own_seed() {
        let dir = tempfile::tempdir().unwrap();
        let one = dir.path().join("one.sqlite");
        let two = dir.path().join("two.sqlite");
        let seed = |log: &dyn LogRead| log.topic_chain(Lsn(0)).unwrap().unwrap();

        let first = seed(&SqliteLog::open(&one).unwrap());
        assert_ne!(first, Digest::EMPTY_CHAIN);
        assert_ne!(first, seed(&SqliteLog::open(&two).unwrap()));
        assert_eq!(first, seed(&SqliteLog::open(&one).unwrap()));
        assert_eq!(first, seed(&SqliteReader::open(&one).unwrap()));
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
        let stream = StreamId::new(IdentityId(1), "a");
        let repetitive = Bytes::from(br#"{"type":"user","cwd":"/home/a"}"#.repeat(64));
        let short = Bytes::from_static(b"x\n");
        let after = Digest::EMPTY_CHAIN
            .link_lines([&repetitive, &short].iter().map(|line| Digest::of(line)));
        let append = Append {
            harness: Harness::from("claude-code"),
            generation: 0,
            start: 0,
            before: Digest::EMPTY_CHAIN,
            after,
            lines: vec![Line::Whole(repetitive.clone()), Line::Whole(short.clone())],
        };
        log.append(&stream, append).unwrap();

        let stored: Vec<(Codec, usize)> = log
            .db
            .conn()
            .prepare("SELECT codec, length(bytes) FROM entries ORDER BY lsn")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(stored[0].0, Codec::Zstd);
        assert!(stored[0].1 < repetitive.len());
        assert_eq!(stored[1], (Codec::Raw, short.len()));

        let read: Vec<Bytes> = log
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| entry.bytes)
            .collect();
        assert_eq!(read, [repetitive, short]);
    }
}
