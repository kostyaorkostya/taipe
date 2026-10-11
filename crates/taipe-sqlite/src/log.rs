use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, named_params};
use taipe_core::log::{
    Append, AppendError, Appended, Digest, Entry, Harness, Head, Leaf, LogRead, LogWrite, Lsn, ReadLimit,
    Report, Scrub, StorageError, StoredDigests, StreamId, TopicId, Verdict, classify, verify,
};

use crate::checkpoint::{self, Checkpoint, CheckpointMode};
use crate::codec::Encoder;
use crate::read::Reads;
use crate::schema;

pub const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// [`LogWrite`] and [`LogRead`] over one topic's SQLite database.
pub struct SqliteLog {
    conn: Connection,
    encoder: Encoder,
    reads: Reads,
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
        let reads = Reads::new(&conn)?;
        Ok(Self {
            conn,
            encoder: Encoder::new().map_err(StorageError::new)?,
            reads,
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
    pub fn checkpoint(&self, mode: CheckpointMode) -> Result<Option<Checkpoint>, StorageError> {
        checkpoint::checkpoint(&self.conn, mode)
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

impl Scrub for SqliteLog {
    fn scrub(&self) -> Result<Report, StorageError> {
        self.reads.scrub(&self.conn)
    }
}

impl LogRead for SqliteLog {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        self.reads.read(&self.conn, from, limit)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        self.reads.read_stream(&self.conn, stream, generation, seqs)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.reads.topic_chain(&self.conn, lsn)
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
                store(conn, encoder, (id, stream), base, append, digests)
                    .map_err(StorageError::new)?,
            )
        }
        Verdict::Duplicate(head) => Appended::Duplicate(head),
        Verdict::Conflict(head) => Appended::Conflict(head),
    })
}

fn store(
    conn: &Connection,
    encoder: &mut Encoder,
    (stream, stream_id): (i64, &StreamId),
    base: Head,
    append: &Append,
    digests: &[Digest],
) -> rusqlite::Result<Head> {
    let harness = harness_id(conn, &append.harness)?;
    let (mut lsn, mut topic_chain) = last_entry(conn)?;
    let mut end = base;
    for (line, &digest) in append.lines.iter().zip(digests) {
        end.push(line.len(), digest);
    }
    conn.prepare_cached(
        "INSERT INTO heads (stream, generation, end, seq, chain)
         VALUES (:stream, :generation, :end, :seq, :chain)
         ON CONFLICT (stream, generation) DO UPDATE
         SET end = excluded.end, seq = excluded.seq, chain = excluded.chain",
    )?
    .execute(named_params! {
        ":stream": stream,
        ":generation": end.generation,
        ":end": end.end,
        ":seq": end.seq,
        ":chain": end.chain.as_bytes(),
    })?;

    let mut insert = conn.prepare_cached(
        "INSERT INTO entries
             (lsn, stream, generation, seq, offset, harness, digest, codec, bytes, len,
              stored_digest, topic_chain)
         VALUES (:lsn, :stream, :generation, :seq, :offset, :harness, :digest, :codec, :bytes,
                 :len, :stored_digest, :topic_chain)",
    )?;
    let mut head = base;
    for (line, &digest) in append.lines.iter().zip(digests) {
        let (codec, stored) = encoder
            .encode(line.stored())
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let stored_digest = line.stored_digest(digest);
        let leaf = Leaf {
            stream: stream_id,
            harness: &append.harness,
            generation: head.generation,
            seq: head.seq,
            offset: head.end,
            len: line.len(),
            digest,
            stored_digest,
        };
        lsn += 1;
        topic_chain = topic_chain.link_leaf(leaf.digest());
        insert.execute(named_params! {
            ":lsn": lsn,
            ":topic_chain": topic_chain.as_bytes(),
            ":stream": stream,
            ":generation": head.generation,
            ":seq": head.seq,
            ":offset": head.end,
            ":harness": harness,
            ":digest": digest.as_bytes(),
            ":codec": codec.id(),
            ":bytes": stored.as_ref(),
            ":len": line.len(),
            ":stored_digest": (stored_digest != digest).then_some(stored_digest.as_bytes()),
        })?;
        head.push(line.len(), digest);
    }
    Ok(end)
}

/// Returns the last LSN and its topic chain, or `0` and the topic's seed when
/// there are no entries. Read inside the append's write transaction rather
/// than cached, so a rolled-back append leaves nothing ahead of the database.
fn last_entry(conn: &Connection) -> rusqlite::Result<(i64, Digest)> {
    let last = conn
        .prepare_cached("SELECT lsn, topic_chain FROM entries ORDER BY lsn DESC LIMIT 1")?
        .query_row([], |row| Ok((row.get(0)?, Digest::from_bytes(row.get(1)?))))
        .optional()?;
    if let Some(last) = last {
        return Ok(last);
    }
    let id = conn
        .prepare_cached("SELECT id FROM topic")?
        .query_row([], |row| row.get(0))?;
    Ok((0, TopicId(id).seed()))
}

fn stream_id(conn: &Connection, stream: &StreamId) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached("SELECT id FROM streams WHERE identity = :identity AND path = :path")?
        .query_row(
            named_params! {
                ":identity": stream.identity.0,
                ":path": stream.path.as_os_str().as_bytes(),
            },
            |row| row.get(0),
        )
        .optional()
}

fn insert_stream(conn: &Connection, stream: &StreamId) -> rusqlite::Result<i64> {
    conn.prepare_cached("INSERT INTO streams (identity, path) VALUES (:identity, :path)")?
        .insert(named_params! {
            ":identity": stream.identity.0,
            ":path": stream.path.as_os_str().as_bytes(),
        })
}

fn harness_id(conn: &Connection, harness: &Harness) -> rusqlite::Result<i64> {
    let existing = conn
        .prepare_cached("SELECT id FROM harnesses WHERE name = :name")?
        .query_row(named_params! { ":name": harness.0 }, |row| row.get(0))
        .optional()?;
    match existing {
        Some(id) => Ok(id),
        None => conn
            .prepare_cached("INSERT INTO harnesses (name) VALUES (:name)")?
            .insert(named_params! { ":name": harness.0 }),
    }
}

fn current_head(conn: &Connection, stream: i64) -> rusqlite::Result<Option<Head>> {
    conn.prepare_cached(
        "SELECT generation, end, seq, chain FROM heads
         WHERE stream = :stream
         ORDER BY generation DESC
         LIMIT 1",
    )?
    .query_row(named_params! { ":stream": stream }, |row| {
        Ok(Head {
            generation: row.get(0)?,
            end: row.get(1)?,
            seq: row.get(2)?,
            chain: Digest::from_bytes(row.get(3)?),
        })
    })
    .optional()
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
                 WHERE stream = :stream AND generation = :generation AND offset >= :offset
                 ORDER BY offset
                 LIMIT :count",
            )?
            .query_map(
                named_params! {
                    ":stream": stream,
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
        Append, Appended, Digest, Harness, IdentityId, Line, LogRead, LogWrite, Lsn, ReadLimit, StreamId,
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
            .conn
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
        let stream = StreamId {
            identity: IdentityId(1),
            path: PathBuf::from("a"),
        };
        let repetitive = Bytes::from(br#"{"type":"user","cwd":"/home/a"}"#.repeat(64));
        let short = Bytes::from_static(b"x\n");
        let after = [&repetitive, &short]
            .iter()
            .fold(Digest::EMPTY_CHAIN, |chain, line| {
                chain.link_line(Digest::of(line))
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
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| entry.bytes)
            .collect();
        assert_eq!(read, [repetitive, short]);
    }
}
