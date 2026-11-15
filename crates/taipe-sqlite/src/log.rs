use std::borrow::Cow;
use std::ops::Range;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, named_params};
use taipe_core::log::backend::{StoredDigests, Verdict, Verified};
use taipe_core::log::{
    Append, AppendError, Appended, Digest, Entry, EntryMeta, Harness, Head, Kept, LogRead,
    LogWrite, Lsn, ReadLimit, Redact, Report, Scrub, StorageError, StreamId, TopicId, TrainError,
    Trainable, Trained,
};
use tracing::warn;

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::codec::{DictionaryId, Encoder};
use crate::error::{Error, Result};
use crate::read::LogDb;
use crate::sample::Sample;
use crate::schema;
use crate::sql::{RowExt, path_bytes};

/// [`LogWrite`] and [`LogRead`] over one topic's SQLite database.
pub struct SqliteLog {
    db: LogDb,
    encoder: Encoder,
}

impl SqliteLog {
    /// Creates the log of `topic` at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if a taipe database already exists at
    /// `path`, or the database cannot be created in WAL mode.
    pub fn create(path: impl AsRef<Path>, topic: TopicId) -> Result<Self, StorageError> {
        Ok(Self::new(schema::LOG.create(path.as_ref(), |conn| {
            schema::insert_topic_id(conn, topic)
        })?)?)
    }

    pub fn create_in_memory(topic: TopicId) -> Result<Self, StorageError> {
        Ok(Self::new(schema::LOG.create_in_memory(|conn| {
            schema::insert_topic_id(conn, topic)
        })?)?)
    }

    /// Opens the existing log at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if there is no file at `path`, it is not a
    /// taipe log of this schema version, or it cannot be put in WAL mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self::new(schema::LOG.open_existing(path.as_ref())?)?)
    }

    pub fn topic(&self) -> TopicId {
        self.db.topic()
    }

    fn new(conn: Connection) -> Result<Self> {
        let db = LogDb::new(conn)?;
        let mut encoder = Encoder::new()?;
        if let Some((id, dictionary)) = db.latest_dictionary()? {
            encoder.set_dictionary(id, &dictionary)?;
        }
        Ok(Self { db, encoder })
    }

    /// Copies committed pages from the WAL back into the database, returning
    /// `None` if the database is not in WAL mode.
    ///
    /// A [`CheckpointMode::Truncate`] can block this connection, and so the
    /// writer, for up to the busy timeout while readers finish.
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

    fn stored_trainable(&self) -> Result<Trainable> {
        Ok(self
            .db
            .conn()
            .prepare_cached(
                "SELECT trainable,
                        (SELECT coalesce(max(trained), 0) FROM dictionaries) AS trained
                 FROM topic",
            )?
            .query_row([], |row| {
                Ok(Trainable {
                    bytes: row.get("trainable")?,
                    trained: row.get("trained")?,
                })
            })?)
    }

    fn insert_dictionary(&self, trained: u64, dictionary: &[u8]) -> Result<DictionaryId> {
        Ok(self
            .db
            .conn()
            .prepare_cached(
                "INSERT INTO dictionaries (trained, bytes, digest)
                 VALUES (:trained, :bytes, :digest)
                 RETURNING id",
            )?
            .query_row(
                named_params! {
                    ":trained": trained,
                    ":bytes": dictionary,
                    ":digest": Digest::of(dictionary).as_bytes(),
                },
                |row| row.get("id"),
            )?)
    }
}

impl LogWrite for SqliteLog {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.stored_head(stream)?)
    }

    fn append(
        &mut self,
        stream: &StreamId,
        append: Append,
        redact: &dyn Redact,
    ) -> Result<Appended, AppendError> {
        let verified = append.verify(redact)?;
        Ok(self.append_verified(stream, &verified)?)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(self.stored_trainable()?)
    }

    /// Trains a zstd dictionary and compresses the lines appended from now
    /// on with it.
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
        let trainable = self.stored_trainable()?;
        if !trainable.trains_at(trained) {
            return Ok(None);
        }
        let mut taken = Sample::new(sample, trainable).map_err(Error::from)?;
        self.db.fill(&mut taken)?;
        let (dictionary, trained) = taken.train(trainable)?;
        let id = self.insert_dictionary(trainable.bytes, &dictionary)?;
        if let Err(error) = self.encoder.set_dictionary(id, &dictionary) {
            warn!(%error, "the new dictionary could not be loaded; lines are stored without one");
        }
        Ok(Some(trained))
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
    ) -> Result<Vec<EntryMeta>, StorageError> {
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
                    ":path": path_bytes(stream),
                },
                |row| row.get("id"),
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
        .query_row(named_params! { ":stream": stream_row }, |row| row.head())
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
        let harness = self.harness_row(verified.harness())?;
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
                 (lsn, stream, generation, seq, offset, harness, digest, codec, dictionary,
                  bytes, suffix_len, redacted_len, len, stored_digest, topic_chain)
             VALUES (:lsn, :stream, :generation, :seq, :offset, :harness, :digest, :codec,
                     :dictionary, :bytes, :suffix_len, :redacted_len, :len, :stored_digest,
                     :topic_chain)",
        )?;
        let mut trainable = 0;
        for entry in verified.commit(stream, base, last, topic_chain) {
            trainable += entry.kept.trainable();
            let (kept, suffix_len) = match &entry.kept {
                Kept::Whole(bytes) => (Cow::Borrowed(bytes.as_ref()), None),
                Kept::Stub { prefix, suffix } => (
                    Cow::Owned([prefix.as_ref(), suffix.as_ref()].concat()),
                    Some(suffix.len() as u64),
                ),
            };
            let stored = encoder.encode(&kept)?;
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
                ":codec": stored.codec,
                ":dictionary": stored.codec.dictionary(),
                ":bytes": stored.bytes.as_ref(),
                ":suffix_len": suffix_len,
                ":redacted_len": leaf.redacted.then(|| entry.kept.len()),
                ":len": leaf.len,
                ":stored_digest": (leaf.stored_digest != leaf.digest)
                    .then_some(leaf.stored_digest.as_bytes()),
            })?;
        }
        self.tx
            .prepare_cached("UPDATE topic SET trainable = trainable + :trainable")?
            .execute(named_params! { ":trainable": trainable })?;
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
                Ok((Lsn(row.get("lsn")?), row.digest("topic_chain")?))
            })
            .optional()?
            .unwrap_or((Lsn(0), self.seed)))
    }

    fn insert_stream(&self, stream: &StreamId) -> rusqlite::Result<i64> {
        self.tx
            .prepare_cached("INSERT INTO streams (identity, path) VALUES (:identity, :path)")?
            .insert(named_params! {
                ":identity": stream.identity.0,
                ":path": path_bytes(stream),
            })
    }

    fn harness_row(&self, harness: &Harness) -> rusqlite::Result<i64> {
        let existing = self
            .tx
            .prepare_cached("SELECT id FROM harnesses WHERE name = :name")?
            .query_row(named_params! { ":name": harness.0 }, |row| row.get("id"))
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
        let rows: Vec<(u64, Digest)> = self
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
                |row| Ok((row.get("offset")?, row.digest("digest")?)),
            )?
            .collect::<rusqlite::Result<_>>()?;
        if rows.len() != count || rows.first().map(|&(first, _)| first) != Some(offset) {
            return Ok(None);
        }
        Ok(Some(rows.into_iter().map(|(_, digest)| digest).collect()))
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
        Append, Appended, Digest, Harness, Head, Kept, Line, LogRead, LogWrite, Lsn, PLACEHOLDER,
        ReadLimit, TopicId, Unredacted,
    };

    use taipe_core::log::conformance::{RedactSecret, SECRET, push, records, stream};

    use super::SqliteLog;
    use crate::SqliteReader;
    use crate::codec::Codec;
    use crate::sql::RowExt;

    fn in_memory() -> SqliteLog {
        SqliteLog::create_in_memory(TopicId([1; 16])).expect("open in-memory log")
    }

    taipe_core::log_conformance!(in_memory);

    #[test]
    fn reopened_file_keeps_entries_and_heads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        let head = push(&mut log, &stream, "claude-code", &["one\n"]);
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

        let first = seed(&SqliteLog::create(&one, TopicId([1; 16])).unwrap());
        assert_ne!(first, Digest::EMPTY_CHAIN);
        assert_ne!(
            first,
            seed(&SqliteLog::create(&two, TopicId([2; 16])).unwrap())
        );
        assert_eq!(first, seed(&SqliteLog::open(&one).unwrap()));
        assert_eq!(first, seed(&SqliteReader::open(&one).unwrap()));
    }

    #[test]
    fn newer_schema_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        drop(SqliteLog::create(&path, TopicId([1; 16])).unwrap());
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "user_version", 2)
            .unwrap();
        assert!(SqliteLog::open(&path).is_err());
    }

    #[test]
    fn a_log_keeps_the_topic_it_was_created_for() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let topic = TopicId([7; 16]);
        drop(SqliteLog::create(&path, topic).unwrap());

        let log = SqliteLog::open(&path).unwrap();
        assert_eq!(log.topic(), topic);
        assert_eq!(log.topic_chain(Lsn(0)).unwrap(), Some(topic.seed()));
    }

    #[test]
    fn creating_an_existing_log_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        drop(SqliteLog::create(&path, TopicId([1; 16])).unwrap());

        let refused = SqliteLog::create(&path, TopicId([2; 16])).err().unwrap();
        assert!(refused.to_string().contains("already exists"), "{refused}");
        assert_eq!(SqliteLog::open(&path).unwrap().topic(), TopicId([1; 16]));
    }

    #[test]
    fn opening_a_missing_log_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        assert!(SqliteLog::open(&path).is_err());
        assert!(!path.exists());
    }

    const RECORD: &[u8] = br#"{"type":"assistant","cwd":"/home/a","message":{"role":"assistant"}}"#;

    fn add_dictionary(path: &std::path::Path, trained: u64, bytes: &[u8]) {
        Connection::open(path)
            .unwrap()
            .execute(
                "INSERT INTO dictionaries (trained, bytes, digest) VALUES (?1, ?2, ?3)",
                (trained, bytes, Digest::of(bytes).as_bytes()),
            )
            .unwrap();
    }

    fn dictionaries_used(log: &SqliteLog) -> Vec<Option<u64>> {
        log.db
            .conn()
            .prepare("SELECT dictionary FROM entries ORDER BY lsn")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[test]
    fn a_reopened_log_compresses_with_its_latest_dictionary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let line = [RECORD, b"\n"].concat().repeat(3);
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        push(&mut log, &stream, "claude-code", &[&line]);
        drop(log);
        add_dictionary(&path, 1, &RECORD.repeat(2));
        add_dictionary(&path, 2, &RECORD.repeat(4));

        let mut log = SqliteLog::open(&path).unwrap();
        push(&mut log, &stream, "claude-code", &[&line[..], b"x\n"]);
        assert_eq!(dictionaries_used(&log), [None, Some(2), None]);
        let read: Vec<Kept> = log
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| entry.kept)
            .collect();
        let line = Bytes::from(line);
        assert_eq!(
            read,
            [
                Kept::Whole(line.clone()),
                Kept::Whole(line),
                Kept::Whole(Bytes::from_static(b"x\n"))
            ]
        );
    }

    #[test]
    fn appends_count_the_start_of_each_whole_line_as_trainable() {
        let mut log = in_memory();
        let stream = stream(1, "a");
        let wide = vec![b'x'; 40 << 10];
        let head = push(&mut log, &stream, "claude-code", &[&b"one\n"[..], &wide]);
        let stub = Line::Stub {
            prefix: Bytes::from_static(b"{\"a\""),
            suffix: Bytes::from_static(b"}\n"),
            len: 1 << 30,
            digest: Digest::of(b"elsewhere"),
        };
        let append = Append::continuing(head, Harness::from("claude-code"), vec![stub]);
        assert!(matches!(
            log.append(&stream, append.clone(), &Unredacted).unwrap(),
            Appended::Committed(_)
        ));
        assert!(matches!(
            log.append(&stream, append, &Unredacted).unwrap(),
            Appended::Duplicate(_)
        ));

        let trainable: u64 = log
            .db
            .conn()
            .query_row("SELECT trainable FROM topic", [], |row| row.get(0))
            .unwrap();
        assert_eq!(trainable, 4 + (16 << 10));
    }

    fn stored_bytes(log: &SqliteLog, after: u64) -> u64 {
        log.db
            .conn()
            .query_row(
                "SELECT sum(length(bytes)) FROM entries WHERE lsn > ?1",
                [after],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn lines_appended_after_training_are_smaller_and_read_back_whole() {
        let stream = stream(1, "a");
        let mut trained = in_memory();
        let mut untrained = in_memory();
        for log in [&mut trained, &mut untrained] {
            push(log, &stream, "claude-code", &records(0, 400));
        }
        trained.train(0, 1 << 20).unwrap().expect("trained");
        for log in [&mut trained, &mut untrained] {
            push(log, &stream, "claude-code", &records(400, 100));
        }

        assert_eq!(dictionaries_used(&trained)[400..], [Some(1); 100]);
        assert!(stored_bytes(&trained, 400) < stored_bytes(&untrained, 400) * 3 / 4);
        let read: Vec<Kept> = trained
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| entry.kept)
            .collect();
        let written: Vec<Kept> = records(0, 500)
            .into_iter()
            .map(|record| Kept::Whole(Bytes::from(record)))
            .collect();
        assert_eq!(read, written);
    }

    #[test]
    fn entries_read_back_whole_across_trained_dictionaries_in_any_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        push(&mut log, &stream, "claude-code", &records(0, 400));
        let first = log.train(0, 1 << 20).unwrap().expect("trained");
        push(&mut log, &stream, "claude-code", &records(400, 100));
        log.train(first.trained, 1 << 20).unwrap().expect("trained");
        push(&mut log, &stream, "claude-code", &records(500, 100));
        let used = dictionaries_used(&log);
        assert_eq!((used[0], used[450], used[550]), (None, Some(1), Some(2)));
        drop(log);

        let reader = SqliteReader::open(&path).unwrap();
        let written = records(0, 600);
        let numbered: Vec<(&Vec<u8>, Lsn)> = written.iter().zip((1..).map(Lsn)).collect();
        for &(record, lsn) in numbered.iter().rev().chain(&numbered) {
            let entry = reader.read(lsn, ReadLimit::entries(1)).unwrap();
            let expected = Kept::Whole(Bytes::copy_from_slice(record));
            assert_eq!(entry[0].kept, expected, "entry {lsn:?}");
        }
    }

    #[test]
    fn a_dictionary_holds_nothing_redaction_removed() {
        let mut log = in_memory();
        let stream = stream(1, "a");
        let secret_records: Vec<Vec<u8>> = records(0, 400)
            .into_iter()
            .map(|record| [&record[..record.len() - 1], SECRET.as_bytes(), b"\n"].concat())
            .collect();
        let mut head = log.head(&stream).unwrap().unwrap_or(Head::empty(0));
        for record in &secret_records {
            let line = Line::Whole(Bytes::copy_from_slice(record));
            let append = Append::continuing(head, Harness::from("claude-code"), vec![line]);
            let Appended::Committed(next) = log.append(&stream, append, &RedactSecret).unwrap()
            else {
                panic!("not committed");
            };
            head = next;
        }
        log.train(0, 1 << 20).unwrap().expect("trained");

        let dictionary: Vec<u8> = log
            .db
            .conn()
            .query_row("SELECT bytes FROM dictionaries", [], |row| row.get(0))
            .unwrap();
        let secret = SECRET.as_bytes();
        assert!(
            !dictionary
                .windows(secret.len())
                .any(|window| window == secret)
        );
        assert!(
            dictionary
                .windows(PLACEHOLDER.len())
                .any(|window| window == PLACEHOLDER)
        );
    }

    #[test]
    fn a_damaged_latest_dictionary_is_not_compressed_with() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        drop(SqliteLog::create(&path, TopicId([1; 16])).unwrap());
        add_dictionary(&path, 1, &RECORD.repeat(2));
        Connection::open(&path)
            .unwrap()
            .execute("UPDATE dictionaries SET bytes = zeroblob(64)", [])
            .unwrap();

        let refused = SqliteLog::open(&path).err().unwrap();
        assert!(refused.to_string().contains("digest"), "{refused}");
    }

    #[test]
    fn lines_are_stored_compressed_only_when_smaller() {
        let mut log = in_memory();
        let repetitive = Bytes::from(br#"{"type":"user","cwd":"/home/a"}"#.repeat(64));
        let short = Bytes::from_static(b"x\n");
        push(
            &mut log,
            &stream(1, "a"),
            "claude-code",
            &[&repetitive, &short],
        );

        let stored: Vec<(Codec, usize)> = log
            .db
            .conn()
            .prepare("SELECT codec, dictionary, length(bytes) AS len FROM entries ORDER BY lsn")
            .unwrap()
            .query_map([], |row| Ok((row.codec()?, row.get("len")?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(stored[0].0, Codec::Zstd(None));
        assert!(stored[0].1 < repetitive.len());
        assert_eq!(stored[1], (Codec::Raw, short.len()));

        let read: Vec<Bytes> = log
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| match entry.kept {
                Kept::Whole(bytes) => bytes,
                stub @ Kept::Stub { .. } => panic!("expected a whole line, got {stub:?}"),
            })
            .collect();
        assert_eq!(read, [repetitive, short]);
    }
}
