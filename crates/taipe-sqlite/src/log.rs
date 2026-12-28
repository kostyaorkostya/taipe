use std::borrow::Cow;
use std::ops::Range;
use std::path::Path;

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, named_params};
use taipe_core::Beat;
use taipe_core::index::Timestamp;
use taipe_core::log::backend::Commit;
use taipe_core::log::{
    Digest, End, Entry, EntryMeta, Harness, Head, IdentityStreams, Kept, LogRead, LogWrite, Lsn,
    ReadLimit, Report, Scrub, Stopped, StorageError, Stored, StreamId, TopicId, TrainError,
    Trainable, Trained,
};
use taipe_core::registry::OperationId;
use tracing::warn;

use crate::checkpoint::{self, CheckpointMode, WalCheckpoint};
use crate::codec::{Codec, DictionaryId, Encoder};
use crate::error::Result;
use crate::read::LogDb;
use crate::sample::Sample;
use crate::schema;
use crate::sql::RowExt;

/// An entry's `bytes`, before they are encoded, `suffix_len` and
/// `chaining_values` columns.
type Columns<'k> = (Option<Cow<'k, [u8]>>, Option<u64>, Option<&'k [u8]>);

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

    /// Opens the log at `path` as [`open`](Self::open) does, refusing one
    /// that holds another topic's log than `topic`'s.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if it cannot be opened or holds another
    /// topic's log.
    pub fn open_for(path: &Path, topic: TopicId) -> Result<Self, StorageError> {
        let log = Self::open(path)?;
        if log.topic() != topic {
            return Err(StorageError::new(format!(
                "{} holds the log of another topic",
                path.display()
            )));
        }
        Ok(log)
    }

    fn new(conn: Connection) -> Result<Self> {
        let db = LogDb::new(conn)?;
        let mut log = Self {
            db,
            encoder: Encoder::new()?,
        };
        let loaded = log.db.latest_dictionary().and_then(|latest| match latest {
            Some((id, dictionary)) => log.encoder.set_dictionary(id, &dictionary),
            None => Ok(()),
        });
        if let Err(error) = loaded {
            log.report_failed_load(&error);
        }
        Ok(log)
    }

    /// Has the log's statements, and its scrubs and samples at each row,
    /// beat `beat`.
    pub(crate) fn beat_with(
        &mut self,
        beat: Arc<dyn Beat + Send + Sync>,
    ) -> Result<(), StorageError> {
        Ok(self.db.beat_with(beat)?)
    }

    fn report_failed_load(&self, error: &io::Error) {
        warn!(topic = %self.db.topic(), %error, "cannot load the log's dictionary");
    }

    /// Copies committed pages from the WAL back into the database, returning
    /// `None` if the database is not in WAL mode.
    ///
    /// A [`CheckpointMode::Full`] or [`CheckpointMode::Truncate`] can block
    /// this connection, and so the writer, for up to the busy timeout while
    /// readers finish.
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

    fn store_commit(&mut self, commit: &Commit, at: Timestamp) -> Result<Stored> {
        let writer = Writer::begin(&mut self.db)?;
        let stored = writer.store(&mut self.encoder, commit, at)?;
        if let Stored::Committed { .. } = stored {
            writer.commit()?;
        }
        Ok(stored)
    }

    fn stored_digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<Digest>>> {
        let conn = self.db.conn();
        let Some(stream_row) = conn.stream_row(stream)? else {
            return Ok(None);
        };
        let rows: Vec<(u64, Digest)> = conn
            .prepare_cached(
                "SELECT offset, digest FROM entries
                 WHERE stream = :stream AND generation = :generation AND offset >= :offset
                 ORDER BY offset
                 LIMIT :count",
            )?
            .query_map(
                named_params! {
                    ":stream": stream_row,
                    ":generation": generation,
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

    /// Records the log's end as where its writer stopped for `operation`,
    /// reading the end in the same transaction.
    fn record_stop(&mut self, operation: OperationId) -> Result<Stopped> {
        let seed = self.db.seed();
        let tx = self
            .db
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let stopped = Stopped {
            end: LogDb::end_of(&tx, seed)?,
            operation,
        };
        tx.prepare_cached(
            "UPDATE topic
             SET stopped_lsn = :lsn, stopped_chain = :chain, stopped_operation = :operation",
        )?
        .execute(named_params! {
            ":lsn": stopped.end.lsn.0,
            ":chain": stopped.end.topic_chain.as_bytes(),
            ":operation": stopped.operation.0,
        })?;
        tx.commit()?;
        Ok(stopped)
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

    /// Keeps `dictionary` and compresses the lines stored from now on with
    /// it, or with none if it cannot be loaded.
    fn insert_dictionary(&mut self, trained: u64, dictionary: &[u8]) -> Result<()> {
        let id: DictionaryId = self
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
            )?;
        if let Err(error) = self.encoder.set_dictionary(id, dictionary) {
            self.report_failed_load(&error);
        }
        Ok(())
    }
}

impl LogWrite for SqliteLog {
    /// Checkpoints the whole WAL, which syncs it first. A passive checkpoint
    /// would not: SQLite syncs the WAL only when it copies frames, and a
    /// reader can keep it from copying any.
    fn sync(&mut self) -> Result<(), StorageError> {
        match self.checkpoint(CheckpointMode::Full)? {
            Some(WalCheckpoint {
                completed: false, ..
            }) => Err(StorageError::new(
                "readers kept the log from checkpointing, so it is not synced",
            )),
            Some(_) | None => Ok(()),
        }
    }

    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.stored_head(stream)?)
    }

    fn end(&self) -> Result<End, StorageError> {
        LogRead::end(&self.db)
    }

    fn digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<Digest>>, StorageError> {
        Ok(self.stored_digests(stream, generation, offset, count)?)
    }

    fn store(&mut self, commit: &Commit, at: Timestamp) -> Result<Stored, StorageError> {
        Ok(self.store_commit(commit, at)?)
    }

    fn stop(&mut self, operation: OperationId) -> Result<Stopped, StorageError> {
        Ok(self.record_stop(operation)?)
    }

    fn resume(&mut self) -> Result<(), StorageError> {
        self.db
            .conn()
            .prepare_cached(
                "UPDATE topic
                 SET stopped_lsn = NULL, stopped_chain = NULL, stopped_operation = NULL",
            )
            .and_then(|mut statement| statement.execute([]))
            .map_err(crate::error::Error::from)?;
        Ok(())
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        LogRead::stopped(&self.db)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(self.stored_trainable()?)
    }

    /// Trains a zstd dictionary and compresses the lines appended from now
    /// on with it.
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
        let trainable = self.stored_trainable()?;
        if LogRead::stopped(&self.db)?.is_some() || !trainable.trains_at(trained) {
            return Ok(None);
        }
        let mut taken = Sample::new(sample, trainable);
        self.db.fill(&mut taken)?;
        let (dictionary, trained) = taken.train()?;
        self.insert_dictionary(trainable.bytes, &dictionary)?;
        Ok(Some(trained))
    }
}

impl LogRead for SqliteLog {
    fn topic(&self) -> TopicId {
        self.db.topic()
    }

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

    fn end(&self) -> Result<End, StorageError> {
        LogRead::end(&self.db)
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        LogRead::stopped(&self.db)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.db.topic_chain(lsn)
    }

    fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
        self.db.chains_after(after, limit)
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        self.db.streams(after, limit)
    }

    fn identities(&self) -> Result<Vec<IdentityStreams>, StorageError> {
        self.db.identities()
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
                    ":path": &stream.path[..],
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

    /// Stores `commit` if the log ends where it continues and each of its
    /// streams is at the head it names, reading both inside the transaction
    /// rather than from a cache, so a rolled-back append leaves nothing ahead
    /// of the database.
    fn store(&self, encoder: &mut Encoder, commit: &Commit, at: Timestamp) -> Result<Stored> {
        if let Some(stopped) = LogDb::stopped_on(&self.tx)? {
            return Ok(Stored::Stopped(stopped));
        }
        let end = LogDb::end_of(&self.tx, self.seed)?;
        if end != commit.after() {
            return Ok(Stored::Moved(end));
        }
        let mut streams = HashMap::new();
        for (stream, at) in commit.streams() {
            let row = self.tx.stream_row(stream)?;
            let head = match row {
                Some(row) => self.tx.current_head(row)?,
                None => None,
            };
            if head != at {
                return Ok(Stored::HeadMoved);
            }
            if let Some(row) = row {
                streams.insert(stream, row);
            }
        }
        self.store_heads(commit, &mut streams, at)?;

        let mut harnesses = HashMap::new();
        let mut insert = self.tx.prepare_cached(
            "INSERT INTO entries
                 (lsn, stream, generation, seq, offset, harness, stored, digest, codec,
                  dictionary, bytes, suffix_len, redacted_len, chaining_values, len,
                  stored_digest, topic_chain)
             VALUES (:lsn, :stream, :generation, :seq, :offset, :harness, :stored, :digest,
                     :codec, :dictionary, :bytes, :suffix_len, :redacted_len, :chaining_values,
                     :len, :stored_digest, :topic_chain)",
        )?;
        let mut trainable = 0;
        let mut stored_bytes = 0;
        for entry in commit.entries() {
            let leaf = entry.leaf;
            let harness = if let Some(&row) = harnesses.get(leaf.harness) {
                row
            } else {
                let row = self.harness_row(leaf.harness)?;
                harnesses.insert(leaf.harness, row);
                row
            };
            trainable += entry.kept.trainable();
            let (kept, suffix_len, chaining_values) = Self::columns(entry.kept);
            let stored = kept
                .as_deref()
                .map(|kept| encoder.encode(kept))
                .transpose()?;
            let codec = stored.as_ref().map(|stored| stored.codec);
            stored_bytes += stored
                .as_ref()
                .map_or(0, |stored| stored.bytes.len() as u64);
            insert.execute(named_params! {
                ":lsn": entry.lsn.0,
                ":topic_chain": entry.topic_chain.as_bytes(),
                ":stream": streams[leaf.stream],
                ":generation": leaf.generation,
                ":seq": leaf.seq,
                ":offset": leaf.offset,
                ":harness": harness,
                ":stored": entry.stored.0,
                ":digest": leaf.digest.as_bytes(),
                ":codec": codec,
                ":dictionary": codec.and_then(Codec::dictionary),
                ":bytes": stored.as_ref().map(|stored| stored.bytes.as_ref()),
                ":suffix_len": suffix_len,
                ":redacted_len": leaf.redacted.then(|| entry.kept.len()),
                ":chaining_values": chaining_values,
                ":len": leaf.len,
                ":stored_digest": (leaf.stored_digest != leaf.digest)
                    .then_some(leaf.stored_digest.as_bytes()),
            })?;
        }
        self.tx
            .prepare_cached("UPDATE topic SET trainable = trainable + :trainable")?
            .execute(named_params! { ":trainable": trainable })?;
        Ok(Stored::Committed {
            end: commit.end(),
            stored_bytes,
        })
    }

    /// Writes the head of each generation `commit` leaves, appended at `at`,
    /// adding to `streams` the row of each stream it inserts or finds.
    fn store_heads<'m>(
        &self,
        commit: &'m Commit,
        streams: &mut HashMap<&'m StreamId, i64>,
        at: Timestamp,
    ) -> Result<()> {
        for (stream, head) in commit.heads() {
            let row = if let Some(&row) = streams.get(stream) {
                row
            } else {
                let row = match self.tx.stream_row(stream)? {
                    Some(row) => row,
                    None => self.insert_stream(stream)?,
                };
                streams.insert(stream, row);
                row
            };
            self.tx
                .prepare_cached(
                    "INSERT INTO heads (stream, generation, end, seq, chain, appended)
                     VALUES (:stream, :generation, :end, :seq, :chain, :appended)
                     ON CONFLICT (stream, generation) DO UPDATE
                     SET end = excluded.end, seq = excluded.seq, chain = excluded.chain,
                         appended = excluded.appended",
                )?
                .execute(named_params! {
                    ":stream": row,
                    ":generation": head.generation,
                    ":end": head.end,
                    ":seq": head.seq,
                    ":chain": head.chain.as_bytes(),
                    ":appended": at.0,
                })?;
        }
        Ok(())
    }

    /// Returns what an entry's `bytes`, `suffix_len` and `chaining_values`
    /// columns hold of `kept`, before `bytes` is encoded.
    fn columns(kept: &Kept) -> Columns<'_> {
        match kept {
            Kept::Whole(bytes) => (Some(Cow::Borrowed(bytes.as_ref())), None, None),
            Kept::Stub {
                prefix,
                suffix,
                chaining_values,
            } => (
                Some(Cow::Owned([prefix.as_ref(), suffix.as_ref()].concat())),
                Some(suffix.len() as u64),
                (!chaining_values.is_empty()).then_some(chaining_values.as_ref()),
            ),
            Kept::Lost { .. } => (None, None, None),
        }
    }

    fn insert_stream(&self, stream: &StreamId) -> rusqlite::Result<i64> {
        self.tx
            .prepare_cached("INSERT INTO streams (identity, path) VALUES (:identity, :path)")?
            .insert(named_params! {
                ":identity": stream.identity.0,
                ":path": &stream.path[..],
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

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rusqlite::Connection;
    use taipe_core::log::{
        Append, Digest, Harness, Kept, Line, LogRead, LogWrite, Lsn, PLACEHOLDER, ReadLimit, Scrub,
        TopicId,
    };

    use taipe_core::log::conformance::{
        APPENDED, MIB, RedactSecret, SECRET, push, records, stream,
    };

    use super::SqliteLog;
    use crate::SqliteReader;
    use crate::codec::Codec;
    use crate::sql::RowExt;
    use crate::testing::{RECORD, add_dictionary, dictionaries_used, kept, push_stub, reported};

    fn in_memory() -> SqliteLog {
        SqliteLog::create_in_memory(TopicId([1; 16])).expect("open in-memory log")
    }

    taipe_core::log_conformance!(in_memory);

    #[test]
    fn the_chains_past_an_lsn_seek_the_entries_by_lsn() {
        let log = in_memory();
        let plan: Vec<String> = log
            .db
            .conn()
            .prepare(&format!("EXPLAIN QUERY PLAN {}", crate::read::CHAINS_AFTER))
            .unwrap()
            .query_map(
                rusqlite::named_params! { ":after": 0, ":limit": 1 },
                |row| row.get(3),
            )
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let plan = plan.join("; ");
        assert!(
            plan.contains("USING INTEGER PRIMARY KEY (rowid>?)"),
            "{plan}"
        );
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }

    #[test]
    fn the_schema_refuses_chaining_values_that_do_not_fit_their_row() {
        let mut log = in_memory();
        let s = stream(1, "a");
        let head = push(&mut log, &s, "claude-code-cli", &["one\n"]);
        push_stub(&mut log, &s, head);
        let stub_row = "WHERE suffix_len IS NOT NULL";
        for damage in [
            format!("UPDATE entries SET chaining_values = zeroblob(31) {stub_row}"),
            format!("UPDATE entries SET chaining_values = zeroblob(0) {stub_row}"),
            format!("UPDATE entries SET chaining_values = NULL {stub_row}"),
            format!("UPDATE entries SET redacted_len = 2048 {stub_row}"),
            "UPDATE entries SET chaining_values = zeroblob(32) WHERE suffix_len IS NULL".to_owned(),
        ] {
            let refused = log.db.conn().execute(&damage, []).unwrap_err();
            assert_eq!(
                refused.sqlite_error_code(),
                Some(rusqlite::ErrorCode::ConstraintViolation),
                "{damage}"
            );
        }
        assert_eq!(log.scrub().unwrap().problems, []);
    }

    #[test]
    fn reopened_file_keeps_entries_and_heads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        let head = push(&mut log, &stream, "claude-code-cli", &["one\n"]);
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

    #[test]
    fn a_reopened_log_compresses_with_its_latest_dictionary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let line = [RECORD, b"\n"].concat().repeat(3);
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        push(&mut log, &stream, "claude-code-cli", &[&line]);
        drop(log);
        add_dictionary(&path, 1, &RECORD.repeat(2));
        add_dictionary(&path, 2, &RECORD.repeat(4));

        let mut log = SqliteLog::open(&path).unwrap();
        push(&mut log, &stream, "claude-code-cli", &[&line[..], b"x\n"]);
        assert_eq!(dictionaries_used(log.db.conn()), [None, Some(2), None]);
        let line = Bytes::from(line);
        assert_eq!(
            kept(&log),
            [
                Kept::Whole(line.clone()),
                Kept::Whole(line),
                Kept::Whole(Bytes::from_static(b"x\n"))
            ]
        );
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
    fn an_append_reports_the_bytes_its_rows_hold_once_compressed() {
        let stream = stream(1, "a");
        let mut log = in_memory();
        let head = push(&mut log, &stream, "claude-code-cli", &records(0, 400));
        log.train(0, MIB).unwrap().expect("trained");
        let lines = records(400, 100)
            .into_iter()
            .map(|line| Line::Whole(Bytes::from(line)))
            .collect();
        let append = Append::continuing(head, Harness::from("claude-code-cli"), lines);
        let (_, added) = log
            .append(&stream, append, &RedactSecret, APPENDED)
            .unwrap();
        assert_eq!(added.stored_bytes, stored_bytes(&log, 400));
        assert!(added.stored_bytes < added.line_bytes);
    }

    #[test]
    fn lines_appended_after_training_are_smaller_and_read_back_whole() {
        let stream = stream(1, "a");
        let mut trained = in_memory();
        let mut untrained = in_memory();
        for log in [&mut trained, &mut untrained] {
            push(log, &stream, "claude-code-cli", &records(0, 400));
        }
        trained.train(0, MIB).unwrap().expect("trained");
        for log in [&mut trained, &mut untrained] {
            push(log, &stream, "claude-code-cli", &records(400, 100));
        }

        assert_eq!(dictionaries_used(trained.db.conn())[400..], [Some(1); 100]);
        assert!(stored_bytes(&trained, 400) < stored_bytes(&untrained, 400) * 3 / 4);
        let written: Vec<Kept> = records(0, 500)
            .into_iter()
            .map(|record| Kept::Whole(Bytes::from(record)))
            .collect();
        assert_eq!(kept(&trained), written);
    }

    #[test]
    fn a_dictionary_is_a_32nd_of_its_log_within_16_and_112_kib() {
        const KIB: u64 = 1 << 10;
        for count in [400, 4_000, 10_000] {
            let mut log = in_memory();
            push(
                &mut log,
                &stream(1, "a"),
                "claude-code-cli",
                &records(0, count),
            );
            let bytes = log.trainable().unwrap().bytes;
            let trained = log.train(0, 2 * MIB).unwrap().expect("trained");
            assert_eq!(
                trained.size,
                (bytes / 32).clamp(16 * KIB, 112 * KIB),
                "{bytes} bytes"
            );
        }
    }

    #[test]
    fn entries_read_back_whole_across_trained_dictionaries_in_any_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let stream = stream(1, "a");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        push(&mut log, &stream, "claude-code-cli", &records(0, 400));
        let first = log.train(0, MIB).unwrap().expect("trained");
        push(&mut log, &stream, "claude-code-cli", &records(400, 100));
        log.train(first.trained, MIB).unwrap().expect("trained");
        push(&mut log, &stream, "claude-code-cli", &records(500, 100));
        let used = dictionaries_used(log.db.conn());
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
        push(&mut log, &stream, "claude-code-cli", &secret_records);
        log.train(0, MIB).unwrap().expect("trained");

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
    fn a_log_whose_latest_dictionary_is_damaged_opens_and_compresses_with_none() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        drop(SqliteLog::create(&path, TopicId([1; 16])).unwrap());
        add_dictionary(&path, 1, &RECORD.repeat(2));
        Connection::open(&path)
            .unwrap()
            .execute("UPDATE dictionaries SET bytes = zeroblob(64)", [])
            .unwrap();

        let (mut log, reports) = reported(|| SqliteLog::open(&path).unwrap());
        assert_eq!(reports.lines().count(), 1, "{reports}");
        assert!(reports.contains("WARN"), "{reports}");
        assert!(
            reports.contains("cannot load the log's dictionary"),
            "{reports}"
        );
        assert!(reports.contains("does not match its digest"), "{reports}");
        assert!(
            reports.contains(&format!("topic={}", TopicId([1; 16]))),
            "{reports}"
        );
        assert!(!reports.contains("TopicId("), "{reports}");

        let line = [RECORD, b"\n"].concat().repeat(3);
        push(&mut log, &stream(1, "a"), "claude-code-cli", &[&line]);
        let codec: Codec = log
            .db
            .conn()
            .query_row("SELECT codec, dictionary FROM entries", [], |row| {
                row.codec()
            })
            .unwrap();
        assert_eq!(codec, Codec::Zstd(None));
        assert_eq!(kept(&log), [Kept::Whole(Bytes::from(line))]);
    }

    #[test]
    fn lines_are_stored_compressed_only_when_smaller() {
        let mut log = in_memory();
        let repetitive = Bytes::from(br#"{"type":"user","cwd":"/home/a"}"#.repeat(64));
        let short = Bytes::from_static(b"x\n");
        push(
            &mut log,
            &stream(1, "a"),
            "claude-code-cli",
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
                kept => panic!("expected a whole line, got {kept:?}"),
            })
            .collect();
        assert_eq!(read, [repetitive, short]);
    }
}
