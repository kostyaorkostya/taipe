use std::ops::Range;
use std::path::Path;

use taipe_core::log::{
    Digest, End, Entry, EntryMeta, IdentityId, LogRead, Lsn, ReadLimit, Report, Scrub, Stopped,
    StorageError, StreamId, TopicId,
};

use crate::read::LogDb;
use crate::schema;
use crate::wal::retry_recovery;

/// [`LogRead`] over a read-only connection to a topic's SQLite database.
///
/// Each reading thread opens its own; a [`SqliteLog`](crate::SqliteLog)
/// must have created the database first.
pub struct SqliteReader {
    db: LogDb,
}

impl SqliteReader {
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

    /// # Errors
    ///
    /// Returns [`StorageError`] if the database does not exist, cannot be
    /// opened, or has a schema other than the current one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref();
        retry_recovery(|| {
            Ok(Self {
                db: LogDb::new(schema::LOG.open_read_only(path)?)?,
            })
        })
    }

    /// Returns a number that changes whenever another connection commits to
    /// the log.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be read.
    pub fn data_version(&self) -> Result<u64, StorageError> {
        retry_recovery(|| -> Result<u64, StorageError> {
            Ok(self
                .db
                .conn()
                .pragma_query_value(None, "data_version", |row| row.get(0))
                .map_err(crate::error::Error::from)?)
        })
    }

    /// Returns how many streams the log holds of each identity that has
    /// any, in the order of their ids.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database cannot be read.
    pub fn streams(&self) -> Result<Vec<(IdentityId, u64)>, StorageError> {
        retry_recovery(|| -> Result<_, StorageError> {
            let read = || -> rusqlite::Result<Vec<(IdentityId, u64)>> {
                self.db
                    .conn()
                    .prepare_cached(
                        "SELECT identity, count(*) AS streams FROM streams
                         GROUP BY identity ORDER BY identity",
                    )?
                    .query_map([], |row| {
                        Ok((IdentityId(row.get("identity")?), row.get("streams")?))
                    })?
                    .collect()
            };
            Ok(read().map_err(crate::error::Error::from)?)
        })
    }
}

impl LogRead for SqliteReader {
    fn topic(&self) -> TopicId {
        self.db.topic()
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        retry_recovery(|| self.db.read(from, limit))
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        retry_recovery(|| self.db.read_stream(stream, generation, seqs.clone()))
    }

    fn end(&self) -> Result<End, StorageError> {
        retry_recovery(|| self.db.end())
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        retry_recovery(|| self.db.stopped())
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        retry_recovery(|| self.db.topic_chain(lsn))
    }

    fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
        retry_recovery(|| self.db.chains_after(after, limit))
    }
}

impl Scrub for SqliteReader {
    fn scrub(&self) -> Result<Report, StorageError> {
        retry_recovery(|| self.db.scrub())
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use rusqlite::Connection;
    use taipe_core::log::backend::Commit;
    use taipe_core::log::conformance::{push, restart, stream};
    use taipe_core::log::{
        Digest, End, Entry, EntryMeta, Head, IdentityId, Kept, LogRead, LogWrite, Lsn, ProblemKind,
        ReadLimit, Report, Scrub, Stopped, StorageError, Stored, StreamId, TopicId, TopicProblem,
        TrainError, Trainable, Trained,
    };
    use tempfile::TempDir;

    use crate::read::TOPIC_BATCH;
    use crate::testing::{RECORD, add_dictionary, dictionaries_used, push_stub};

    use super::SqliteReader;
    use crate::SqliteLog;

    struct WriterAndReader {
        writer: SqliteLog,
        reader: SqliteReader,
        _dir: TempDir,
    }

    impl LogWrite for WriterAndReader {
        fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
            self.writer.head(stream)
        }

        fn end(&self) -> Result<End, StorageError> {
            LogWrite::end(&self.writer)
        }

        fn digests(
            &self,
            stream: &StreamId,
            generation: u32,
            offset: u64,
            count: usize,
        ) -> Result<Option<Vec<Digest>>, StorageError> {
            self.writer.digests(stream, generation, offset, count)
        }

        fn store(&mut self, commit: &Commit) -> Result<Stored, StorageError> {
            self.writer.store(commit)
        }

        fn stop(
            &mut self,
            operation: taipe_core::registry::OperationId,
        ) -> Result<Stopped, StorageError> {
            self.writer.stop(operation)
        }

        fn resume(&mut self) -> Result<(), StorageError> {
            self.writer.resume()
        }

        fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
            LogWrite::stopped(&self.writer)
        }

        fn trainable(&self) -> Result<Trainable, StorageError> {
            self.writer.trainable()
        }

        fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
            self.writer.train(trained, sample)
        }
    }

    impl LogRead for WriterAndReader {
        fn topic(&self) -> TopicId {
            self.reader.topic()
        }

        fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
            self.reader.read(from, limit)
        }

        fn read_stream(
            &self,
            stream: &StreamId,
            generation: u32,
            seqs: Range<u64>,
        ) -> Result<Vec<EntryMeta>, StorageError> {
            self.reader.read_stream(stream, generation, seqs)
        }

        fn end(&self) -> Result<End, StorageError> {
            LogRead::end(&self.reader)
        }

        fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
            LogRead::stopped(&self.reader)
        }

        fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
            self.reader.topic_chain(lsn)
        }

        fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
            self.reader.chains_after(after, limit)
        }
    }

    impl Scrub for WriterAndReader {
        fn scrub(&self) -> Result<Report, StorageError> {
            self.reader.scrub()
        }
    }

    fn writer_and_reader() -> WriterAndReader {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let writer = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        let reader = SqliteReader::open(&path).unwrap();
        WriterAndReader {
            writer,
            reader,
            _dir: dir,
        }
    }

    taipe_core::log_conformance!(writer_and_reader);

    #[test]
    fn streams_are_counted_by_identity_in_the_order_of_their_ids() {
        let mut both = writer_and_reader();
        assert_eq!(both.reader.streams().unwrap(), []);
        push(&mut both, &stream(2, "a"), "h", &["one\n"]);
        push(&mut both, &stream(1, "a"), "h", &["two\n"]);
        push(&mut both, &stream(2, "b"), "h", &["three\n"]);
        restart(&mut both, &stream(2, "b"), "h", &["four\n"]);
        assert_eq!(
            both.reader.streams().unwrap(),
            [(IdentityId([1; 16]), 1), (IdentityId([2; 16]), 2)]
        );
    }

    #[test]
    fn missing_database_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.sqlite");
        assert!(SqliteReader::open(&path).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn database_without_schema_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.sqlite");
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE unrelated (x INTEGER);")
            .unwrap();
        assert!(SqliteReader::open(&path).is_err());
    }

    #[test]
    fn connection_rejects_writes() {
        let both = writer_and_reader();
        assert!(
            both.reader
                .db
                .conn()
                .execute("DELETE FROM entries", [])
                .is_err()
        );
    }

    /// Scrubs a topic holding generation 0 (two raw lines and one compressed
    /// line) and generation 1 (one line, then a stub with two chaining
    /// values) after running `damage` on it.
    fn report_after(damage: &str) -> Report {
        let (_dir, reader) = reader_after(damage);
        reader.scrub().unwrap()
    }

    /// Returns a reader of the topic [`report_after`] scrubs, after running
    /// `damage` on it.
    fn reader_after(damage: &str) -> (TempDir, SqliteReader) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let repetitive = br#"{"type":"user","cwd":"/home/a"}"#.repeat(64);
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        let stream = stream(1, "a");
        push(
            &mut log,
            &stream,
            "claude-code",
            &[b"one\n", b"two\n", &repetitive[..]],
        );
        let head = restart(&mut log, &stream, "claude-code", &[b"four\n"]);
        push_stub(&mut log, &stream, head);
        drop(log);

        Connection::open(&path)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        drop(SqliteLog::open(&path).unwrap());
        let reader = SqliteReader::open(&path).unwrap();
        (dir, reader)
    }

    fn scrub_after(damage: &str) -> Vec<ProblemKind> {
        report_after(damage)
            .problems
            .into_iter()
            .map(|p| p.kind)
            .collect()
    }

    #[test]
    fn scrub_of_an_undamaged_file_is_clean() {
        let report = report_after("");
        assert_eq!(report.problems, []);
        assert_eq!(report.topic_problems, []);
    }

    #[test]
    fn scrub_finds_a_tampered_topic_chain() {
        let report = report_after("UPDATE entries SET topic_chain = zeroblob(32) WHERE lsn = 2");
        assert_eq!(report.problems, []);
        assert_eq!(
            report.topic_problems,
            [
                TopicProblem::Chain { lsn: Lsn(2) },
                TopicProblem::Chain { lsn: Lsn(3) },
            ]
        );
    }

    #[test]
    fn scrub_finds_a_deleted_lsn_in_the_topic_chain() {
        let report = report_after("DELETE FROM entries WHERE lsn = 2");
        assert_eq!(
            report.topic_problems,
            [
                TopicProblem::Gap {
                    expected: Lsn(2),
                    found: Lsn(3)
                },
                TopicProblem::Chain { lsn: Lsn(3) },
            ]
        );
    }

    #[test]
    fn scrub_carries_the_topic_chain_across_batches() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        let count = usize::try_from(TOPIC_BATCH).unwrap() + 5;
        let lines = Vec::from_fn(count, |i| format!("{i}\n").into_bytes());
        let lines: Vec<&[u8]> = lines.iter().map(Vec::as_slice).collect();
        push(&mut log, &stream(1, "a"), "claude-code", &lines);
        drop(log);

        let reader = SqliteReader::open(&path).unwrap();
        assert_eq!(reader.scrub().unwrap().topic_problems, []);
        drop(reader);

        let beyond = u64::try_from(TOPIC_BATCH).unwrap() + 3;
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE entries SET topic_chain = zeroblob(32) WHERE lsn = ?1",
                [beyond],
            )
            .unwrap();
        drop(SqliteLog::open(&path).unwrap());
        let report = SqliteReader::open(&path).unwrap().scrub().unwrap();
        assert_eq!(
            report.topic_problems,
            [
                TopicProblem::Chain { lsn: Lsn(beyond) },
                TopicProblem::Chain {
                    lsn: Lsn(beyond + 1)
                },
            ]
        );
    }

    #[test]
    fn scrub_finds_rotted_bytes() {
        assert_eq!(
            scrub_after(
                "UPDATE entries SET bytes = CAST('twO' || char(10) AS BLOB)
                 WHERE generation = 0 AND seq = 1"
            ),
            [ProblemKind::StoredDigest { seq: 1 }]
        );
    }

    #[test]
    fn scrub_finds_a_stub_whose_stored_chaining_values_changed() {
        for damage in [
            "UPDATE entries SET chaining_values = zeroblob(64) WHERE suffix_len IS NOT NULL",
            "UPDATE entries SET chaining_values = zeroblob(32) WHERE suffix_len IS NOT NULL",
        ] {
            assert_eq!(
                scrub_after(damage),
                [ProblemKind::Digest { seq: 1 }],
                "{damage}"
            );
        }
    }

    #[test]
    fn scrub_reports_an_undecodable_row_and_keeps_going() {
        let problems = scrub_after(
            "UPDATE entries SET bytes = x'28b52ffd00' WHERE generation = 0 AND seq = 2",
        );
        assert!(
            matches!(problems[..], [ProblemKind::Unreadable { seq: 2, .. }]),
            "{problems:?}"
        );
    }

    #[test]
    fn an_entry_whose_bytes_do_not_decode_reads_as_lost() {
        let (_dir, healthy) = reader_after("");
        let (_dir, damaged) = reader_after(
            "UPDATE entries SET bytes = x'28b52ffd00' WHERE generation = 0 AND seq = 2",
        );
        let mut expected = healthy.read(Lsn(0), ReadLimit::UNLIMITED).unwrap();
        assert!(matches!(expected[2].kept, Kept::Whole(_)));
        expected[2].kept = Kept::Lost {
            stored_digest: expected[2].stored_digest,
        };
        assert_eq!(
            damaged.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(),
            expected
        );
    }

    #[test]
    fn scrub_reports_a_frame_claiming_more_than_its_line() {
        let problems = scrub_after(
            "UPDATE entries SET bytes = x'28b52ffde00000000000200000010000'
             WHERE generation = 0 AND seq = 2",
        );
        assert!(
            matches!(problems[..], [ProblemKind::Unreadable { seq: 2, .. }]),
            "{problems:?}"
        );
    }

    #[test]
    fn scrub_finds_a_deleted_entry() {
        let problems = scrub_after("DELETE FROM entries WHERE generation = 0 AND seq = 1");
        assert!(
            matches!(
                problems[..],
                [
                    ProblemKind::Seq {
                        expected: 1,
                        found: 2
                    },
                    ProblemKind::Offset { seq: 2, .. },
                    ProblemKind::Head { .. },
                ]
            ),
            "{problems:?}"
        );
    }

    #[test]
    fn scrub_finds_a_forged_head() {
        let problems = scrub_after("UPDATE heads SET chain = zeroblob(32) WHERE generation = 1");
        assert!(
            matches!(problems[..], [ProblemKind::Head { .. }]),
            "{problems:?}"
        );
    }

    fn log_with_dictionaries(path: &std::path::Path) -> Vec<Entry> {
        let line = [RECORD, b"\n"].concat().repeat(3);
        let stream = stream(1, "a");
        push(
            &mut SqliteLog::create(path, TopicId([1; 16])).unwrap(),
            &stream,
            "claude-code",
            &[&line],
        );
        for (trained, copies) in [(1, 2), (2, 4)] {
            add_dictionary(path, trained, &RECORD.repeat(copies));
            push(
                &mut SqliteLog::open(path).unwrap(),
                &stream,
                "claude-code",
                &[&line, &line],
            );
        }
        SqliteLog::open(path)
            .unwrap()
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
    }

    #[test]
    fn a_reader_decodes_across_dictionaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let written = log_with_dictionaries(&path);
        assert_eq!(
            dictionaries_used(&Connection::open(&path).unwrap()),
            [None, Some(1), Some(1), Some(2), Some(2)]
        );

        drop(SqliteLog::open(&path).unwrap());
        let reader = SqliteReader::open(&path).unwrap();
        assert_eq!(reader.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(), written);
        assert_eq!(
            reader.read(Lsn(4), ReadLimit::entries(1)).unwrap(),
            written[3..4]
        );
        assert_eq!(
            reader.read(Lsn(2), ReadLimit::entries(1)).unwrap(),
            written[1..2]
        );
    }

    #[test]
    fn scrub_reports_a_damaged_dictionary_once_and_its_entries_read_as_lost() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let written = log_with_dictionaries(&path);
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE dictionaries SET bytes = zeroblob(length(bytes)) WHERE id = 1",
                [],
            )
            .unwrap();

        drop(SqliteLog::open(&path).unwrap());
        let reader = SqliteReader::open(&path).unwrap();
        let report = reader.scrub().unwrap();
        assert_eq!(report.problems, []);
        assert_eq!(report.topic_problems, [TopicProblem::Dictionary { id: 1 }]);
        assert_eq!(report.entries, 5);
        let lost = |entry: &Entry| Entry {
            kept: Kept::Lost {
                stored_digest: entry.stored_digest,
            },
            ..entry.clone()
        };
        assert_eq!(
            reader.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(),
            [
                written[0].clone(),
                lost(&written[1]),
                lost(&written[2]),
                written[3].clone(),
                written[4].clone(),
            ]
        );
    }

    #[test]
    fn scrub_finds_a_missing_generation() {
        assert_eq!(
            scrub_after(
                "DELETE FROM entries WHERE generation = 0;
                 DELETE FROM heads WHERE generation = 0;"
            ),
            [ProblemKind::MissingGeneration]
        );
    }
}
