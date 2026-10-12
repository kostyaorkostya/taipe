use std::ops::Range;
use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use taipe_core::log::{
    Digest, Entry, LogRead, Lsn, ReadLimit, Report, Scrub, StorageError, StreamId,
};

use crate::error::Result;
use crate::log::BUSY_TIMEOUT;
use crate::read::Reads;
use crate::schema;

/// [`LogRead`] over a read-only connection to a topic's SQLite database.
///
/// Each reading thread opens its own; a [`SqliteLog`](crate::SqliteLog)
/// must have created the database first.
pub struct SqliteReader {
    conn: Connection,
    reads: Reads,
}

impl SqliteReader {
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database does not exist, cannot be
    /// opened, or has a schema other than the current one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self::open_read_only(path.as_ref())?)
    }

    fn open_read_only(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        schema::check(&conn)?;
        let reads = Reads::new(&conn)?;
        Ok(Self { conn, reads })
    }
}

impl LogRead for SqliteReader {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        Ok(self.reads.read(&self.conn, from, limit)?)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        Ok(self
            .reads
            .read_stream(&self.conn, stream, generation, seqs)?)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        Ok(self.reads.topic_chain(&self.conn, lsn)?)
    }
}

impl Scrub for SqliteReader {
    fn scrub(&self) -> Result<Report, StorageError> {
        Ok(self.reads.scrub(&self.conn)?)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use bytes::Bytes;
    use rusqlite::Connection;
    use taipe_core::log::{
        Append, AppendError, Appended, Digest, Entry, Harness, Head, IdentityId, Line, LogRead,
        LogWrite, Lsn, ProblemKind, ReadLimit, Report, Scrub, StorageError, StreamId, TopicProblem,
    };
    use tempfile::TempDir;

    use crate::read::TOPIC_BATCH;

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

        fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, AppendError> {
            self.writer.append(stream, append)
        }
    }

    impl LogRead for WriterAndReader {
        fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
            self.reader.read(from, limit)
        }

        fn read_stream(
            &self,
            stream: &StreamId,
            generation: u32,
            seqs: Range<u64>,
        ) -> Result<Vec<Entry>, StorageError> {
            self.reader.read_stream(stream, generation, seqs)
        }

        fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
            self.reader.topic_chain(lsn)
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
        let writer = SqliteLog::open(&path).unwrap();
        let reader = SqliteReader::open(&path).unwrap();
        WriterAndReader {
            writer,
            reader,
            _dir: dir,
        }
    }

    taipe_core::log_conformance!(writer_and_reader);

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
        assert!(both.reader.conn.execute("DELETE FROM entries", []).is_err());
    }

    fn whole(lines: &[&[u8]]) -> Vec<Line> {
        lines
            .iter()
            .map(|line| Line::Whole(Bytes::copy_from_slice(line)))
            .collect()
    }

    fn append(log: &mut SqliteLog, generation: u32, lines: &[&[u8]], before: Option<Head>) {
        let stream = StreamId::new(IdentityId(1), "a");
        let base = before.unwrap_or(Head::empty(generation));
        let after = base
            .chain
            .link_lines(lines.iter().map(|line| Digest::of(line)));
        let append = Append {
            harness: Harness::from("claude-code"),
            generation,
            start: base.end,
            before: base.chain,
            after,
            lines: whole(lines),
        };
        assert!(matches!(
            log.append(&stream, append).unwrap(),
            Appended::Committed(_)
        ));
    }

    /// Scrubs a topic holding generation 0 (two raw lines and one compressed
    /// line) and generation 1 (one line) after running `damage` on it.
    fn report_after(damage: &str) -> Report {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let repetitive = br#"{"type":"user","cwd":"/home/a"}"#.repeat(64);
        let mut log = SqliteLog::open(&path).unwrap();
        append(&mut log, 0, &[b"one\n", b"two\n", &repetitive], None);
        append(&mut log, 1, &[b"four\n"], None);
        drop(log);

        Connection::open(&path)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        SqliteReader::open(&path).unwrap().scrub().unwrap()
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
        let mut log = SqliteLog::open(&path).unwrap();
        let count = usize::try_from(TOPIC_BATCH).unwrap() + 5;
        let lines: Vec<Vec<u8>> = (0..count).map(|i| format!("{i}\n").into_bytes()).collect();
        let lines: Vec<&[u8]> = lines.iter().map(Vec::as_slice).collect();
        append(&mut log, 0, &lines, None);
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
