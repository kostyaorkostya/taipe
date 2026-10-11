use std::ops::Range;
use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use taipe_core::log::{Entry, LogRead, Lsn, Report, Scrub, StorageError, StreamId};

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
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(StorageError::new)?;
        conn.busy_timeout(BUSY_TIMEOUT).map_err(StorageError::new)?;
        schema::check(&conn)?;
        Ok(Self {
            conn,
            reads: Reads::new()?,
        })
    }
}

impl LogRead for SqliteReader {
    fn read(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>, StorageError> {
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
}

impl Scrub for SqliteReader {
    fn scrub(&self) -> Result<Report, StorageError> {
        self.reads.scrub(&self.conn)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::path::PathBuf;

    use bytes::Bytes;
    use rusqlite::Connection;
    use taipe_core::log::{
        Append, AppendError, Appended, Digest, Entry, Harness, Head, IdentityId, Line, LogRead,
        LogWrite, Lsn, ProblemKind, Report, Scrub, StorageError, StreamId,
    };
    use tempfile::TempDir;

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
        fn read(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>, StorageError> {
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
        let stream = StreamId {
            identity: IdentityId(1),
            path: PathBuf::from("a"),
        };
        let base = before.unwrap_or(Head::empty(generation));
        let after = lines
            .iter()
            .fold(base.chain, |chain, line| chain.link(Digest::of(line)));
        let append = Append {
            harness: Harness(String::from("claude-code")),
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
    fn scrub_after(damage: &str) -> Vec<ProblemKind> {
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
        let report = SqliteReader::open(&path).unwrap().scrub().unwrap();
        report.problems.into_iter().map(|p| p.kind).collect()
    }

    #[test]
    fn scrub_of_an_undamaged_file_is_clean() {
        assert_eq!(scrub_after(""), []);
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
