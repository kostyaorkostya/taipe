use std::ops::Range;
use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use taipe_core::log::{Entry, LogRead, Lsn, StorageError, StreamId};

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

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use rusqlite::Connection;
    use taipe_core::log::{
        Append, AppendError, Appended, Entry, Head, LogRead, LogWrite, Lsn, StorageError, StreamId,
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
}
