use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use taipe_core::log::TopicId;

use crate::checkpoint::{CheckpointMode, checkpoint};
use crate::error::{Error, Result};
use crate::wal;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A database's tables, created at `version` and recognised by it through
/// `user_version`. `application_id` tells the kinds of database apart, so
/// a log is never opened as an index or the other way round.
pub struct Schema {
    kind: &'static str,
    application_id: i32,
    version: u32,
    sql: &'static str,
}

impl Schema {
    pub const fn new(
        kind: &'static str,
        application_id: [u8; 4],
        version: u32,
        sql: &'static str,
    ) -> Self {
        Self {
            kind,
            application_id: i32::from_be_bytes(application_id),
            version,
            sql,
        }
    }

    /// Opens the database at `path` in WAL mode, creating it and its tables
    /// if needed.
    pub fn open(&self, path: &Path) -> Result<Connection> {
        let mut conn = configure(wal(writer(Connection::open(path)?)?)?)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let filled = is_empty(&tx)?;
        if filled {
            self.fill(&tx, |_| Ok(()))?;
        } else {
            self.expect(&tx)?;
        }
        tx.commit()?;
        if filled {
            settle(&conn)?;
        }
        Ok(conn)
    }

    /// Creates the database at `path` in WAL mode, running `init` in the
    /// transaction that creates its tables, and refuses a database that
    /// already has tables.
    pub fn create(
        &self,
        path: &Path,
        init: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<Connection> {
        self.create_in(wal(writer(Connection::open(path)?)?)?, init)
    }

    pub fn create_in_memory(
        &self,
        init: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<Connection> {
        self.create_in(Connection::open_in_memory()?, init)
    }

    /// Opens the existing database at `path`, refusing a missing file or one
    /// that lacks this schema.
    pub fn open_existing(&self, path: &Path) -> Result<Connection> {
        let flags = OpenFlags::default() & !OpenFlags::SQLITE_OPEN_CREATE;
        let conn = configure(writer(Connection::open_with_flags(path, flags)?)?)?;
        self.expect(&conn)?;
        wal(conn)
    }

    /// Opens an existing database at `path` read-only, refusing one that
    /// lacks this schema.
    pub fn open_read_only(&self, path: &Path) -> Result<Connection> {
        let conn = wal::open_reader(path)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        self.expect(&conn)?;
        Ok(conn)
    }

    fn create_in(
        &self,
        conn: Connection,
        init: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<Connection> {
        let mut conn = configure(conn)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !is_empty(&tx)? {
            return Err(Error::Exists { kind: self.kind });
        }
        self.fill(&tx, init)?;
        tx.commit()?;
        settle(&conn)?;
        Ok(conn)
    }

    fn fill(&self, conn: &Connection, init: impl FnOnce(&Connection) -> Result<()>) -> Result<()> {
        conn.execute_batch(self.sql)?;
        init(conn)?;
        conn.pragma_update(None, "application_id", self.application_id)?;
        conn.pragma_update(None, "user_version", self.version)?;
        Ok(())
    }

    fn expect(&self, conn: &Connection) -> Result<()> {
        let found = application_id(conn)?;
        if found != self.application_id {
            return Err(Error::Application {
                kind: self.kind,
                found,
                expected: self.application_id,
            });
        }
        let found = user_version(conn)?;
        if found != self.version {
            return Err(Error::Version {
                found,
                expected: self.version,
            });
        }
        Ok(())
    }
}

/// Checkpoints a database just filled, so that its tables are in its main
/// file and synced there rather than only in a WAL that
/// `synchronous=NORMAL` does not sync on commit.
fn settle(conn: &Connection) -> Result<()> {
    checkpoint(conn, CheckpointMode::Truncate)?;
    Ok(())
}

fn configure(conn: Connection) -> Result<Connection> {
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "foreign_keys", true)?;
    Ok(conn)
}

/// Makes a read-write connection to a file keep the database's WAL files
/// when it closes, before anything can fail and close it.
fn writer(conn: Connection) -> Result<Connection> {
    wal::persist_wal(&conn)?;
    Ok(conn)
}

fn wal(conn: Connection) -> Result<Connection> {
    let mode: String =
        conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    if mode.eq_ignore_ascii_case("wal") {
        Ok(conn)
    } else {
        Err(Error::JournalMode(mode))
    }
}

fn is_empty(conn: &Connection) -> Result<bool> {
    Ok(application_id(conn)? == 0 && user_version(conn)? == 0)
}

fn application_id(conn: &Connection) -> Result<i32> {
    Ok(conn.pragma_query_value(None, "application_id", |row| row.get(0))?)
}

fn user_version(conn: &Connection) -> Result<u32> {
    Ok(conn.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

pub const LOG: Schema = Schema::new(
    "log",
    *b"tplg",
    1,
    "
CREATE TABLE harnesses (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE streams (
    id INTEGER PRIMARY KEY,
    identity BLOB NOT NULL CHECK (length(identity) = 16),
    path BLOB NOT NULL,
    UNIQUE (identity, path)
) STRICT;

CREATE TABLE heads (
    stream INTEGER NOT NULL REFERENCES streams (id),
    generation INTEGER NOT NULL,
    end INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    chain BLOB NOT NULL,
    appended INTEGER NOT NULL,
    PRIMARY KEY (stream, generation)
) STRICT, WITHOUT ROWID;

CREATE TABLE dictionaries (
    id INTEGER PRIMARY KEY,
    trained INTEGER NOT NULL UNIQUE,
    bytes BLOB NOT NULL,
    digest BLOB NOT NULL CHECK (length(digest) = 32)
) STRICT;

CREATE TABLE entries (
    lsn INTEGER PRIMARY KEY,
    stream INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    len INTEGER NOT NULL,
    harness INTEGER NOT NULL REFERENCES harnesses (id),
    stored INTEGER NOT NULL,
    digest BLOB NOT NULL,
    stored_digest BLOB,
    topic_chain BLOB NOT NULL,
    codec INTEGER,
    dictionary INTEGER REFERENCES dictionaries (id),
    bytes BLOB,
    suffix_len INTEGER,
    redacted_len INTEGER,
    chaining_values BLOB,
    CHECK (dictionary IS NULL OR codec = 1),
    CHECK ((codec IS NULL) = (bytes IS NULL)),
    CHECK (bytes IS NOT NULL OR (suffix_len IS NULL AND chaining_values IS NULL)),
    CHECK (chaining_values IS NULL
           OR (length(chaining_values) > 0 AND length(chaining_values) % 32 = 0)),
    CHECK ((chaining_values IS NOT NULL) = (suffix_len IS NOT NULL AND redacted_len IS NULL)),
    FOREIGN KEY (stream, generation) REFERENCES heads (stream, generation),
    UNIQUE (stream, generation, seq),
    UNIQUE (stream, generation, offset)
) STRICT;

CREATE TABLE topic (
    id BLOB NOT NULL CHECK (length(id) = 16),
    trainable INTEGER NOT NULL DEFAULT 0,
    stopped_lsn INTEGER,
    stopped_chain BLOB CHECK (length(stopped_chain) = 32),
    stopped_operation BLOB CHECK (length(stopped_operation) = 16),
    CHECK ((stopped_lsn IS NULL) = (stopped_chain IS NULL)
           AND (stopped_lsn IS NULL) = (stopped_operation IS NULL))
) STRICT;
",
);

pub fn insert_topic_id(conn: &Connection, topic: TopicId) -> Result<()> {
    conn.execute("INSERT INTO topic (id) VALUES (?1)", [topic.0])?;
    Ok(())
}

pub fn topic_id(conn: &Connection) -> Result<TopicId> {
    Ok(conn.query_row("SELECT id FROM topic", [], |row| row.get(0).map(TopicId))?)
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;
    use taipe_core::log::TopicId;
    use tempfile::TempDir;

    use crate::{SqliteIndex, SqliteIndexReader, SqliteLog, SqliteReader};

    #[test]
    fn sqlite_is_built_with_the_recommended_options() {
        let conn = Connection::open_in_memory().unwrap();
        for option in [
            "DEFAULT_MEMSTATUS=0",
            "DQS=0",
            "OMIT_SHARED_CACHE",
            "LIKE_DOESNT_MATCH_BLOBS",
        ] {
            let used: bool = conn
                .query_row("SELECT sqlite_compileoption_used(?1)", [option], |row| {
                    row.get(0)
                })
                .unwrap();
            assert!(
                used,
                "SQLite built without {option}; see .cargo/config.toml"
            );
        }
    }

    #[test]
    fn log_and_index_files_are_not_interchangeable() {
        let dir = TempDir::new().unwrap();
        let log = dir.path().join("topic.sqlite");
        let index = dir.path().join("topic.index.sqlite");
        drop(SqliteLog::create(&log, TopicId([1; 16])).unwrap());
        drop(SqliteIndex::open(&index, 1 << 20).unwrap());

        let refused = |error: String, kind: &str| {
            assert!(
                error.contains(&format!("not a taipe {kind} database")),
                "{error}"
            );
        };
        refused(
            SqliteIndex::open(&log, 1 << 20).err().unwrap().to_string(),
            "index",
        );
        refused(
            SqliteIndexReader::open(&log, 1 << 20)
                .err()
                .unwrap()
                .to_string(),
            "index",
        );
        refused(SqliteLog::open(&index).err().unwrap().to_string(), "log");
        refused(SqliteReader::open(&index).err().unwrap().to_string(), "log");

        assert!(SqliteLog::open(&log).is_ok());
        assert!(SqliteReader::open(&log).is_ok());
        assert!(SqliteIndex::open(&index, 1 << 20).is_ok());
        assert!(SqliteIndexReader::open(&index, 1 << 20).is_ok());
    }

    #[test]
    fn another_applications_database_is_refused_and_left_alone() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("other.sqlite");
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "application_id", 42)
            .unwrap();

        assert!(SqliteLog::open(&path).is_err());
        assert!(SqliteIndex::open(&path, 1 << 20).is_err());
        let tables: i64 = Connection::open(&path)
            .unwrap()
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
            .unwrap();
        assert_eq!(tables, 0);
    }
}
