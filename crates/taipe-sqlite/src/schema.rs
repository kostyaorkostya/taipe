use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use taipe_core::log::TopicId;

use crate::error::{Error, Result};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A database's tables, created at `version` and recognised by it through
/// `user_version`.
pub struct Schema {
    version: u32,
    sql: &'static str,
}

impl Schema {
    pub const fn new(version: u32, sql: &'static str) -> Self {
        Self { version, sql }
    }

    /// Opens the database at `path` in WAL mode, creating it and its tables
    /// if needed.
    pub fn open(&self, path: &Path) -> Result<Connection> {
        let conn = Connection::open(path)?;
        let mode: String =
            conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::JournalMode(mode));
        }
        self.prepare(conn)
    }

    pub fn open_in_memory(&self) -> Result<Connection> {
        self.prepare(Connection::open_in_memory()?)
    }

    /// Opens an existing database at `path` read-only, refusing one that
    /// lacks this schema.
    pub fn open_read_only(&self, path: &Path) -> Result<Connection> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        let found = user_version(&conn)?;
        self.expect(found)?;
        Ok(conn)
    }

    fn prepare(&self, mut conn: Connection) -> Result<Connection> {
        conn.busy_timeout(BUSY_TIMEOUT)?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        self.create(&mut conn)?;
        Ok(conn)
    }

    /// Creates the tables in an empty database, and accepts one that already
    /// has them at this version.
    fn create(&self, conn: &mut Connection) -> Result<()> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let found = user_version(&tx)?;
        if found == 0 {
            tx.execute_batch(self.sql)?;
            tx.pragma_update(None, "user_version", self.version)?;
        } else {
            self.expect(found)?;
        }
        Ok(tx.commit()?)
    }

    fn expect(&self, found: u32) -> Result<()> {
        if found == self.version {
            Ok(())
        } else {
            Err(Error::Version {
                found,
                expected: self.version,
            })
        }
    }
}

fn user_version(conn: &Connection) -> Result<u32> {
    Ok(conn.pragma_query_value(None, "user_version", |row| row.get(0))?)
}

pub const LOG: Schema = Schema::new(
    1,
    "
CREATE TABLE harnesses (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
) STRICT;

CREATE TABLE streams (
    id INTEGER PRIMARY KEY,
    identity INTEGER NOT NULL,
    path BLOB NOT NULL,
    UNIQUE (identity, path)
) STRICT;

CREATE TABLE heads (
    stream INTEGER NOT NULL REFERENCES streams (id),
    generation INTEGER NOT NULL,
    end INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    chain BLOB NOT NULL,
    PRIMARY KEY (stream, generation)
) STRICT, WITHOUT ROWID;

CREATE TABLE entries (
    lsn INTEGER PRIMARY KEY,
    stream INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    len INTEGER NOT NULL,
    harness INTEGER NOT NULL REFERENCES harnesses (id),
    digest BLOB NOT NULL,
    stored_digest BLOB,
    topic_chain BLOB NOT NULL,
    codec INTEGER NOT NULL,
    bytes BLOB NOT NULL,
    FOREIGN KEY (stream, generation) REFERENCES heads (stream, generation),
    UNIQUE (stream, generation, seq),
    UNIQUE (stream, generation, offset)
) STRICT;

CREATE TABLE topic (
    id BLOB NOT NULL CHECK (length(id) = 16)
) STRICT;

INSERT INTO topic (id) VALUES (randomblob(16));
",
);

pub fn topic_id(conn: &Connection) -> Result<TopicId> {
    Ok(conn.query_row("SELECT id FROM topic", [], |row| row.get(0).map(TopicId))?)
}
