use std::path::Path;

use rusqlite::{Connection, TransactionBehavior};
use taipe_core::log::TopicId;

use crate::error::{Error, Result};

const VERSION: u32 = 1;

const SCHEMA: &str = "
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
";

pub fn topic_id(conn: &Connection) -> Result<TopicId> {
    Ok(conn.query_row("SELECT id FROM topic", [], |row| row.get(0).map(TopicId))?)
}

pub fn check(conn: &Connection) -> Result<()> {
    check_version(conn, VERSION)
}

pub fn migrate(conn: &mut Connection) -> Result<()> {
    create(conn, VERSION, SCHEMA)
}

/// Opens the database at `path` in WAL mode, creating it if needed.
pub fn open_wal(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    let mode: String =
        conn.pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))?;
    if mode.eq_ignore_ascii_case("wal") {
        Ok(conn)
    } else {
        Err(Error::JournalMode(mode))
    }
}

pub fn check_version(conn: &Connection, expected: u32) -> Result<()> {
    let found: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found == expected {
        Ok(())
    } else {
        Err(Error::Version { found, expected })
    }
}

/// Creates `schema` at `version` in an empty database, and accepts one that
/// already has it.
pub fn create(conn: &mut Connection, version: u32, schema: &str) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found == 0 {
        tx.execute_batch(schema)?;
        tx.pragma_update(None, "user_version", version)?;
    } else if found != version {
        return Err(Error::Version {
            found,
            expected: version,
        });
    }
    Ok(tx.commit()?)
}
