use std::path::Path;

use rusqlite::{Connection, TransactionBehavior};
use taipe_core::log::{StorageError, TopicId};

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

pub fn topic_id(conn: &Connection) -> Result<TopicId, StorageError> {
    conn.query_row("SELECT id FROM topic", [], |row| row.get(0))
        .map(TopicId)
        .map_err(StorageError::new)
}

pub fn check(conn: &Connection) -> Result<(), StorageError> {
    check_version(conn, VERSION)
}

pub fn migrate(conn: &mut Connection) -> Result<(), StorageError> {
    create(conn, VERSION, SCHEMA)
}

/// Opens the database at `path` in WAL mode, creating it if needed.
pub fn open_wal(path: &Path) -> Result<Connection, StorageError> {
    let conn = Connection::open(path).map_err(StorageError::new)?;
    let mode: String = conn
        .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
        .map_err(StorageError::new)?;
    if mode.eq_ignore_ascii_case("wal") {
        Ok(conn)
    } else {
        Err(StorageError::new(format!(
            "journal_mode is {mode}, not wal"
        )))
    }
}

pub fn check_version(conn: &Connection, expected: u32) -> Result<(), StorageError> {
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(StorageError::new)?;
    if version == expected {
        Ok(())
    } else {
        Err(StorageError::new(format!(
            "schema version is {version}, not {expected}"
        )))
    }
}

/// Creates `schema` at `version` in an empty database, and accepts one that
/// already has it.
pub fn create(conn: &mut Connection, version: u32, schema: &str) -> Result<(), StorageError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StorageError::new)?;
    let found: u32 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(StorageError::new)?;
    if found == 0 {
        tx.execute_batch(schema).map_err(StorageError::new)?;
        tx.pragma_update(None, "user_version", version)
            .map_err(StorageError::new)?;
    } else if found != version {
        return Err(StorageError::new(format!(
            "schema version is {found}, not {version}"
        )));
    }
    tx.commit().map_err(StorageError::new)
}
