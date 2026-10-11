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
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(StorageError::new)?;
    if version == VERSION {
        Ok(())
    } else {
        Err(StorageError::new(format!(
            "schema version is {version}, not {VERSION}"
        )))
    }
}

pub fn migrate(conn: &mut Connection) -> Result<(), StorageError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StorageError::new)?;
    let version: u32 = tx
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(StorageError::new)?;
    match version {
        0 => {
            tx.execute_batch(SCHEMA).map_err(StorageError::new)?;
            tx.pragma_update(None, "user_version", VERSION)
                .map_err(StorageError::new)?;
        }
        VERSION => {}
        _ => {
            return Err(StorageError::new(format!(
                "schema version {version} is newer than {VERSION}"
            )));
        }
    }
    tx.commit().map_err(StorageError::new)
}
