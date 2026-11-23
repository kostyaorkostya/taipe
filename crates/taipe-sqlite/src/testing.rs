use std::path::Path;

use rusqlite::Connection;
use taipe_core::log::{Digest, Kept, LogRead, Lsn, ReadLimit};

pub const RECORD: &[u8] = br#"{"type":"assistant","cwd":"/home/a","message":{"role":"assistant"}}"#;

pub fn add_dictionary(path: &Path, trained: u64, bytes: &[u8]) {
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO dictionaries (trained, after_lsn, bytes, digest)
             VALUES (?1, (SELECT coalesce(max(lsn), 0) FROM entries), ?2, ?3)",
            (trained, bytes, Digest::of(bytes).as_bytes()),
        )
        .unwrap();
}

pub fn dictionaries_used(conn: &Connection) -> Vec<Option<u64>> {
    conn.prepare("SELECT dictionary FROM entries ORDER BY lsn")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub fn kept(log: &dyn LogRead) -> Vec<Kept> {
    log.read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
        .into_iter()
        .map(|entry| entry.kept)
        .collect()
}
