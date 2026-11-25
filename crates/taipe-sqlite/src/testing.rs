use std::path::Path;

use rusqlite::Connection;
use taipe_core::log::conformance::RedactSecret;
use taipe_core::log::stub::Stub;
use taipe_core::log::{
    Append, Appended, Digest, Harness, Head, Kept, Line, LogRead, LogWrite, Lsn, ReadLimit,
    StreamId,
};

pub const RECORD: &[u8] = br#"{"type":"assistant","cwd":"/home/a","message":{"role":"assistant"}}"#;

pub fn add_dictionary(path: &Path, trained: u64, bytes: &[u8]) {
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO dictionaries (trained, bytes, digest) VALUES (?1, ?2, ?3)",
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

/// Appends to `stream` after `head` the stub of a line of three chunks and a
/// byte, which carries two chaining values.
pub fn push_stub(log: &mut dyn LogWrite, stream: &StreamId, head: Head) {
    let stub = Stub::of(&b"x".repeat(3073), 1024, 1).unwrap();
    assert_eq!(stub.chaining_values().len(), 64);
    let lines = vec![Line::Stub(stub)];
    let next = head.extended(&lines);
    let append = Append::continuing(head, Harness::from("claude-code"), lines);
    assert_eq!(
        log.append(stream, append, &RedactSecret).unwrap(),
        Appended::Committed(next)
    );
}
