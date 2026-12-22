use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rusqlite::Connection;
use taipe_core::Beat;
use taipe_core::log::conformance::{APPENDED, RedactSecret};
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

/// A beat that counts how often it beat.
#[derive(Default)]
pub struct Counting(AtomicU64);

impl Beat for Counting {
    fn beat(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Counting {
    pub fn beats(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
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
    let append = Append::continuing(head, Harness::from("claude-code-cli"), lines);
    assert_eq!(
        log.append(stream, append, &RedactSecret, APPENDED)
            .unwrap()
            .0,
        Appended::Committed(next)
    );
}

#[derive(Clone, Default)]
struct Reports(Arc<Mutex<Vec<u8>>>);

impl io::Write for Reports {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `run`, returning what it reported through `tracing`.
pub fn reported<T>(run: impl FnOnce() -> T) -> (T, String) {
    let reports = Reports::default();
    let writer = reports.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .finish();
    let result = tracing::subscriber::with_default(subscriber, run);
    let reports = String::from_utf8(reports.0.lock().unwrap().clone()).unwrap();
    (result, reports)
}
