use rusqlite::Connection;

use crate::error::Result;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CheckpointMode {
    /// Copies what it can without waiting for readers or writers.
    Passive,
    /// Copies everything and truncates the WAL to zero bytes. Waits for
    /// readers of older snapshots, up to the busy timeout.
    Truncate,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WalCheckpoint {
    /// False if a `Truncate` gave up waiting for readers.
    pub completed: bool,
    pub wal_frames: u64,
    pub checkpointed: u64,
}

/// Runs a checkpoint, returning `None` if the database is not in WAL mode.
pub fn checkpoint(conn: &Connection, mode: CheckpointMode) -> Result<Option<WalCheckpoint>> {
    let sql = match mode {
        CheckpointMode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
        CheckpointMode::Truncate => "PRAGMA wal_checkpoint(TRUNCATE)",
    };
    let (busy, wal_frames, checkpointed): (i64, i64, i64) =
        conn.query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    let (Ok(wal_frames), Ok(checkpointed)) =
        (u64::try_from(wal_frames), u64::try_from(checkpointed))
    else {
        return Ok(None);
    };
    Ok(Some(WalCheckpoint {
        completed: busy == 0,
        wal_frames,
        checkpointed,
    }))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rusqlite::Connection;
    use taipe_core::log::{LogRead, LogWrite, Lsn, ReadLimit, TopicId};

    use taipe_core::log::conformance::{push, stream};

    use super::CheckpointMode;
    use crate::SqliteLog;

    fn append(log: &mut SqliteLog, count: usize) {
        let stream = stream(1, "a");
        let base = log.head(&stream).unwrap().map_or(0, |head| head.seq);
        let lines: Vec<String> = (0..count as u64)
            .map(|i| {
                format!(
                    "{{\"line\":{}}}
",
                    base + i
                )
            })
            .collect();
        push(log, &stream, "claude-code", &lines);
    }

    fn wal_len(path: &Path) -> u64 {
        std::fs::metadata(path.with_extension("sqlite-wal"))
            .unwrap()
            .len()
    }

    #[test]
    fn in_memory_database_has_no_wal() {
        let log = SqliteLog::create_in_memory(TopicId([1; 16])).unwrap();
        assert_eq!(log.checkpoint(CheckpointMode::Passive).unwrap(), None);
    }

    #[test]
    fn passive_copies_every_frame_without_readers() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = SqliteLog::create(dir.path().join("topic.sqlite"), TopicId([1; 16])).unwrap();
        append(&mut log, 50);
        let done = log.checkpoint(CheckpointMode::Passive).unwrap().unwrap();
        assert!(done.completed);
        assert!(done.wal_frames > 0);
        assert_eq!(done.checkpointed, done.wal_frames);
    }

    #[test]
    fn truncate_empties_the_wal_and_keeps_the_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        append(&mut log, 50);
        assert!(wal_len(&path) > 0);

        let done = log.checkpoint(CheckpointMode::Truncate).unwrap().unwrap();
        assert!(done.completed);
        assert_eq!(wal_len(&path), 0);
        assert_eq!(log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap().len(), 50);
    }

    #[test]
    fn passive_stops_at_the_oldest_reader() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("topic.sqlite");
        let mut log = SqliteLog::create(&path, TopicId([1; 16])).unwrap();
        append(&mut log, 10);

        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let seen: i64 = reader
            .query_row("SELECT count(*) FROM entries", [], |row| row.get(0))
            .unwrap();
        assert_eq!(seen, 10);
        append(&mut log, 10);

        let blocked = log.checkpoint(CheckpointMode::Passive).unwrap().unwrap();
        assert!(blocked.completed);
        assert!(blocked.checkpointed < blocked.wal_frames);

        reader.execute_batch("COMMIT").unwrap();
        let done = log.checkpoint(CheckpointMode::Passive).unwrap().unwrap();
        assert_eq!(done.checkpointed, done.wal_frames);
    }
}
