use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags};
use taipe_core::clock::Clock;
use taipe_core::log::StorageError;
use tracing::debug;

use crate::error::Result;
use crate::{layout, wal};

/// How long a checkpoint waits for readers before giving up until the next
/// tick. A truncating checkpoint blocks new writers while it waits, so this
/// bounds how long it can stall an append.
const BUSY_TIMEOUT: Duration = Duration::from_millis(100);

/// Checkpoints, on a thread of its own and with connections of its own,
/// every database named `file` in the directories under `root`: passively
/// on each tick, and truncating its WAL once that is past `wal_limit`.
/// Hands `on_checkpoint` how long each database's checkpoint took on
/// `clock`, and `on_error` each failure. Stops when dropped.
pub struct Checkpointer {
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Checkpointer {
    /// # Errors
    ///
    /// Returns the error of spawning the thread.
    pub fn spawn(
        root: PathBuf,
        file: &'static str,
        every: Duration,
        wal_limit: u64,
        clock: Arc<dyn Clock + Send + Sync>,
        mut on_checkpoint: impl FnMut(Duration) + Send + 'static,
        mut on_error: impl FnMut(&Path, StorageError) + Send + 'static,
    ) -> io::Result<Self> {
        let (stop, stopped) = mpsc::channel::<()>();
        let thread = thread::Builder::new()
            .name("checkpointer".to_owned())
            .spawn(move || {
                let mut conns = HashMap::new();
                while let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(every) {
                    tick(
                        &root,
                        file,
                        wal_limit,
                        &mut conns,
                        &*clock,
                        &mut on_checkpoint,
                        &mut on_error,
                    );
                }
            })?;
        Ok(Self {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn tick(
    root: &Path,
    file: &str,
    wal_limit: u64,
    conns: &mut HashMap<PathBuf, Held>,
    clock: &dyn Clock,
    on_checkpoint: &mut impl FnMut(Duration),
    on_error: &mut impl FnMut(&Path, StorageError),
) {
    let dirs = match fs::read_dir(root) {
        Ok(dirs) => dirs,
        Err(error) if error.kind() == ErrorKind::NotFound => return conns.clear(),
        Err(error) => return on_error(root, StorageError::new(error)),
    };
    let mut present = HashSet::new();
    for dir in dirs {
        let path = match dir {
            Ok(dir) if layout::is_staging(&dir.file_name()) => continue,
            Ok(dir) => dir.path().join(file),
            Err(error) => return on_error(root, StorageError::new(error)),
        };
        let file = match layout::file_id(&path) {
            Ok(Some(file)) => file,
            Ok(None) => continue,
            Err(error) => {
                on_error(&path, error);
                continue;
            }
        };
        match checkpoint_past(&path, file, wal_limit, conns, clock) {
            Ok(took) => on_checkpoint(took),
            Err(error) => {
                conns.remove(&path);
                on_error(&path, error.into());
            }
        }
        present.insert(path);
    }
    conns.retain(|path, _| present.contains(path));
}

/// A connection of the checkpointer, and the device and inode of the file
/// it opened.
struct Held {
    conn: Connection,
    file: (u64, u64),
}

/// Checkpoints the database at `path`, opening a connection to it unless
/// `conns` holds one to the same file, and returns how long the checkpoint
/// took by `clock`, from when the connection is in hand.
fn checkpoint_past(
    path: &Path,
    file: (u64, u64),
    wal_limit: u64,
    conns: &mut HashMap<PathBuf, Held>,
    clock: &dyn Clock,
) -> Result<Duration> {
    if conns.get(path).is_some_and(|held| held.file != file) {
        conns.remove(path);
    }
    let conn = match conns.entry(path.to_owned()) {
        Entry::Occupied(entry) => &entry.into_mut().conn,
        Entry::Vacant(entry) => {
            let flags = OpenFlags::default() & !OpenFlags::SQLITE_OPEN_CREATE;
            let conn = Connection::open_with_flags(path, flags)?;
            conn.busy_timeout(BUSY_TIMEOUT)?;
            wal::persist_wal(&conn)?;
            &entry.insert(Held { conn, file }).conn
        }
    };
    let started = clock.now();
    checkpoint(conn, CheckpointMode::Passive)?;
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    if fs::metadata(wal).is_ok_and(|wal| wal.len() > wal_limit)
        && checkpoint(conn, CheckpointMode::Truncate)?.is_some_and(|done| !done.completed)
    {
        debug!(path = %path.display(), "truncating the WAL gave up waiting for readers");
    }
    Ok(clock.now().saturating_duration_since(started))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CheckpointMode {
    /// Copies what it can without waiting for readers or writers.
    Passive,
    /// Copies everything, syncing the WAL first. Waits for readers of older
    /// snapshots, up to the busy timeout.
    Full,
    /// Copies everything and truncates the WAL to zero bytes. Waits for
    /// readers of older snapshots, up to the busy timeout.
    Truncate,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WalCheckpoint {
    /// False if a `Full` or a `Truncate` gave up waiting for readers.
    pub completed: bool,
    pub wal_frames: u64,
    pub checkpointed: u64,
}

/// Runs a checkpoint, returning `None` if the database is not in WAL mode.
pub fn checkpoint(conn: &Connection, mode: CheckpointMode) -> Result<Option<WalCheckpoint>> {
    let sql = match mode {
        CheckpointMode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
        CheckpointMode::Full => "PRAGMA wal_checkpoint(FULL)",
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
        push(log, &stream, "claude-code-cli", &lines);
    }

    fn wal_len(path: &Path) -> u64 {
        std::fs::metadata(path.with_extension("sqlite-wal"))
            .unwrap()
            .len()
    }

    #[test]
    fn in_memory_database_has_no_wal() {
        let mut log = SqliteLog::create_in_memory(TopicId([1; 16])).unwrap();
        assert_eq!(log.checkpoint(CheckpointMode::Passive).unwrap(), None);
        log.sync().unwrap();
    }

    #[test]
    fn a_sync_copies_every_frame_and_fails_while_a_reader_holds_an_older_snapshot() {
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

        assert!(log.sync().is_err());
        reader.execute_batch("COMMIT").unwrap();
        log.sync().unwrap();
        let done = log.checkpoint(CheckpointMode::Passive).unwrap().unwrap();
        assert_eq!(done.checkpointed, done.wal_frames);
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

    mod checkpointer {
        use std::cell::Cell;
        use std::path::{Path, PathBuf};
        use std::sync::{Arc, Mutex};
        use std::time::{Duration, Instant};
        use std::{fs, thread};

        use rusqlite::Connection;
        use taipe_core::log::TopicId;
        use tempfile::TempDir;

        use std::collections::HashMap;

        use taipe_core::clock::{Clock, SystemClock};
        use taipe_core::log::{Logs, StorageError};

        use super::append;
        use crate::checkpoint::tick;
        use crate::layout::LOG_FILE;
        use crate::{Checkpointer, SqliteLogs, log_path};

        const TOPIC: TopicId = TopicId([1; 16]);
        const TICK: Duration = Duration::from_millis(10);

        type Errors = Arc<Mutex<Vec<(PathBuf, String)>>>;

        fn wal_len(log: &Path) -> u64 {
            let mut wal = log.as_os_str().to_owned();
            wal.push("-wal");
            fs::metadata(wal).unwrap().len()
        }

        fn eventually(mut done: impl FnMut() -> bool) -> bool {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if done() {
                    return true;
                }
                thread::sleep(TICK);
            }
            false
        }

        fn start(logs: &SqliteLogs, wal_limit: u64) -> (Checkpointer, Errors) {
            let errors = Errors::default();
            let checkpointer = logs
                .checkpointer(TICK, wal_limit, Arc::new(SystemClock), |_| {}, {
                    let errors = Arc::clone(&errors);
                    move |path, error| {
                        errors
                            .lock()
                            .unwrap()
                            .push((path.to_owned(), error.to_string()));
                    }
                })
                .unwrap();
            (checkpointer, errors)
        }

        #[test]
        fn a_wal_past_its_limit_is_truncated_on_a_tick() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            append(logs.create(TOPIC).unwrap(), 50);
            let path = log_path(data.path(), TOPIC);
            assert!(wal_len(&path) > 0);

            let (checkpointer, errors) = start(&logs, 0);
            assert!(eventually(|| wal_len(&path) == 0));
            drop(checkpointer);
            assert_eq!(*errors.lock().unwrap(), []);
        }

        #[test]
        fn a_wal_within_its_limit_is_left_in_place() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            append(logs.create(TOPIC).unwrap(), 50);
            let path = log_path(data.path(), TOPIC);

            let (checkpointer, errors) = start(&logs, u64::MAX);
            thread::sleep(TICK * 10);
            drop(checkpointer);
            assert!(wal_len(&path) > 0);
            assert_eq!(*errors.lock().unwrap(), []);
        }

        #[test]
        fn a_reader_of_an_old_snapshot_holds_truncation_back_until_it_lets_go() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            let path = log_path(data.path(), TOPIC);
            let log = logs.create(TOPIC).unwrap();
            append(log, 10);
            let reader = Connection::open(&path).unwrap();
            reader.execute_batch("BEGIN").unwrap();
            let _: i64 = reader
                .query_row("SELECT count(*) FROM entries", [], |row| row.get(0))
                .unwrap();
            append(log, 10);

            let (checkpointer, errors) = start(&logs, 0);
            thread::sleep(TICK * 20);
            assert!(wal_len(&path) > 0);
            reader.execute_batch("COMMIT").unwrap();
            assert!(eventually(|| wal_len(&path) == 0));
            drop(checkpointer);
            assert_eq!(*errors.lock().unwrap(), []);
        }

        #[test]
        fn a_file_that_cannot_be_checkpointed_is_reported() {
            let data = TempDir::new().unwrap();
            let path = log_path(data.path(), TOPIC);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, b"not a database at all, not even close").unwrap();

            let (checkpointer, errors) = start(&SqliteLogs::new(data.path()), 0);
            assert!(eventually(|| !errors.lock().unwrap().is_empty()));
            drop(checkpointer);
            assert_eq!(errors.lock().unwrap()[0].0, path);
        }

        #[test]
        fn a_removed_database_loses_its_connection() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            append(logs.create(TOPIC).unwrap(), 1);
            let root = data.path().join("logs");
            let mut conns = HashMap::new();
            let mut on_error =
                |path: &Path, error: StorageError| panic!("{}: {error}", path.display());

            tick(
                &root,
                LOG_FILE,
                u64::MAX,
                &mut conns,
                &Stepped::default(),
                &mut |_| {},
                &mut on_error,
            );
            assert_eq!(conns.len(), 1);
            Logs::remove(&mut logs, TOPIC).unwrap();
            tick(
                &root,
                LOG_FILE,
                u64::MAX,
                &mut conns,
                &Stepped::default(),
                &mut |_| {},
                &mut on_error,
            );
            assert!(conns.is_empty());
        }

        #[test]
        fn a_directory_without_its_database_is_passed_over() {
            let data = TempDir::new().unwrap();
            let path = log_path(data.path(), TOPIC);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut conns = HashMap::new();
            let mut on_error =
                |path: &Path, error: StorageError| panic!("{}: {error}", path.display());
            tick(
                &data.path().join("logs"),
                LOG_FILE,
                0,
                &mut conns,
                &Stepped::default(),
                &mut |_| {},
                &mut on_error,
            );
            assert!(conns.is_empty());
        }

        #[test]
        fn each_database_checkpointed_reports_its_time_and_a_failed_one_none() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            append(logs.create(TOPIC).unwrap(), 1);
            append(logs.create(TopicId([2; 16])).unwrap(), 1);
            let broken = log_path(data.path(), TopicId([3; 16]));
            fs::create_dir_all(broken.parent().unwrap()).unwrap();
            fs::write(&broken, b"not a database at all, not even close").unwrap();
            let mut took = Vec::new();
            let mut failed = Vec::new();

            tick(
                &data.path().join("logs"),
                LOG_FILE,
                u64::MAX,
                &mut HashMap::new(),
                &Stepped::default(),
                &mut |duration| took.push(duration),
                &mut |path: &Path, _| failed.push(path.to_owned()),
            );
            assert_eq!(took, [Stepped::STEP; 2]);
            assert_eq!(failed, [broken]);
        }

        /// A clock that moves on by [`Stepped::STEP`] each time it is read.
        #[derive(Default)]
        struct Stepped(Cell<u64>);

        impl Stepped {
            const STEP: Duration = Duration::from_millis(3);
        }

        impl Clock for Stepped {
            fn now(&self) -> taipe_core::clock::Instant {
                let now = self.0.get() + u64::try_from(Self::STEP.as_nanos()).unwrap();
                self.0.set(now);
                taipe_core::clock::Instant::from_nanos(now)
            }

            fn wall(&self) -> jiff::Timestamp {
                jiff::Timestamp::UNIX_EPOCH
            }
        }

        #[test]
        fn a_database_replaced_in_place_is_checkpointed_through_a_new_connection() {
            let data = TempDir::new().unwrap();
            let mut logs = SqliteLogs::new(data.path());
            append(logs.create(TOPIC).unwrap(), 1);
            let root = data.path().join("logs");
            let path = log_path(data.path(), TOPIC);
            let mut conns = HashMap::new();
            let mut on_error =
                |path: &Path, error: StorageError| panic!("{}: {error}", path.display());
            tick(
                &root,
                LOG_FILE,
                u64::MAX,
                &mut conns,
                &Stepped::default(),
                &mut |_| {},
                &mut on_error,
            );

            Logs::remove(&mut logs, TOPIC).unwrap();
            append(logs.create(TOPIC).unwrap(), 50);
            assert!(wal_len(&path) > 0);
            tick(
                &root,
                LOG_FILE,
                0,
                &mut conns,
                &Stepped::default(),
                &mut |_| {},
                &mut on_error,
            );
            assert_eq!(wal_len(&path), 0);
            assert_eq!(
                Some(conns[&path].file),
                crate::layout::file_id(&path).unwrap()
            );
        }
    }
}
