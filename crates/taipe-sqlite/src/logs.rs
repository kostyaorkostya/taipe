use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use taipe_core::Beat;
use taipe_core::clock::Clock;
use taipe_core::log::{LogWrite, Logs, StorageError, TopicId};

use crate::checkpoint::CheckpointMode;
use crate::layout::{self, LOG_FILE, create_in_place, staged_log_path};
use crate::progress;
use crate::{Checkpointer, SqliteLog, log_path};

/// Every topic's log under a data directory, at
/// `logs/<topic id in hex>/log.db`.
///
/// Opens a topic's log the first time it is asked for and keeps it open;
/// never creates one when asked for it.
pub struct SqliteLogs {
    data: PathBuf,
    logs: HashMap<TopicId, SqliteLog>,
    staged: HashMap<TopicId, SqliteLog>,
    /// What every log they open beats.
    beat: Arc<dyn Beat + Send + Sync>,
}

impl SqliteLogs {
    pub fn new(data: impl Into<PathBuf>) -> Self {
        Self {
            data: data.into(),
            logs: HashMap::new(),
            staged: HashMap::new(),
            beat: progress::unheard(),
        }
    }

    /// Has every log they open beat `beat` from within its statements, at
    /// each row a training's sample reads.
    #[must_use]
    pub fn beating(self, beat: Arc<dyn Beat + Send + Sync>) -> Self {
        Self { beat, ..self }
    }

    /// Creates the log of `topic`, with its directory.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the directory or the log cannot be
    /// created, or the topic already has a log.
    pub fn create(&mut self, topic: TopicId) -> Result<&mut SqliteLog, StorageError> {
        let path = log_path(&self.data, topic);
        create_in_place(&path, |staging| SqliteLog::create(staging, topic).map(drop))?;
        let mut log = SqliteLog::open(&path)?;
        log.beat_with(Arc::clone(&self.beat))?;
        Ok(self.logs.entry(topic).insert_entry(log).into_mut())
    }

    /// Starts checkpointing every topic's log, see [`Checkpointer`].
    ///
    /// # Errors
    ///
    /// Returns the error of spawning its thread.
    pub fn checkpointer(
        &self,
        every: Duration,
        wal_limit: u64,
        clock: Arc<dyn Clock + Send + Sync>,
        on_checkpoint: impl FnMut(Duration) + Send + 'static,
        on_error: impl FnMut(&Path, StorageError) + Send + 'static,
    ) -> std::io::Result<Checkpointer> {
        Checkpointer::spawn(
            layout::logs(&self.data),
            LOG_FILE,
            every,
            wal_limit,
            clock,
            on_checkpoint,
            on_error,
        )
    }
}

impl Logs for SqliteLogs {
    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Ok(Self::create(self, topic)?)
    }

    fn close(&mut self, topic: TopicId) {
        self.logs.remove(&topic);
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(&topic);
        layout::remove_in_place(&log_path(&self.data, topic))
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        layout::log_topics(&self.data)
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        let log = match self.staged.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = staged_log_path(&self.data, topic);
                if !layout::is_file(&path)? {
                    create_in_place(&path, |staging| SqliteLog::create(staging, topic).map(drop))?;
                }
                let mut log = SqliteLog::open_for(&path, topic)?;
                log.beat_with(Arc::clone(&self.beat))?;
                entry.insert(log)
            }
        };
        Ok(log)
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        let staged = staged_log_path(&self.data, topic);
        if let Some(log) = self.staged.remove(&topic) {
            log.checkpoint(CheckpointMode::Truncate)?;
        } else if !layout::is_file(&staged)? {
            return Err(StorageError::new(format!(
                "{} does not exist",
                staged.display()
            )));
        }
        self.logs.remove(&topic);
        layout::move_in_place(&staged, &log_path(&self.data, topic))
    }

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.staged.remove(&topic);
        layout::remove_in_place(&staged_log_path(&self.data, topic))
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        layout::staged_log_topics(&self.data)
    }

    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        let log: &mut SqliteLog = match self.logs.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = log_path(&self.data, topic);
                if !layout::is_file(&path)? {
                    return Ok(None);
                }
                let mut log = SqliteLog::open_for(&path, topic)?;
                log.beat_with(Arc::clone(&self.beat))?;
                entry.insert(log)
            }
        };
        Ok(Some(log))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    mod conformance {
        use taipe_core::log::{LogWrite, Logs, StorageError, TopicId};
        use tempfile::TempDir;

        use crate::SqliteLogs;

        struct InDir {
            logs: SqliteLogs,
            _data: TempDir,
        }

        impl Logs for InDir {
            fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
                self.logs.log(topic)
            }

            fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
                Logs::create(&mut self.logs, topic)
            }

            fn close(&mut self, topic: TopicId) {
                self.logs.close(topic);
            }

            fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
                self.logs.remove(topic)
            }

            fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
                self.logs.topics()
            }

            fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
                self.logs.staged(topic)
            }

            fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
                self.logs.move_staged(topic)
            }

            fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
                self.logs.remove_staged(topic)
            }

            fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
                self.logs.staged_topics()
            }
        }

        fn in_dir() -> InDir {
            let data = TempDir::new().unwrap();
            InDir {
                logs: SqliteLogs::new(data.path()),
                _data: data,
            }
        }

        taipe_core::logs_conformance!(in_dir);
    }

    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Logs, TopicId};
    use tempfile::TempDir;

    use super::{SqliteLogs, log_path, staged_log_path};
    use crate::SqliteLog;

    const TOPIC: TopicId = TopicId([1; 16]);

    #[test]
    fn a_topic_without_a_log_has_none_and_gets_none() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        assert!(logs.log(TOPIC).unwrap().is_none());
        assert_eq!(fs::read_dir(data.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_created_log_is_found_again_after_a_restart() {
        let data = TempDir::new().unwrap();
        let stream = stream(1, "a");
        let head = push(
            SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
            &stream,
            "claude-code-cli",
            &["one\n"],
        );

        let mut logs = SqliteLogs::new(data.path());
        let log = logs.log(TOPIC).unwrap().unwrap();
        assert_eq!(log.head(&stream).unwrap(), Some(head));
        assert!(
            log_path(data.path(), TOPIC).ends_with("logs/01010101010101010101010101010101/log.db")
        );
    }

    #[test]
    fn a_created_log_holds_its_tables_in_its_main_file() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(TOPIC).unwrap();
        let mut wal = log_path(data.path(), TOPIC).into_os_string();
        wal.push("-wal");
        assert_eq!(fs::metadata(wal).unwrap().len(), 0);
    }

    #[test]
    fn a_closed_log_is_opened_again_from_its_file() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        logs.create(TOPIC).unwrap();
        logs.close(TOPIC);
        assert!(logs.log(TOPIC).unwrap().is_some());
        fs::remove_dir_all(log_path(data.path(), TOPIC).parent().unwrap()).unwrap();
        assert!(logs.log(TOPIC).unwrap().is_some());
        logs.close(TOPIC);
        assert!(logs.log(TOPIC).unwrap().is_none());
    }

    #[test]
    fn creating_a_topic_twice_is_refused() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(TOPIC).unwrap();
        assert!(SqliteLogs::new(data.path()).create(TOPIC).is_err());
    }

    #[test]
    fn a_staged_log_is_found_after_a_restart_and_moved_unopened() {
        let data = TempDir::new().unwrap();
        let stream = stream(1, "a");
        let head = push(
            SqliteLogs::new(data.path()).staged(TOPIC).unwrap(),
            &stream,
            "claude-code-cli",
            &["one\n"],
        );
        let staged = staged_log_path(data.path(), TOPIC);
        assert!(staged.ends_with("logs/.unarchive-01010101010101010101010101010101/log.db"));
        assert!(staged.is_file());

        let mut logs = SqliteLogs::new(data.path());
        assert_eq!(logs.topics().unwrap(), []);
        assert_eq!(logs.staged_topics().unwrap(), [TOPIC]);
        let found = logs.staged(TOPIC).unwrap();
        assert_eq!(found.head(&stream).unwrap(), Some(head));
        let again = logs.staged(TOPIC).unwrap();
        assert_eq!(again.head(&stream).unwrap(), Some(head));
        logs.move_staged(TOPIC).unwrap();
        assert!(!staged.exists());
        let log = logs.log(TOPIC).unwrap().unwrap();
        assert_eq!(log.head(&stream).unwrap(), Some(head));
    }

    #[test]
    fn what_a_cut_removal_of_a_staged_log_left_is_listed_and_removed() {
        let data = TempDir::new().unwrap();
        let left = data
            .path()
            .join("logs/..unarchive-01010101010101010101010101010101");
        fs::create_dir_all(&left).unwrap();
        fs::create_dir_all(data.path().join("logs/.unarchive-not-a-topic")).unwrap();

        let mut logs = SqliteLogs::new(data.path());
        assert_eq!(logs.staged_topics().unwrap(), [TOPIC]);
        logs.remove_staged(TOPIC).unwrap();
        assert_eq!(logs.staged_topics().unwrap(), []);
        assert!(!left.exists());
    }

    #[test]
    fn a_staged_log_holding_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        assert_eq!(SqliteLogs::new(data.path()).staged_topics().unwrap(), []);
        let path = staged_log_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(SqliteLog::create(&path, TopicId([2; 16])).unwrap());

        let refused = SqliteLogs::new(data.path()).staged(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }

    #[test]
    fn staged_logs_that_cannot_be_listed_fail_the_listing() {
        let data = TempDir::new().unwrap();
        fs::write(data.path().join("logs"), "").unwrap();
        assert!(SqliteLogs::new(data.path()).staged_topics().is_err());
    }

    #[test]
    fn a_log_holding_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        let path = log_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(SqliteLog::create(&path, TopicId([2; 16])).unwrap());

        let refused = SqliteLogs::new(data.path()).log(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }
}
