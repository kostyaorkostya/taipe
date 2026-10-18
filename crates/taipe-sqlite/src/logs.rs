use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use taipe_core::log::{LogWrite, Logs, StorageError, TopicId};

use crate::{Checkpointer, SqliteLog};

const LOG_FILE: &str = "log.db";
const INDEX_FILE: &str = "index.db";

/// Every topic's log under a data directory, at
/// `topics/<topic id in hex>/log.db`.
///
/// Opens a topic's log the first time it is asked for and keeps it open;
/// never creates one when asked for it.
pub struct SqliteLogs {
    data: PathBuf,
    logs: HashMap<TopicId, SqliteLog>,
}

impl SqliteLogs {
    pub fn new(data: impl Into<PathBuf>) -> Self {
        Self {
            data: data.into(),
            logs: HashMap::new(),
        }
    }

    /// Creates the log of `topic`, with its directory.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the directory or the log cannot be
    /// created, or the topic already has a log.
    pub fn create(&mut self, topic: TopicId) -> Result<&mut SqliteLog, StorageError> {
        let path = log_path(&self.data, topic);
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).map_err(StorageError::new)?;
        }
        let log = SqliteLog::create(&path, topic)?;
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
        on_error: impl FnMut(&Path, StorageError) + Send + 'static,
    ) -> std::io::Result<Checkpointer> {
        Checkpointer::spawn(
            self.data.join("topics"),
            LOG_FILE,
            every,
            wal_limit,
            on_error,
        )
    }
}

impl Logs for SqliteLogs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        let log: &mut SqliteLog = match self.logs.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = log_path(&self.data, topic);
                if !path.is_file() {
                    return Ok(None);
                }
                let log = SqliteLog::open(&path)?;
                if log.topic() != topic {
                    return Err(StorageError::new(format!(
                        "{} holds the log of another topic",
                        path.display()
                    )));
                }
                entry.insert(log)
            }
        };
        Ok(Some(log))
    }
}

/// Returns where the log of `topic` lives under `data`.
pub fn log_path(data: &Path, topic: TopicId) -> PathBuf {
    topic_dir(data, topic).join(LOG_FILE)
}

/// Returns where the index of `topic` lives under `data`.
pub fn index_path(data: &Path, topic: TopicId) -> PathBuf {
    topic_dir(data, topic).join(INDEX_FILE)
}

fn topic_dir(data: &Path, topic: TopicId) -> PathBuf {
    let hex = topic.0.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    data.join("topics").join(hex)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Logs, TopicId};
    use tempfile::TempDir;

    use super::{SqliteLogs, log_path};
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
            "claude-code",
            &["one\n"],
        );

        let mut logs = SqliteLogs::new(data.path());
        let log = logs.log(TOPIC).unwrap().unwrap();
        assert_eq!(log.head(&stream).unwrap(), Some(head));
        assert!(
            log_path(data.path(), TOPIC)
                .ends_with("topics/01010101010101010101010101010101/log.db")
        );
    }

    #[test]
    fn creating_a_topic_twice_is_refused() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(TOPIC).unwrap();
        assert!(SqliteLogs::new(data.path()).create(TOPIC).is_err());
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
