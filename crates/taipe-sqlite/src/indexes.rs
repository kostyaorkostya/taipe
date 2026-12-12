use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use taipe_core::clock::Clock;
use taipe_core::index::{Indexes, Indexing};
use taipe_core::log::{LogRead, Lsn, StorageError, TopicId};

use crate::layout::{self, INDEX_FILE};
use crate::{Checkpointer, SqliteIndex, SqliteReader, create_index, index_path, log_path};

/// Every topic's log, read-only, and index, read-write, under a data
/// directory, as the indexer reaches them. Opens a topic's log and index the
/// first time it is asked for and keeps them open while the log's file is
/// the one opened, by device and inode: an unarchiving moves another file
/// into its place. Creates the index if the topic has none.
pub struct SqliteIndexes {
    data: PathBuf,
    line_ceiling: u64,
    topics: BTreeMap<TopicId, Opened>,
    replaced: BTreeSet<TopicId>,
}

struct Opened {
    log: SqliteReader,
    /// The log's file, by device and inode.
    file: (u64, u64),
    index: SqliteIndex,
    data_version: Option<u64>,
}

impl SqliteIndexes {
    /// Reads no doc's text longer than `line_ceiling` from the indexes it
    /// opens.
    pub fn new(data: impl Into<PathBuf>, line_ceiling: u64) -> Self {
        Self {
            data: data.into(),
            line_ceiling,
            topics: BTreeMap::new(),
            replaced: BTreeSet::new(),
        }
    }

    /// Starts checkpointing every topic's index, see [`Checkpointer`].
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
            layout::indexes(&self.data),
            INDEX_FILE,
            every,
            wal_limit,
            clock,
            on_checkpoint,
            on_error,
        )
    }
}

impl SqliteIndexes {
    /// Closes the log and index of `topic` if the log's file is gone or
    /// another file, to be opened afresh.
    fn close_replaced(&mut self, topic: TopicId) -> Result<(), StorageError> {
        if let Some(opened) = self.topics.get(&topic)
            && layout::file_id(&log_path(&self.data, topic))? != Some(opened.file)
        {
            self.topics.remove(&topic);
            self.replaced.insert(topic);
        }
        Ok(())
    }
}

impl Indexes for SqliteIndexes {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        layout::log_topics(&self.data)
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        self.close_replaced(topic)?;
        let opened = match self.topics.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = log_path(&self.data, topic);
                let file = layout::file_id(&path)?
                    .ok_or_else(|| StorageError::new(format!("{} vanished", path.display())))?;
                let log = SqliteReader::open_for(&path, topic)?;
                let index_path = index_path(&self.data, topic);
                let index = if layout::is_file(&index_path)? {
                    SqliteIndex::open(&index_path, self.line_ceiling)?
                } else {
                    create_index(&self.data, topic, self.line_ceiling)?
                };
                entry.insert(Opened {
                    log,
                    file,
                    index,
                    data_version: None,
                })
            }
        };
        Ok(Indexing {
            log: &opened.log,
            index: &mut opened.index,
            replaced: self.replaced.remove(&topic),
        })
    }

    fn grown(&mut self, topic: TopicId) -> Result<bool, StorageError> {
        self.close_replaced(topic)?;
        let Some(opened) = self.topics.get_mut(&topic) else {
            return Ok(true);
        };
        let version = opened.log.data_version()?;
        Ok(opened.data_version.replace(version) != Some(version))
    }

    /// Opens the topic's log read-only for this reading alone, so that a log
    /// replaced in place is read from its new file.
    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError> {
        let log = SqliteReader::open_for(&log_path(&self.data, topic), topic)?;
        Ok(LogRead::end(&log)?.lsn)
    }

    /// Lists no index while there is no `logs/` tree, so that a data
    /// directory without its logs, as when misconfigured, has every index
    /// kept rather than removed.
    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError> {
        if !layout::logs(&self.data).is_dir() {
            return Ok(Vec::new());
        }
        layout::index_topics(&self.data)
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.topics.remove(&topic);
        layout::remove_in_place(&index_path(&self.data, topic))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::index::Indexes;
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Logs, Lsn, TopicId};
    use tempfile::TempDir;

    use super::SqliteIndexes;
    use crate::{SqliteLog, SqliteLogs, index_path, log_path};

    const TOPIC: TopicId = TopicId([1; 16]);
    const OTHER: TopicId = TopicId([2; 16]);

    #[test]
    fn topics_are_the_logs_there_are() {
        let data = TempDir::new().unwrap();
        assert_eq!(
            SqliteIndexes::new(data.path(), 1 << 20).topics().unwrap(),
            []
        );

        let mut logs = SqliteLogs::new(data.path());
        logs.create(OTHER).unwrap();
        logs.create(TOPIC).unwrap();
        let root = data.path().join("logs");
        fs::create_dir(root.join(".03030303030303030303030303030303")).unwrap();
        fs::create_dir(root.join("not-a-topic")).unwrap();
        fs::create_dir(root.join("04040404040404040404040404040404")).unwrap();

        assert_eq!(
            SqliteIndexes::new(data.path(), 1 << 20).topics().unwrap(),
            [TOPIC, OTHER]
        );
    }

    #[test]
    fn opening_a_topic_creates_its_index_once() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(TOPIC).unwrap();
        assert!(!index_path(data.path(), TOPIC).exists());

        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        assert_eq!(topics.open(TOPIC).unwrap().index.header().unwrap(), None);
        assert!(index_path(data.path(), TOPIC).is_file());
        drop(topics);
        assert!(SqliteIndexes::new(data.path(), 1 << 20).open(TOPIC).is_ok());
    }

    #[test]
    fn a_log_grows_when_its_writer_commits() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        let log = logs.create(TOPIC).unwrap();
        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);

        assert!(topics.grown(TOPIC).unwrap());
        topics.open(TOPIC).unwrap();
        assert!(topics.grown(TOPIC).unwrap());
        assert!(!topics.grown(TOPIC).unwrap());
        push(log, &stream(1, "a"), "lines", &["one\n"]);
        assert!(topics.grown(TOPIC).unwrap());
        assert!(!topics.grown(TOPIC).unwrap());
    }

    #[test]
    fn the_end_is_read_from_the_log_alone_and_from_a_replacing_file() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        assert!(topics.end(TOPIC).is_err());
        logs.create(TOPIC).unwrap();
        assert_eq!(topics.end(TOPIC).unwrap(), Lsn(0));
        push(
            logs.log(TOPIC).unwrap().unwrap(),
            &stream(1, "a"),
            "lines",
            &["one\n"],
        );
        assert_eq!(topics.end(TOPIC).unwrap(), Lsn(1));
        assert!(!index_path(data.path(), TOPIC).exists());

        topics.open(TOPIC).unwrap();
        push(
            logs.staged(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &["one\n", "two\n", "three\n"],
        );
        logs.move_staged(TOPIC).unwrap();
        assert_eq!(topics.end(TOPIC).unwrap(), Lsn(3));
    }

    #[test]
    fn an_end_that_cannot_be_read_from_an_opened_log_is_an_error() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        push(
            logs.create(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &["one\n"],
        );
        let damaging = rusqlite::Connection::open(log_path(data.path(), TOPIC)).unwrap();
        damaging
            .execute_batch("UPDATE entries SET topic_chain = x'00'")
            .unwrap();

        let failed = SqliteIndexes::new(data.path(), 1 << 20)
            .end(TOPIC)
            .unwrap_err();
        drop(damaging);

        assert!(
            failed
                .to_string()
                .contains("32 byte value out of 1 byte blob"),
            "{failed}"
        );
    }

    #[test]
    fn a_log_replaced_by_another_file_is_read_from_that_file() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        push(
            logs.create(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &["one\n"],
        );
        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        let opened = topics.open(TOPIC).unwrap();
        assert_eq!(
            (opened.log.end().unwrap().lsn, opened.replaced),
            (Lsn(1), false)
        );
        topics.grown(TOPIC).unwrap();

        push(
            logs.staged(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &["one\n", "two\n"],
        );
        logs.move_staged(TOPIC).unwrap();
        assert!(topics.grown(TOPIC).unwrap());
        let opened = topics.open(TOPIC).unwrap();
        assert_eq!(
            (opened.log.end().unwrap().lsn, opened.replaced),
            (Lsn(2), true)
        );
        assert!(!topics.open(TOPIC).unwrap().replaced);
    }

    #[test]
    fn a_removed_index_is_closed_and_gone() {
        let data = TempDir::new().unwrap();
        let mut logs = SqliteLogs::new(data.path());
        logs.create(TOPIC).unwrap();
        logs.create(OTHER).unwrap();
        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        topics.open(TOPIC).unwrap();
        topics.open(OTHER).unwrap();
        assert_eq!(topics.indexed().unwrap(), [TOPIC, OTHER]);

        topics.remove(TOPIC).unwrap();
        assert!(!index_path(data.path(), TOPIC).exists());
        assert_eq!(topics.indexed().unwrap(), [OTHER]);
        assert!(!topics.topics.contains_key(&TOPIC));
        topics.remove(TOPIC).unwrap();
    }

    #[test]
    fn a_broken_log_is_listed_without_stopping_the_listing() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(OTHER).unwrap();
        fs::create_dir_all(log_path(data.path(), TOPIC)).unwrap();

        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        assert_eq!(topics.topics().unwrap(), [TOPIC, OTHER]);
        assert!(topics.open(TOPIC).is_err());
        assert!(topics.open(OTHER).is_ok());
    }

    #[test]
    fn without_a_logs_tree_no_index_is_listed_for_removal() {
        let data = TempDir::new().unwrap();
        SqliteLogs::new(data.path()).create(TOPIC).unwrap();
        SqliteIndexes::new(data.path(), 1 << 20)
            .open(TOPIC)
            .unwrap();
        fs::remove_dir_all(data.path().join("logs")).unwrap();

        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        assert_eq!(topics.topics().unwrap(), []);
        assert_eq!(topics.indexed().unwrap(), []);
        assert!(index_path(data.path(), TOPIC).is_file());
    }

    #[test]
    fn what_a_removal_cut_short_left_is_listed_and_removed() {
        let data = TempDir::new().unwrap();
        fs::create_dir_all(data.path().join("logs")).unwrap();
        let staged = data
            .path()
            .join("indexes")
            .join(".01010101010101010101010101010101");
        fs::create_dir_all(&staged).unwrap();
        fs::write(staged.join("index.db"), b"half removed").unwrap();
        let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
        assert_eq!(topics.indexed().unwrap(), [TOPIC]);

        topics.remove(TOPIC).unwrap();
        assert!(!staged.exists());
        assert_eq!(topics.indexed().unwrap(), []);
    }

    #[test]
    fn a_log_holding_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        let path = log_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(SqliteLog::create(&path, OTHER).unwrap());

        let refused = SqliteIndexes::new(data.path(), 1 << 20)
            .open(TOPIC)
            .err()
            .unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }
}
