use std::collections::{BTreeMap, BTreeSet};

use super::{IndexWrite, MemoryIndex};
use crate::log::{LogRead, Lsn, MemoryLog, StorageError, TopicId};

/// Every topic's log and index, as the indexer reaches them.
pub trait Indexes {
    /// Returns every topic that has a log.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topics cannot be listed.
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError>;

    /// Returns the log and index of `topic`, creating the index if the
    /// topic has none yet.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the log cannot be opened, or the index
    /// cannot be opened or created.
    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError>;

    /// Returns whether the log of `topic` may have grown since the last call;
    /// `true` when unsure.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the log cannot be asked.
    fn grown(&mut self, topic: TopicId) -> Result<bool, StorageError>;

    /// Returns the LSN of the last entry of `topic`'s log, `Lsn(0)` for an
    /// empty one, reading the log alone, so that it answers while the
    /// topic's index cannot be opened.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the log cannot be read.
    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError>;

    /// Returns every topic that has an index, whether or not it still has a
    /// log, and every topic of which a removal cut short left something.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the indexes cannot be listed.
    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError>;

    /// Closes the log and index of `topic` and removes the index, if it has
    /// one, or what a removal cut short left of it.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the index cannot be removed.
    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError>;
}

/// The log and index of one topic.
pub struct Indexing<'a> {
    pub log: &'a dyn LogRead,
    pub index: &'a mut dyn IndexWrite,
    /// Whether another log took the place of the one the topic was opened
    /// with before, so that the index is to be recovered against it.
    pub replaced: bool,
}

/// Reference implementation of [`Indexes`]: the logs inserted in it, with an
/// index made for each when it is first opened.
#[derive(Default)]
pub struct MemoryIndexes {
    logs: BTreeMap<TopicId, MemoryLog>,
    indexes: BTreeMap<TopicId, MemoryIndex>,
    replaced: BTreeSet<TopicId>,
}

impl MemoryIndexes {
    /// Inserts `log` as the log of `topic`, in place of the one it had.
    pub fn insert(&mut self, topic: TopicId, log: MemoryLog) {
        if self.logs.insert(topic, log).is_some() {
            self.replaced.insert(topic);
        }
    }

    /// Removes the log of `topic`, as its writer does, leaving its index.
    pub fn remove_log(&mut self, topic: TopicId) {
        self.logs.remove(&topic);
    }

    pub fn log_mut(&mut self, topic: TopicId) -> Option<&mut MemoryLog> {
        self.logs.get_mut(&topic)
    }

    #[must_use]
    pub fn index(&self, topic: TopicId) -> Option<&MemoryIndex> {
        self.indexes.get(&topic)
    }
}

impl Indexes for MemoryIndexes {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self.logs.keys().copied().collect())
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        let log = self
            .logs
            .get(&topic)
            .ok_or_else(|| StorageError::new("the topic has no log"))?;
        Ok(Indexing {
            log,
            index: self.indexes.entry(topic).or_default(),
            replaced: self.replaced.remove(&topic),
        })
    }

    fn grown(&mut self, _: TopicId) -> Result<bool, StorageError> {
        Ok(true)
    }

    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError> {
        let log = self
            .logs
            .get(&topic)
            .ok_or_else(|| StorageError::new("the topic has no log"))?;
        Ok(LogRead::end(log)?.lsn)
    }

    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self.indexes.keys().copied().collect())
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.indexes.remove(&topic);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Indexes, MemoryIndexes};
    use crate::log::{Lsn, MemoryLog, TopicId};

    const TOPIC: TopicId = TopicId([1; 16]);

    #[test]
    fn the_end_of_a_topic_without_a_log_is_an_error() {
        let mut indexes = MemoryIndexes::default();
        assert_eq!(
            indexes.end(TOPIC).unwrap_err().to_string(),
            "the topic has no log"
        );
        indexes.insert(TOPIC, MemoryLog::new(TOPIC));
        assert_eq!(indexes.end(TOPIC).unwrap(), Lsn(0));
        indexes.remove_log(TOPIC);
        assert!(indexes.end(TOPIC).is_err());
    }
}
