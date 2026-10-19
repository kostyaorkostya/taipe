use std::collections::BTreeMap;

use super::{IndexWrite, MemoryIndex};
use crate::log::{LogRead, MemoryLog, StorageError, TopicId};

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
}

/// The log and index of one topic.
pub struct Indexing<'a> {
    pub log: &'a dyn LogRead,
    pub index: &'a mut dyn IndexWrite,
}

/// Reference implementation of [`Indexes`]: the logs inserted in it, with an
/// index made for each when it is first opened.
#[derive(Default)]
pub struct MemoryIndexes {
    topics: BTreeMap<TopicId, (MemoryLog, Option<MemoryIndex>)>,
}

impl MemoryIndexes {
    pub fn insert(&mut self, topic: TopicId, log: MemoryLog) {
        self.topics.insert(topic, (log, None));
    }

    pub fn log_mut(&mut self, topic: TopicId) -> Option<&mut MemoryLog> {
        self.topics.get_mut(&topic).map(|(log, _)| log)
    }

    #[must_use]
    pub fn index(&self, topic: TopicId) -> Option<&MemoryIndex> {
        self.topics.get(&topic)?.1.as_ref()
    }
}

impl Indexes for MemoryIndexes {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self.topics.keys().copied().collect())
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        let (log, index) = self
            .topics
            .get_mut(&topic)
            .ok_or_else(|| StorageError::new("the topic has no log"))?;
        Ok(Indexing {
            log,
            index: index.get_or_insert_with(MemoryIndex::new),
        })
    }

    fn grown(&mut self, _: TopicId) -> Result<bool, StorageError> {
        Ok(true)
    }
}
