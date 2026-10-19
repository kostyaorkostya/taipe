use std::collections::HashMap;

use super::{GrepSearch, Search};
use crate::index::{IndexRead, MemoryIndex};
use crate::log::{LogRead, MemoryLog, StorageError, TopicId};

/// Every topic's log and index, as their readers reach them. A topic's log
/// and its index are reached apart, so that a broken index cannot keep the
/// log from being read.
pub trait Readers {
    /// Returns the log of `topic`, or `None` if the topic has no log.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topic's log exists but cannot be
    /// opened.
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError>;

    /// Returns the index of `topic` to search, or `None` until the indexer has
    /// started it: while there is no index or it has no header yet.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the index exists but cannot be opened or
    /// read, or belongs to another topic.
    fn search(&mut self, topic: TopicId) -> Result<Option<&dyn Search>, StorageError>;
}

/// Returns `index` if it has the header of `topic`'s index, `None` if it has
/// none yet.
///
/// # Errors
///
/// Returns [`StorageError`] if the header cannot be read or belongs to
/// another topic.
pub fn started<I: IndexRead + ?Sized>(
    index: &I,
    topic: TopicId,
) -> Result<Option<&I>, StorageError> {
    match index.header()? {
        None => Ok(None),
        Some(header) if header.seed == topic.seed() => Ok(Some(index)),
        Some(_) => Err(StorageError::new("the index belongs to another topic")),
    }
}

/// Reference implementation of [`Readers`]: the topics inserted in it.
#[derive(Default)]
pub struct MemoryReaders {
    topics: HashMap<TopicId, (MemoryLog, Option<GrepSearch<MemoryIndex>>)>,
}

impl MemoryReaders {
    /// Makes `log` the log of `topic`, searched through `index` if there is
    /// one.
    pub fn insert(&mut self, topic: TopicId, log: MemoryLog, index: Option<MemoryIndex>) {
        self.topics.insert(topic, (log, index.map(GrepSearch::new)));
    }
}

impl Readers for MemoryReaders {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(self.topics.get(&topic).map(|(log, _)| log as &dyn LogRead))
    }

    fn search(&mut self, topic: TopicId) -> Result<Option<&dyn Search>, StorageError> {
        let Some((_, Some(index))) = self.topics.get(&topic) else {
            return Ok(None);
        };
        Ok(started(index, topic)?.map(|index| index as &dyn Search))
    }
}
