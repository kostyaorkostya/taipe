use std::collections::HashMap;

use super::{GrepSearch, Search};
use crate::index::MemoryIndex;
use crate::log::{LogRead, MemoryLog, StorageError, TopicId};

/// Every topic's log and index, as their readers reach them.
pub trait Readers {
    /// Returns the readers of `topic`, or `None` if the topic has no log.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topic's log or index exists but
    /// cannot be opened.
    fn reader(&mut self, topic: TopicId) -> Result<Option<Reader<'_>>, StorageError>;
}

/// The readers of one topic.
pub struct Reader<'a> {
    pub log: &'a dyn LogRead,
    /// `None` until the topic's index exists.
    pub search: Option<&'a dyn Search>,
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
    fn reader(&mut self, topic: TopicId) -> Result<Option<Reader<'_>>, StorageError> {
        Ok(self.topics.get(&topic).map(|(log, search)| Reader {
            log,
            search: search.as_ref().map(|search| search as &dyn Search),
        }))
    }
}
