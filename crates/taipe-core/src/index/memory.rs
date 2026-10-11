use std::collections::{BTreeMap, HashSet};

use super::{Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexRead, IndexWrite, Kind};
use crate::log::{Digest, Lsn, StorageError};

/// Reference implementation of [`IndexWrite`] and [`IndexRead`].
#[derive(Debug, Default)]
pub struct MemoryIndex {
    header: Option<Header>,
    checkpoints: BTreeMap<Lsn, Digest>,
    docs: BTreeMap<DocId, Doc>,
    keys: HashSet<(DocKey, u32)>,
}

impl MemoryIndex {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn tool_of(&self, call: &str) -> Option<String> {
        self.docs
            .values()
            .find(|doc| doc.kind == Kind::ToolCall && doc.call.as_deref() == Some(call))
            .and_then(|doc| doc.tool.clone())
    }
}

impl IndexRead for MemoryIndex {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        Ok(self.header)
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.checkpoint_at_or_before(Lsn(u64::MAX))
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        Ok(self.checkpoints.range(..=lsn).next_back().map_or(
            Checkpoint {
                lsn: Lsn(0),
                topic_chain: Digest::EMPTY_CHAIN,
            },
            |(&lsn, &topic_chain)| Checkpoint { lsn, topic_chain },
        ))
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        Ok(self
            .docs
            .values()
            .filter(|doc| after.is_none_or(|after| doc.id > after))
            .take_while(|doc| doc.id.lsn <= upto)
            .take(limit)
            .cloned()
            .collect())
    }
}

impl IndexWrite for MemoryIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        *self = Self {
            header: Some(header),
            checkpoints: BTreeMap::from([(Lsn(0), header.seed)]),
            ..Self::default()
        };
        Ok(())
    }

    fn apply(&mut self, batch: Batch) -> Result<(), StorageError> {
        assert!(self.header.is_some(), "apply before reset");
        let position = self.position()?.lsn;
        assert!(
            batch.upto.lsn > position,
            "batch does not advance the index"
        );
        let mut previous = DocId {
            lsn: position,
            n: u32::MAX,
        };
        for doc in &batch.docs {
            assert!(doc.id > previous, "docs out of order");
            assert!(doc.id.lsn <= batch.upto.lsn, "doc past the batch");
            previous = doc.id;
        }
        for mut doc in batch.docs {
            if !self.keys.insert((doc.key.clone(), doc.id.n)) {
                continue;
            }
            if doc.kind == Kind::ToolOutput && doc.tool.is_none() {
                doc.tool = doc.call.as_deref().and_then(|call| self.tool_of(call));
            }
            self.docs.insert(doc.id, doc);
        }
        self.checkpoints
            .insert(batch.upto.lsn, batch.upto.topic_chain);
        Ok(())
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        assert!(
            self.checkpoints.contains_key(&to),
            "rewind to a non-checkpoint"
        );
        self.checkpoints.split_off(&Lsn(to.0 + 1));
        self.docs.split_off(&DocId {
            lsn: Lsn(to.0 + 1),
            n: 0,
        });
        self.keys = self
            .docs
            .values()
            .map(|doc| (doc.key.clone(), doc.id.n))
            .collect();
        Ok(())
    }
}
