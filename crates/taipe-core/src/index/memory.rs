use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;

use super::{
    Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexRead, IndexWrite, Kind, SessionHandle,
    SessionRow, SubagentHandle, SubagentRow, Unnamed,
};
use crate::log::{Digest, Lsn, StorageError};

/// Reference implementation of [`IndexWrite`] and [`IndexRead`].
#[derive(Debug, Default)]
pub struct MemoryIndex {
    header: Option<Header>,
    checkpoints: BTreeMap<Lsn, Digest>,
    docs: BTreeMap<DocId, Doc>,
    keys: HashSet<(DocKey, u32)>,
    sessions: BTreeMap<SessionHandle, SessionRow>,
    subagents: BTreeMap<SubagentHandle, SubagentRow>,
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

    fn named(&self) -> (HashSet<SessionHandle>, HashSet<SubagentHandle>) {
        (
            self.docs.values().filter_map(|doc| doc.session).collect(),
            self.docs.values().filter_map(|doc| doc.subagent).collect(),
        )
    }
}

impl IndexRead for MemoryIndex {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        Ok(self.header)
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.checkpoint_at_or_before(Lsn::MAX)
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
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        Ok(self
            .docs
            .range((start, Bound::Unbounded))
            .map(|(_, doc)| doc)
            .take_while(|doc| doc.id.lsn <= upto)
            .take(limit)
            .cloned()
            .collect())
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        Ok(self.sessions.get(&handle).cloned())
    }

    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
        Ok(self.subagents.get(&handle).cloned())
    }

    fn unnamed(&self) -> Result<Unnamed, StorageError> {
        let (sessions, subagents) = self.named();
        Ok(Unnamed {
            sessions: self
                .sessions
                .keys()
                .filter(|handle| !sessions.contains(handle))
                .copied()
                .collect(),
            subagents: self
                .subagents
                .keys()
                .filter(|handle| !subagents.contains(handle))
                .copied()
                .collect(),
        })
    }
}

impl IndexWrite for MemoryIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        *self = Self {
            header: Some(header),
            checkpoints: BTreeMap::from([(Lsn(0), header.topic.seed())]),
            ..Self::default()
        };
        Ok(())
    }

    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
        let topic = self.header.expect("apply before reset").topic;
        let position = self.position()?.lsn;
        batch.assert_follows(position);
        for parsed in &batch.docs {
            let mut doc = parsed.to_doc(topic);
            if !self.keys.insert((doc.key.clone(), doc.id.n)) {
                continue;
            }
            let rows = parsed.rows(topic);
            if let Some((handle, row)) = rows.session {
                self.sessions.entry(handle).or_insert(row);
            }
            if let Some((handle, row)) = rows.subagent {
                self.subagents.entry(handle).or_insert(row);
            }
            if doc.kind == Kind::ToolOutput && doc.tool.is_none() {
                doc.tool = doc.call.as_deref().and_then(|call| self.tool_of(call));
            }
            self.docs.insert(doc.id, doc);
        }
        self.checkpoints.extend(
            batch
                .checkpoints(position)
                .map(|checkpoint| (checkpoint.lsn, checkpoint.topic_chain)),
        );
        Ok(())
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        assert!(
            self.checkpoints.contains_key(&to),
            "rewind to a non-checkpoint"
        );
        self.checkpoints.split_off(&to.next());
        self.docs.split_off(&DocId {
            lsn: to.next(),
            n: 0,
        });
        self.keys = self
            .docs
            .values()
            .map(|doc| (doc.key.clone(), doc.id.n))
            .collect();
        let (sessions, subagents) = self.named();
        self.sessions.retain(|handle, _| sessions.contains(handle));
        self.subagents
            .retain(|handle, _| subagents.contains(handle));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryIndex;

    crate::index_conformance!(MemoryIndex::new);
}
