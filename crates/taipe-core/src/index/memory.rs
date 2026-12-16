use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;

use super::{
    Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexRead, IndexWrite, Kind, Link,
    SessionHandle, SessionRow,
};
use crate::log::{Digest, Lsn, Sampling, StorageError, TrainError, Trainable, Trained};

/// Reference implementation of [`IndexWrite`] and [`IndexRead`].
#[derive(Debug, Default)]
pub struct MemoryIndex {
    header: Option<Header>,
    checkpoints: BTreeMap<Lsn, Digest>,
    docs: BTreeMap<DocId, Doc>,
    keys: HashSet<(DocKey, u32)>,
    sessions: BTreeMap<SessionHandle, SessionRow>,
    links: BTreeMap<SessionHandle, Link>,
    trainable: u64,
    trained_at: Vec<u64>,
    skipped_training: Option<u64>,
}

impl MemoryIndex {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn tool_of(&self, session: SessionHandle, call: &str) -> Option<String> {
        self.docs
            .values()
            .find(|doc| {
                doc.kind == Kind::ToolCall
                    && doc.session == Some(session)
                    && doc.call.as_deref() == Some(call)
            })
            .and_then(|doc| doc.tool.clone())
    }

    fn trainable_of(doc: &Doc) -> u64 {
        Doc::trainable(doc.text.len() as u64, doc.truncated)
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

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        let named = super::named(self)?;
        Ok(self
            .sessions
            .keys()
            .filter(|handle| !named.contains(handle))
            .copied()
            .collect())
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        Ok(self.links.get(&child).copied())
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        Ok(self
            .links
            .values()
            .filter(|link| link.lsn == lsn)
            .copied()
            .collect())
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        Ok(self
            .links
            .values()
            .filter(|link| link.parent == parent)
            .copied()
            .collect())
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
            for (handle, row) in [rows.session, rows.main].into_iter().flatten() {
                self.sessions.entry(handle).or_insert(row);
            }
            if doc.kind == Kind::ToolOutput
                && doc.tool.is_none()
                && let (Some(session), Some(call)) = (doc.session, doc.call.as_deref())
            {
                doc.tool = self.tool_of(session, call);
            }
            self.trainable += Self::trainable_of(&doc);
            self.docs.insert(doc.id, doc);
        }
        for link in batch.links.iter().filter_map(|link| link.to_link(topic)) {
            self.links.entry(link.child).or_insert(link);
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
        let dropped = self.docs.split_off(&DocId {
            lsn: to.next(),
            n: 0,
        });
        self.trainable -= dropped.values().map(Self::trainable_of).sum::<u64>();
        self.trained_at.retain(|&trained| trained <= self.trainable);
        self.skipped_training = None;
        self.keys = self
            .docs
            .values()
            .map(|doc| (doc.key.clone(), doc.id.n))
            .collect();
        let named = super::named(self)?;
        self.sessions.retain(|handle, _| named.contains(handle));
        self.links.retain(|_, link| link.lsn <= to);
        Ok(())
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(Trainable {
            bytes: self.trainable,
            trained: self.trained_at.last().copied().unwrap_or(0),
        })
    }

    /// Makes no dictionary, but samples and keeps the numbers as a store does.
    fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError> {
        let trainable = IndexWrite::trainable(self)?;
        if trainable.since_trained() == 0 {
            return Ok(None);
        }
        let mut sampling = Sampling::new(sample);
        for doc in self.docs.values().rev() {
            if sampling.is_full() {
                break;
            }
            sampling.take(Self::trainable_of(doc));
        }
        let trained = sampling.check()?.trained(trainable, 0);
        self.trained_at.push(trainable.bytes);
        self.skipped_training = None;
        Ok(Some(trained))
    }

    fn skipped_training(&self) -> Result<Option<u64>, StorageError> {
        Ok(self.skipped_training)
    }

    fn skip_training(&mut self, trained: u64) -> Result<(), StorageError> {
        if self.header.is_some() {
            self.skipped_training = Some(trained);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryIndex;

    crate::index_conformance!(MemoryIndex::new);
}
