use bumpalo::Bump;

use super::backend::{DocView, Plan};
use super::{CursorSeal, Interrupt, Order, Page, Query, Search, SearchError, TimeKey};
use crate::index::{
    Batch, Checkpoint, Doc, DocId, Header, IndexRead, IndexWrite, SessionHandle, SessionRow,
    SubagentHandle, SubagentRow, Unnamed,
};
use crate::log::{Lsn, StorageError, TrainError, Trainable, Trained};

const SCAN: usize = 1024;

/// Reference implementation of [`Search`]: no index, every doc up to the
/// page's position checked in turn.
///
/// Forwards [`IndexRead`] and [`IndexWrite`] to the index it reads, so it can
/// stand wherever that index does.
#[derive(Debug, Default)]
pub struct GrepSearch<I> {
    index: I,
}

impl<I> GrepSearch<I> {
    pub fn new(index: I) -> Self {
        Self { index }
    }

    pub fn into_inner(self) -> I {
        self.index
    }
}

impl<I: IndexRead> Search for GrepSearch<I> {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
    ) -> Result<Page, SearchError> {
        let plan = Plan::new(&self.index, query, seal, interrupt)?;
        let mut docs = Vec::new();
        loop {
            interrupt.check()?;
            let after = docs.last().map(|doc: &Doc| doc.id);
            let scanned = self.index.scan(after, plan.at(), SCAN)?;
            if scanned.is_empty() {
                break;
            }
            docs.extend(scanned);
        }
        let bump = Bump::new();
        let chosen = if plan.order() == Order::Relevance {
            let mut ranked = plan.ranked(&bump);
            for doc in docs.iter().rev() {
                if ranked
                    .push(&DocView::from(doc), || Ok(Some(doc.text.as_str())))?
                    .is_break()
                {
                    break;
                }
            }
            ranked.finish()?
        } else {
            let mut ordered: Vec<&Doc> = docs.iter().collect();
            ordered.sort_by_key(|doc| TimeKey::new(doc.ts, doc.id));
            if plan.order() == Order::Newest {
                ordered.reverse();
            }
            let mut timeline = plan.timeline();
            for doc in ordered {
                if timeline
                    .push(
                        &DocView::from(doc),
                        || Ok(Some(doc.text.as_str())),
                        |_| Ok(false),
                    )?
                    .is_break()
                {
                    break;
                }
            }
            timeline.finish()
        };
        plan.page(chosen, |id| {
            let at = docs
                .binary_search_by_key(&id, |doc| doc.id)
                .expect("chosen docs were scanned");
            let entry = self.index.checkpoint_at_or_before(id.lsn)?;
            let reference = self.index.printed_entry(entry)?;
            Ok(Some((docs[at].clone(), reference)))
        })
    }
}

impl<I: IndexRead> IndexRead for GrepSearch<I> {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
        self.index.subagent(handle)
    }

    fn unnamed(&self) -> Result<Unnamed, StorageError> {
        self.index.unnamed()
    }
}

impl<I: IndexWrite> IndexWrite for GrepSearch<I> {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        self.index.reset(header)
    }

    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
        self.index.apply(batch)
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        self.index.rewind(to)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        self.index.trainable()
    }

    fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError> {
        self.index.train(sample)
    }

    fn skipped_training(&self) -> Result<Option<u64>, StorageError> {
        self.index.skipped_training()
    }

    fn skip_training(&mut self, trained: u64) -> Result<(), StorageError> {
        self.index.skip_training(trained)
    }
}

#[cfg(test)]
mod tests {
    use super::GrepSearch;
    use crate::index::MemoryIndex;

    crate::search_conformance!(|| GrepSearch::new(MemoryIndex::new()));

    mod index {
        use super::{GrepSearch, MemoryIndex};

        crate::index_conformance!(|| GrepSearch::new(MemoryIndex::new()));
    }
}
