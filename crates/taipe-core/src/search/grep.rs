use bumpalo::Bump;

use super::backend::{DocView, Plan};
use super::{Counts, CursorSeal, Interrupt, Order, Page, Query, Search, SearchError, TimeKey};
use crate::index::{
    Batch, Checkpoint, Doc, DocId, Header, IndexRead, IndexWrite, Link, SessionHandle, SessionRow,
};
use crate::log::{Lsn, StorageError, TrainError, Trainable, Trained};

const SCAN: usize = 1024;

/// Reference implementation of [`Search`]: no index, every doc up to the
/// page's position fed to its plan in turn, until the plan has its page.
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
        counts: &Counts,
    ) -> Result<Page, SearchError> {
        let plan = Plan::new(&self.index, query, seal, interrupt, counts)?;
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

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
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

    mod counts {
        use super::{GrepSearch, MemoryIndex};
        use crate::index::IndexWrite;
        use crate::index::conformance::{HEADER, apply, doc};
        use crate::search::conformance::interrupt_after;
        use crate::search::{Counts, Interrupt, Order, PlainSeal, Query, Search, SearchError};

        fn grep(texts: &[&str]) -> GrepSearch<MemoryIndex> {
            let mut index = GrepSearch::new(MemoryIndex::new());
            index.reset(HEADER).unwrap();
            let docs: Vec<_> = (1..)
                .zip(texts)
                .map(|(lsn, text)| doc(lsn, 0, &format!("r{lsn}"), text))
                .collect();
            apply(&mut index, texts.len() as u64, docs);
            index
        }

        fn needle(order: Order, limit: u16) -> Query {
            Query {
                terms: vec!["needle".to_owned()],
                order,
                limit,
                ..Query::default()
            }
        }

        #[test]
        fn every_doc_is_fed_those_without_the_terms_trigrams_included() {
            let index = grep(&["needle", "nee eed edl dle", "xyz"]);
            let counts = Counts::default();
            let page = index
                .search(
                    &needle(Order::Relevance, 20),
                    &PlainSeal,
                    &Interrupt::NEVER,
                    &counts,
                )
                .unwrap();
            assert_eq!(page.hits.len(), 1);
            assert_eq!((counts.candidates(), counts.checked()), (3, 3));
        }

        #[test]
        fn a_later_page_feeds_the_docs_before_its_cursor_again() {
            let index = grep(&["needle"; 5]);
            let first = index
                .search(
                    &needle(Order::Newest, 2),
                    &PlainSeal,
                    &Interrupt::NEVER,
                    &Counts::default(),
                )
                .unwrap();
            let counts = Counts::default();
            let later = Query {
                after: first.next,
                ..needle(Order::Newest, 2)
            };
            let page = index
                .search(&later, &PlainSeal, &Interrupt::NEVER, &counts)
                .unwrap();
            assert_eq!(page.hits.len(), 2);
            assert_eq!((counts.candidates(), counts.checked()), (5, 5));
        }

        /// The interrupt is asked once as the plan starts, twice by the scan
        /// and once for each doc fed, so it stops the third.
        #[test]
        fn an_interrupted_search_counts_the_docs_fed_before_it_stopped() {
            let index = grep(&["needle"; 5]);
            let counts = Counts::default();
            let searched = index.search(
                &needle(Order::Relevance, 20),
                &PlainSeal,
                &interrupt_after(5).0,
                &counts,
            );
            assert!(matches!(searched, Err(SearchError::Interrupted)));
            assert_eq!((counts.candidates(), counts.checked()), (2, 2));
        }
    }
}
