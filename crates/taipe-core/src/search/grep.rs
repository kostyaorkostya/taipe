use bumpalo::Bump;

use super::backend::{DocView, Plan};
use super::{Counts, CursorSeal, Interrupt, Order, Page, Query, Search, SearchError, TimeKey};
use crate::index::{
    Batch, Checkpoint, Doc, DocId, Header, IndexRead, IndexWrite, Link, SessionHandle, SessionRow,
};
use crate::log::{Lsn, StorageError, TrainError, Trainable, Trained};

const SCAN: usize = 1024;

/// Reference implementation of [`Search`]: no index, every doc up to the
/// page's position, or every doc of the sessions of the kept sessions'
/// trees, fed to its plan in turn, until the plan has its page.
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
        if let Some(kept) = plan.kept_trees() {
            for &session in kept {
                interrupt.check()?;
                docs.extend(self.index.docs_of_session(session, plan.at())?);
            }
            docs.sort_unstable_by_key(|doc| doc.id);
        } else {
            loop {
                interrupt.check()?;
                let after = docs.last().map(|doc: &Doc| doc.id);
                let scanned = self.index.scan(after, plan.at(), SCAN)?;
                if scanned.is_empty() {
                    break;
                }
                docs.extend(scanned);
            }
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

    /// The docs the reference reads as candidates: a session's tree, the
    /// depth-17 chain, a child before its link, and a ranked search.
    mod visits {
        use std::cell::Cell;
        use std::ops::Range;

        use super::{GrepSearch, MemoryIndex};
        use crate::index::conformance::{HEADER, Parsed, apply_links, doc, harness, link};
        use crate::index::{
            Checkpoint, Doc, DocId, EntryDocs, EntryResolution, HandlePrefix, Header, IndexRead,
            IndexWrite, KeyRef, Link, Printed, RefPrefix, SessionHandle, SessionRow, Timestamp,
        };
        use crate::log::{Lsn, StorageError};
        use crate::search::conformance::interrupt_after;
        use crate::search::{
            Collapse, Counts, Filter, Interrupt, Order, PlainSeal, Query, Search, SearchError,
        };

        /// Counts the docs [`IndexRead::scan`] and
        /// [`IndexRead::docs_of_session`] return, and has `index` answer every
        /// other read, so that lookups resolving or printing handles and
        /// references count nothing.
        struct Visits {
            index: MemoryIndex,
            visited: Cell<usize>,
        }

        impl Visits {
            fn count(&self, docs: Vec<Doc>) -> Vec<Doc> {
                self.visited.set(self.visited.get() + docs.len());
                docs
            }
        }

        impl IndexRead for Visits {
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
                Ok(self.count(self.index.scan(after, upto, limit)?))
            }

            fn docs_of_session(
                &self,
                session: SessionHandle,
                upto: Lsn,
            ) -> Result<Vec<Doc>, StorageError> {
                Ok(self.count(self.index.docs_of_session(session, upto)?))
            }

            fn docs_of(
                &self,
                entries: &[Checkpoint],
            ) -> Result<Vec<Option<EntryDocs>>, StorageError> {
                self.index.docs_of(entries)
            }

            fn texts_of(
                &self,
                entry: Checkpoint,
                docs: Range<u32>,
            ) -> Result<Option<Vec<String>>, StorageError> {
                self.index.texts_of(entry, docs)
            }

            fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
                self.index.copy_of(key, n)
            }

            fn first_call(
                &self,
                session: SessionHandle,
                call: &str,
                upto: Lsn,
            ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
                self.index.first_call(session, call, upto)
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

            fn sessions_starting(
                &self,
                prefix: &HandlePrefix,
                limit: usize,
            ) -> Result<Vec<SessionHandle>, StorageError> {
                self.index.sessions_starting(prefix, limit)
            }

            fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
                self.index.printed_session(handle)
            }

            fn entries_starting(
                &self,
                prefix: &RefPrefix,
                limit: usize,
            ) -> Result<Vec<Checkpoint>, StorageError> {
                self.index.entries_starting(prefix, limit)
            }

            fn printed_entry(&self, entry: Checkpoint) -> Result<Printed, StorageError> {
                self.index.printed_entry(entry)
            }

            fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
                self.index.resolve_entry(prefix)
            }

            fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
                self.index.newest_of(session)
            }
        }

        fn dated(lsn: u64, ts: i64, session: &str, main: Option<&str>) -> Parsed {
            Parsed {
                ts: Some(Timestamp(ts)),
                ..doc(lsn, 0, &format!("r{lsn}"), "word").of(session, main)
            }
        }

        fn visiting(
            upto: u64,
            docs: &[Parsed],
            links: &[crate::index::conformance::ParsedLink],
        ) -> GrepSearch<Visits> {
            let mut index = MemoryIndex::new();
            index.reset(HEADER).unwrap();
            apply_links(&mut index, upto, docs, links);
            GrepSearch::new(Visits {
                index,
                visited: Cell::new(0),
            })
        }

        fn whole(session: &str) -> HandlePrefix {
            let handle = SessionHandle::derive(HEADER.topic, &harness(), session);
            hex::encode(handle.0).parse().unwrap()
        }

        fn keeping(sessions: &[&str], query: Query) -> Query {
            Query {
                filter: Filter {
                    sessions: sessions.iter().map(|session| whole(session)).collect(),
                    ..Filter::default()
                },
                ..query
            }
        }

        /// Follows `query` page by page, returning how many docs each page
        /// visited and how many hits it had.
        fn visited(search: &GrepSearch<Visits>, query: &Query) -> Vec<(usize, usize)> {
            let mut query = query.clone();
            let mut pages = Vec::new();
            loop {
                let visits = &search.index.visited;
                visits.set(0);
                let page = search
                    .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
                    .unwrap();
                pages.push((visits.get(), page.hits.len()));
                match page.next {
                    Some(next) => query.after = Some(next),
                    None => return pages,
                }
            }
        }

        /// `s` and its subagent `s/a` hold 4 docs; `q`, `r` and `p` 5 more.
        fn tree_and_others() -> GrepSearch<Visits> {
            visiting(
                9,
                &[
                    dated(1, 1, "s", None),
                    dated(2, 2, "s/a", Some("s")),
                    dated(3, 3, "q", None),
                    dated(4, 4, "s/b", Some("s")),
                    dated(5, 5, "r", None),
                    dated(6, 6, "s/a", Some("s")),
                    dated(7, 7, "q", None),
                    dated(8, 8, "p", None),
                    dated(9, 9, "r", None),
                ],
                &[link(2, "s/a", "s"), link(4, "s/b", "s")],
            )
        }

        #[test]
        fn a_kept_session_without_terms_visits_only_its_tree() {
            let search = tree_and_others();
            for order in [Order::Newest, Order::Oldest] {
                for limit in [1, 2, 10] {
                    let query = keeping(
                        &["s"],
                        Query {
                            order,
                            limit,
                            ..Query::default()
                        },
                    );
                    let pages = visited(&search, &query);
                    assert_eq!(pages.iter().map(|&(_, hits)| hits).sum::<usize>(), 4);
                    assert!(pages.iter().all(|&(docs, _)| docs == 4), "{pages:?}");
                }
            }
            let query = keeping(&["s/a"], Query::default());
            assert_eq!(visited(&search, &query), [(2, 2)]);
        }

        #[test]
        fn a_ranked_search_keeping_a_session_visits_only_its_tree() {
            let search = tree_and_others();
            let query = keeping(
                &["s"],
                Query {
                    terms: vec!["word".to_owned()],
                    limit: 3,
                    ..Query::default()
                },
            );
            assert_eq!(visited(&search, &query), [(4, 3), (4, 1)]);
        }

        /// `s/a`'s docs group under `s` and `q`'s under `q`; `s/b` and `r`
        /// lie between them.
        #[test]
        fn a_collapsed_search_keeping_sessions_visits_only_their_trees() {
            let search = tree_and_others();
            for order in [Order::Newest, Order::Oldest] {
                let query = keeping(
                    &["s/a", "q"],
                    Query {
                        order,
                        limit: 1,
                        collapse: Some(Collapse::Session),
                        ..Query::default()
                    },
                );
                assert_eq!(visited(&search, &query), [(4, 1), (4, 1)], "{order:?}");
            }
        }

        #[test]
        fn an_interrupted_search_keeping_a_session_stops_before_its_docs() {
            let search = tree_and_others();
            let query = keeping(&["s"], Query::default());
            let searched = search.search(
                &query,
                &PlainSeal,
                &interrupt_after(1).0,
                &Counts::default(),
            );
            assert!(
                matches!(searched, Err(SearchError::Interrupted)),
                "{searched:?}"
            );
            assert_eq!(search.index.visited.get(), 0);
            let searched = search.search(
                &query,
                &PlainSeal,
                &interrupt_after(2).0,
                &Counts::default(),
            );
            assert!(
                matches!(searched, Err(SearchError::Interrupted)),
                "{searched:?}"
            );
            assert!(search.index.visited.get() > 0);
        }

        #[test]
        fn a_kept_chain_visits_its_first_17_sessions() {
            let name = |i: u64| format!("c{i}");
            let docs: Vec<Parsed> = (0..=17)
                .map(|i| {
                    let main = (i > 0).then(|| name(i - 1));
                    dated(i + 1, i64::try_from(i).unwrap(), &name(i), main.as_deref())
                })
                .collect();
            let links: Vec<_> = (1..=17)
                .map(|i| link(i + 1, &name(i), &name(i - 1)))
                .collect();
            let search = visiting(18, &docs, &links);
            let query = keeping(&["c0"], Query::default());
            assert_eq!(visited(&search, &query), [(17, 17)]);
        }

        #[test]
        fn a_child_s_docs_are_not_visited_before_its_link() {
            let docs = [dated(1, 1, "c", Some("p")), dated(2, 2, "p", None)];
            let search = visiting(2, &docs, &[]);
            let query = keeping(&["p"], Query::default());
            assert_eq!(visited(&search, &query), [(1, 1)]);
            let search = visiting(3, &docs, &[link(3, "c", "p")]);
            assert_eq!(visited(&search, &query), [(2, 2)]);
        }
    }
}
