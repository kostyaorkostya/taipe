use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ops::{ControlFlow, Range};

use bumpalo::Bump;

use super::matcher::Matcher;
use super::rank::{Match, rank};
use super::snippet::snippet;
use super::{
    After, Ambiguous, Candidate, Counts, Cursor, CursorAd, CursorSeal, Hit, Input, Interrupt,
    MAX_CANDIDATES, Order, Page, Query, RELEVANCE_CAP, SNIPPET_BYTES, SealedCursor, SearchError,
    TimeKey,
};
use crate::index::{
    Checkpoint, Doc, DocId, HandlePrefix, IndexRead, Kind, Printed, SessionHandle, SessionTree,
    Timestamp,
};
use crate::log::{Lsn, StorageError, TopicId};

/// A query checked against the index it searches: where it reads the index,
/// and how it decides doc by doc. Implementations of [`Search`] feed it docs
/// through [`Ranked`] or [`Timeline`] and read back the docs it chooses.
/// Both stop with [`SearchError::Interrupted`] once its [`Interrupt`] does,
/// asking it once per doc fed and per hit read back.
///
/// [`Search`]: super::Search
pub struct Plan<'q> {
    index: &'q dyn IndexRead,
    query: &'q Query,
    seal: &'q dyn CursorSeal,
    interrupt: &'q Interrupt,
    counts: &'q Counts,
    matcher: Matcher,
    order: Order,
    /// The sessions of the trees of the sessions kept, if any is.
    kept: Option<HashSet<SessionHandle>>,
    /// The sessions of the trees of the sessions excluded.
    excluded: HashSet<SessionHandle>,
    kinds: HashSet<Kind>,
    tools: HashSet<&'q str>,
    ad: CursorAd,
    at: Checkpoint,
    after: Option<After>,
    time: Option<Range<Timestamp>>,
    /// The main session as of the page's position of each stored main
    /// session asked about.
    mains: RefCell<HashMap<SessionHandle, SessionHandle>>,
}

/// The metadata a search filters a doc by, without its text, borrowed from
/// wherever it is stored.
#[derive(Clone, Copy, Debug)]
pub struct DocView<'a> {
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionHandle>,
    /// The stored main session.
    pub main: Option<SessionHandle>,
    pub kind: Kind,
    pub tool: Option<&'a str>,
}

impl<'a> From<&'a Doc> for DocView<'a> {
    fn from(doc: &'a Doc) -> Self {
        Self {
            id: doc.id,
            ts: doc.ts,
            session: doc.session,
            main: doc.main,
            kind: doc.kind,
            tool: doc.tool.as_deref(),
        }
    }
}

/// Buffers reused from doc to doc, so that checking one allocates nothing.
#[derive(Default)]
pub struct Scratch {
    folded: String,
    tf: Vec<u32>,
}

/// The docs a page shows, in order, before they are read back.
pub struct Chosen {
    hits: Vec<DocId>,
    next: Option<After>,
}

impl<'q> Plan<'q> {
    /// Checks `query` against `index`, resolves its session prefixes to
    /// the sessions `index` holds, and opens its cursor with `seal`, which
    /// also seals the page's. `index` must read as of one state for the
    /// whole search. Adds to `counts` each doc fed to it by a search with
    /// terms and each doc whose text it reads back to match against the
    /// terms and excluded terms.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError`] if `query` breaks a limit, has an empty term
    /// or one holding a NUL byte, has terms all too short to search for, or
    /// has both a cursor and a time range; if a session prefix names no
    /// session or more than one, the first in the order of the sessions,
    /// then the excluded sessions, offering the first of those sessions,
    /// each marked if the cursor pages on with it in the prefix's place when
    /// that prefix is the search's one failure; if its cursor does not open
    /// under the search, or its LSN is no longer held with its 8 bytes of
    /// the topic chain; if `index` fails or has no header; or if `interrupt`
    /// has stopped the search.
    pub fn new(
        index: &'q dyn IndexRead,
        query: &'q Query,
        seal: &'q dyn CursorSeal,
        interrupt: &'q Interrupt,
        counts: &'q Counts,
    ) -> Result<Self, SearchError> {
        query.check()?;
        interrupt.check()?;
        let filter = &query.filter;
        let kept = Self::resolve(index, &filter.sessions)?;
        let excluded = Self::resolve(index, &filter.exclude_sessions)?;
        let header = index
            .header()?
            .ok_or_else(|| StorageError::new("the index has no header"))?;
        let order = match query.order {
            Order::Relevance if query.terms.is_empty() => Order::Newest,
            order => order,
        };
        let sessions = Resolved::handles(&kept);
        let exclude_sessions = Resolved::handles(&excluded);
        let failed: Vec<(Input, &Resolved)> = (kept.iter().enumerate())
            .map(|(at, resolved)| (Input::Session(at), resolved))
            .chain(
                (excluded.iter().enumerate())
                    .map(|(at, resolved)| (Input::ExcludedSession(at), resolved)),
            )
            .filter(|(_, resolved)| !matches!(resolved, Resolved::One(_)))
            .collect();
        if let Some(&(input, first)) = failed.first() {
            let Resolved::Many(several) = first else {
                return Err(SearchError::UnknownSession(input));
            };
            let trial = (query.after.as_ref())
                .filter(|_| failed.len() == 1)
                .map(|sealed| Trial {
                    index,
                    seal,
                    sealed,
                    topic: header.topic,
                    query,
                    sessions: &sessions,
                    exclude_sessions: &exclude_sessions,
                    input,
                });
            let candidates = several
                .iter()
                .take(MAX_CANDIDATES)
                .map(|&session| {
                    let opens_cursor = match &trial {
                        None => false,
                        Some(trial) => {
                            interrupt.check()?;
                            trial.opens_with(session)?
                        }
                    };
                    Candidate::of(index, session, opens_cursor)
                })
                .collect::<Result<_, _>>()?;
            return Err(SearchError::Ambiguous(Ambiguous {
                input,
                candidates,
                more: several.len() > MAX_CANDIDATES,
            }));
        }
        let ad = CursorAd::new(header.topic, query, &sessions, &exclude_sessions);
        let (at, after, time) = match &query.after {
            None => (index.position()?, None, filter.time.clone()),
            Some(sealed) => {
                let (held, cursor) = Self::open(index, seal, sealed, &ad)?;
                (held, Some(cursor.after), cursor.time)
            }
        };
        let kept = (!sessions.is_empty())
            .then(|| Self::trees(index, &sessions, at.lsn))
            .transpose()?;
        let excluded = Self::trees(index, &exclude_sessions, at.lsn)?;
        let mut terms = query.terms.clone();
        terms.sort_unstable();
        Ok(Self {
            index,
            query,
            seal,
            interrupt,
            counts,
            matcher: Matcher::new(&terms, &query.exclude),
            order,
            kept,
            excluded,
            kinds: filter.kinds.iter().copied().collect(),
            tools: filter.tools.iter().map(String::as_str).collect(),
            ad,
            at,
            after,
            time,
            mains: RefCell::new(HashMap::new()),
        })
    }

    #[must_use]
    pub fn query(&self) -> &'q Query {
        self.query
    }

    /// Returns what stops the search, for a backend to ask in loops of its
    /// own.
    #[must_use]
    pub fn interrupt(&self) -> &'q Interrupt {
        self.interrupt
    }

    /// Returns the order the query runs in: [`Order::Relevance`] without
    /// terms runs as [`Order::Newest`].
    #[must_use]
    pub fn order(&self) -> Order {
        self.order
    }

    /// Returns the index position the page is computed at; no doc past it
    /// may be fed.
    #[must_use]
    pub fn at(&self) -> Lsn {
        self.at.lsn
    }

    /// Returns the cursor's key under a time order.
    #[must_use]
    pub fn after(&self) -> Option<TimeKey> {
        match self.after {
            Some(After::Newest(key) | After::Oldest(key)) => Some(key),
            _ => None,
        }
    }

    /// Returns the sessions of the trees of the sessions the query keeps, as
    /// of the page's position, or `None` if it keeps none. No doc of another
    /// session passes.
    #[must_use]
    pub fn kept_sessions(&self) -> Option<&HashSet<SessionHandle>> {
        self.kept.as_ref()
    }

    /// Returns the main session of `doc` as of the page's position, which a
    /// search collapsed by session keeps one hit of: `None` for a doc
    /// without a session.
    ///
    /// # Errors
    ///
    /// Returns the first error the index does.
    pub fn main_session(&self, doc: &DocView<'_>) -> Result<Option<SessionHandle>, StorageError> {
        let Some(stored) = doc.main else {
            return Ok(None);
        };
        if let Some(&main) = self.mains.borrow().get(&stored) {
            return Ok(Some(main));
        }
        let main = SessionTree::main_session(self.index, stored, self.at.lsn)?;
        self.mains.borrow_mut().insert(stored, main);
        Ok(Some(main))
    }

    /// Returns whether `doc` passes every part of the query and the
    /// cursor's time range, but the cursor's place. Reads its text with
    /// `text` only once it passes the filters, and only if the query has
    /// terms or excluded terms; a doc whose text does not read back, for
    /// which `text` gives `None`, passes none.
    ///
    /// # Errors
    ///
    /// Returns the error of `text`.
    pub fn admits<T: AsRef<str>>(
        &self,
        doc: &DocView<'_>,
        text: impl FnOnce() -> Result<Option<T>, SearchError>,
        scratch: &mut Scratch,
    ) -> Result<bool, SearchError> {
        self.fed();
        if !self.matcher.reads_text() {
            return Ok(self.filters(doc));
        }
        Ok(self.check(doc, text, scratch)?.is_some())
    }

    /// Returns the builder of a [`Order::Relevance`] page.
    #[must_use]
    pub fn ranked<'a>(&'a self, bump: &'a Bump) -> Ranked<'a> {
        Ranked {
            plan: self,
            bump,
            scratch: Scratch::default(),
            matches: Vec::new(),
        }
    }

    /// Returns the builder of a page in a time order.
    #[must_use]
    pub fn timeline(&self) -> Timeline<'_> {
        Timeline {
            plan: self,
            scratch: Scratch::default(),
            seen: HashSet::new(),
            hits: Vec::new(),
            more: false,
        }
    }

    /// Returns the page of `chosen`, reading each doc and its entry's
    /// printed reference with `read`, printing its handles among those of
    /// the plan's index, the main session's in place of its own under
    /// [`Collapse::Session`](super::Collapse::Session), and its tool among
    /// the docs up to the page's position, and sealing its cursor. A doc whose text does not
    /// read back, for which `read` gives `None`, is left out.
    ///
    /// # Errors
    ///
    /// Returns the first error `read` or the index does,
    /// [`SearchError::Seal`], or [`SearchError::Interrupted`].
    pub fn page(
        &self,
        chosen: Chosen,
        mut read: impl FnMut(DocId) -> Result<Option<(Doc, Printed)>, SearchError>,
    ) -> Result<Page, SearchError> {
        let hits = chosen
            .hits
            .into_iter()
            .filter_map(|id| {
                if let Err(error) = self.interrupt.check() {
                    return Some(Err(error));
                }
                read(id).transpose()
            })
            .map(|read| {
                let (doc, reference) = read?;
                let session = if self.collapses() {
                    self.main_session(&DocView::from(&doc))?
                } else {
                    doc.session
                };
                let session = session
                    .map(|session| self.index.printed_session(session))
                    .transpose()?;
                let tool = doc.printed_tool(self.index, self.at.lsn)?;
                Ok(Hit {
                    reference,
                    len: doc.text.len() as u64,
                    truncated: doc.truncated,
                    snippet: snippet(&doc.text, &self.matcher),
                    ts: doc.ts,
                    session,
                    kind: doc.kind,
                    tool,
                })
            })
            .collect::<Result<_, SearchError>>()?;
        let next = chosen
            .next
            .map(|after| {
                let cursor = Cursor::of(self.at, after, self.time.clone());
                self.seal.seal(&cursor, &self.ad)
            })
            .transpose()?;
        Ok(Page { hits, next })
    }

    fn check<T: AsRef<str>>(
        &self,
        doc: &DocView<'_>,
        text: impl FnOnce() -> Result<Option<T>, SearchError>,
        scratch: &mut Scratch,
    ) -> Result<Option<usize>, SearchError> {
        if !self.filters(doc) {
            return Ok(None);
        }
        let Some(text) = text()? else {
            return Ok(None);
        };
        self.counts.add_checked();
        Ok(self
            .matcher
            .matches(text.as_ref(), &mut scratch.folded, &mut scratch.tf))
    }

    /// Counts a doc fed to it as a candidate if the query has terms.
    fn fed(&self) {
        if !self.query.terms.is_empty() {
            self.counts.add_candidate();
        }
    }

    fn filters(&self, doc: &DocView<'_>) -> bool {
        self.time
            .as_ref()
            .is_none_or(|time| doc.ts.is_some_and(|ts| time.contains(&ts)))
            && (self.kept.as_ref())
                .is_none_or(|kept| doc.session.is_some_and(|s| kept.contains(&s)))
            && doc.session.is_none_or(|s| !self.excluded.contains(&s))
            && (self.kinds.is_empty() || self.kinds.contains(&doc.kind))
            && (self.tools.is_empty() || doc.tool.is_some_and(|tool| self.tools.contains(tool)))
    }

    fn limit(&self) -> usize {
        usize::from(self.query.limit)
    }

    fn collapses(&self) -> bool {
        self.query.collapse.is_some()
    }
}

/// What a session prefix of a search names.
enum Resolved {
    One(SessionHandle),
    None,
    /// The first sessions it names, in the order of their handles, one more
    /// than a search offers at most.
    Many(Vec<SessionHandle>),
}

impl Resolved {
    /// Returns the sessions of the prefixes that name one.
    fn handles(resolved: &[Self]) -> HashSet<SessionHandle> {
        resolved
            .iter()
            .filter_map(|resolved| match resolved {
                Self::One(session) => Some(*session),
                Self::None | Self::Many(_) => None,
            })
            .collect()
    }
}

impl Plan<'_> {
    /// Resolves each of `prefixes` against the sessions `index` holds.
    fn resolve(
        index: &dyn IndexRead,
        prefixes: &[HandlePrefix],
    ) -> Result<Vec<Resolved>, SearchError> {
        prefixes
            .iter()
            .map(|prefix| {
                let sessions = index.sessions_starting(prefix, MAX_CANDIDATES + 1)?;
                Ok(match sessions[..] {
                    [] => Resolved::None,
                    [only] => Resolved::One(only),
                    _ => Resolved::Many(sessions),
                })
            })
            .collect()
    }

    /// Returns the sessions of the trees of `named` as of `upto`.
    fn trees(
        index: &dyn IndexRead,
        named: &HashSet<SessionHandle>,
        upto: Lsn,
    ) -> Result<HashSet<SessionHandle>, StorageError> {
        let mut sessions = HashSet::new();
        for &session in named {
            sessions.extend(SessionTree::of(index, session, upto)?.sessions());
        }
        Ok(sessions)
    }

    /// Opens `sealed` with `seal` under `ad`, and returns the cursor with
    /// the checkpoint of `index` it was made at.
    fn open(
        index: &dyn IndexRead,
        seal: &dyn CursorSeal,
        sealed: &SealedCursor,
        ad: &CursorAd,
    ) -> Result<(Checkpoint, Cursor), SearchError> {
        let cursor = seal.open(sealed, ad).ok_or(SearchError::CursorUnopened)?;
        let held = index.checkpoint_at_or_before(cursor.lsn)?;
        if !cursor.matches(held) {
            return Err(SearchError::StaleCursor(cursor.lsn));
        }
        Ok((held, cursor))
    }
}

/// A search refused on its one failing input, a prefix naming more than
/// one session, whose cursor is tried with each session offered in the
/// prefix's place; `sessions` and `exclude_sessions` are what its other
/// prefixes resolve to.
struct Trial<'a> {
    index: &'a dyn IndexRead,
    seal: &'a dyn CursorSeal,
    sealed: &'a SealedCursor,
    topic: TopicId,
    query: &'a Query,
    sessions: &'a HashSet<SessionHandle>,
    exclude_sessions: &'a HashSet<SessionHandle>,
    input: Input,
}

impl Trial<'_> {
    /// Returns whether the cursor pages on with `session` in place of the
    /// prefix.
    fn opens_with(&self, session: SessionHandle) -> Result<bool, SearchError> {
        let (mut sessions, mut exclude_sessions) =
            (self.sessions.clone(), self.exclude_sessions.clone());
        match self.input {
            Input::Session(_) => sessions.insert(session),
            _ => exclude_sessions.insert(session),
        };
        let ad = CursorAd::new(self.topic, self.query, &sessions, &exclude_sessions);
        match Plan::open(self.index, self.seal, self.sealed, &ad) {
            Ok(_) => Ok(true),
            Err(SearchError::CursorUnopened | SearchError::StaleCursor(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

impl Candidate {
    /// Returns `session` as an ambiguous prefix offers it, by its newest
    /// doc.
    fn of(
        index: &dyn IndexRead,
        session: SessionHandle,
        opens_cursor: bool,
    ) -> Result<Self, SearchError> {
        let newest = index.newest_of(session)?;
        Ok(Self {
            handle: index.printed_session(session)?,
            ts: newest.ts,
            kind: newest.kind,
            text: Self::opening(&newest.text),
            len: newest.text.len() as u64,
            tool: None,
            session: None,
            opens_cursor,
        })
    }

    /// Returns `entry`, which `index` holds docs for, as an ambiguous
    /// reference offers it, by its first doc.
    ///
    /// # Panics
    ///
    /// Panics if `index` holds no doc of `entry`.
    pub(crate) fn of_entry<I: IndexRead + ?Sized>(
        index: &I,
        entry: Checkpoint,
    ) -> Result<Self, StorageError> {
        let before = DocId {
            lsn: Lsn(entry.lsn.0 - 1),
            n: u32::MAX,
        };
        let first = index
            .scan(Some(before), entry.lsn, 1)?
            .into_iter()
            .next()
            .expect("an entry offered has docs");
        Ok(Self {
            handle: index.printed_entry(entry)?,
            ts: first.ts,
            kind: first.kind,
            text: Self::opening(&first.text),
            len: first.text.len() as u64,
            tool: first.printed_tool(index, Lsn::MAX)?,
            session: first
                .session
                .map(|session| index.printed_session(session))
                .transpose()?,
            opens_cursor: false,
        })
    }

    /// Returns the start of `text` a candidate carries.
    fn opening(text: &str) -> String {
        text[..text.floor_char_boundary(SNIPPET_BYTES)].to_owned()
    }
}

/// Builds a [`Order::Relevance`] page from the matches, fed newest
/// [`DocId`] first.
pub struct Ranked<'a> {
    plan: &'a Plan<'a>,
    bump: &'a Bump,
    scratch: Scratch,
    matches: Vec<Match<'a>>,
}

impl Ranked<'_> {
    /// Offers the next doc, and breaks once [`RELEVANCE_CAP`] docs matched.
    /// Reads its text with `text` only if it passes the query's filters, as
    /// [`Plan::admits`] does.
    ///
    /// # Errors
    ///
    /// Returns the error of `text`, or [`SearchError::Interrupted`].
    pub fn push<T: AsRef<str>>(
        &mut self,
        doc: &DocView<'_>,
        text: impl FnOnce() -> Result<Option<T>, SearchError>,
    ) -> Result<ControlFlow<()>, SearchError> {
        self.plan.interrupt.check()?;
        self.plan.fed();
        if let Some(chars) = self.plan.check(doc, text, &mut self.scratch)? {
            let main_session = if self.plan.collapses() {
                self.plan.main_session(doc)?
            } else {
                None
            };
            self.matches.push(Match {
                key: TimeKey::new(doc.ts, doc.id),
                main_session,
                tf: self.bump.alloc_slice_copy(&self.scratch.tf),
                chars,
            });
            if self.matches.len() == RELEVANCE_CAP {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// # Errors
    ///
    /// Returns [`SearchError::Interrupted`].
    pub fn finish(self) -> Result<Chosen, SearchError> {
        self.plan.interrupt.check()?;
        let shown = match self.plan.after {
            Some(After::Rank(shown)) => shown,
            _ => 0,
        };
        let mut seen = HashSet::new();
        let mut ranked = rank(&self.matches).into_iter().filter(|&(i, _)| {
            !self.plan.collapses()
                || self.matches[i]
                    .main_session
                    .is_none_or(|session| seen.insert(session))
        });
        let hits: Vec<_> = ranked
            .by_ref()
            .skip(shown)
            .take(self.plan.limit())
            .map(|(i, _)| self.matches[i].key.doc)
            .collect();
        let more = ranked.next().is_some();
        Ok(Chosen {
            next: more.then(|| After::Rank(shown + hits.len())),
            hits,
        })
    }
}

/// Builds a page in a time order from the docs, fed in that order.
pub struct Timeline<'a> {
    plan: &'a Plan<'a>,
    scratch: Scratch,
    seen: HashSet<SessionHandle>,
    hits: Vec<TimeKey>,
    more: bool,
}

impl Timeline<'_> {
    /// Offers the next doc, and breaks once the page is full and another
    /// hit is known to follow. Reads its text as [`Plan::admits`] does.
    ///
    /// Docs at or before the cursor may be fed, and then only tell which
    /// main sessions had their hit on an earlier page. A backend that starts
    /// at the cursor answers that instead through `shown_earlier`, which is
    /// asked about each main session it has not fed a doc of under
    /// [`Collapse::Session`](super::Collapse::Session).
    ///
    /// # Errors
    ///
    /// Returns the error of `text` or `shown_earlier`, or
    /// [`SearchError::Interrupted`].
    pub fn push<T: AsRef<str>>(
        &mut self,
        doc: &DocView<'_>,
        text: impl FnOnce() -> Result<Option<T>, SearchError>,
        shown_earlier: impl FnOnce(SessionHandle) -> Result<bool, SearchError>,
    ) -> Result<ControlFlow<()>, SearchError> {
        self.plan.interrupt.check()?;
        if !self.plan.admits(doc, text, &mut self.scratch)? {
            return Ok(ControlFlow::Continue(()));
        }
        let key = TimeKey::new(doc.ts, doc.id);
        let follows = self
            .plan
            .after()
            .is_none_or(|cursor| match self.plan.order {
                Order::Oldest => key > cursor,
                _ => key < cursor,
            });
        if self.plan.collapses()
            && let Some(main) = self.plan.main_session(doc)?
        {
            if !self.seen.insert(main) {
                return Ok(ControlFlow::Continue(()));
            }
            if !follows || shown_earlier(main)? {
                return Ok(ControlFlow::Continue(()));
            }
        } else if !follows {
            return Ok(ControlFlow::Continue(()));
        }
        if self.hits.len() == self.plan.limit() {
            self.more = true;
            return Ok(ControlFlow::Break(()));
        }
        self.hits.push(key);
        Ok(ControlFlow::Continue(()))
    }

    #[must_use]
    pub fn finish(self) -> Chosen {
        let next = self.hits.last().filter(|_| self.more).map(|&key| {
            if self.plan.order == Order::Oldest {
                After::Oldest(key)
            } else {
                After::Newest(key)
            }
        });
        Chosen {
            hits: self.hits.into_iter().map(|key| key.doc).collect(),
            next,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use bumpalo::Bump;

    use super::{Chosen, DocView, Plan, Scratch};
    use crate::index::conformance::{HEADER, Parsed, apply, doc};
    use crate::index::{Doc, IndexRead, IndexWrite, Kind, MemoryIndex};
    use crate::log::Lsn;
    use crate::search::conformance::interrupt_after;
    use crate::search::{Counts, Filter, Interrupt, Order, PlainSeal, Query, SearchError};

    fn index() -> MemoryIndex {
        let mut index = MemoryIndex::new();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = (1..=6)
            .map(|lsn| Parsed {
                kind: if lsn % 2 == 0 {
                    Kind::Prompt
                } else {
                    Kind::Response
                },
                ..doc(lsn, 0, &format!("r{lsn}"), &format!("needle {lsn}"))
            })
            .collect();
        apply(&mut index, 6, docs);
        index
    }

    fn prompts(query: Query) -> Query {
        Query {
            filter: Filter {
                kinds: vec![Kind::Prompt],
                ..Filter::default()
            },
            ..query
        }
    }

    fn read_texts(query: &Query) -> Vec<u64> {
        let index = index();
        let docs = index.scan(None, Lsn(6), 6).unwrap();
        let counts = Counts::default();
        let plan = Plan::new(&index, query, &PlainSeal, &Interrupt::NEVER, &counts).unwrap();
        let read = RefCell::new(Vec::new());
        let text = |doc: &Doc| {
            let read = &read;
            let doc = doc.clone();
            move || {
                read.borrow_mut().push(doc.id.lsn.0);
                Ok::<_, SearchError>(Some(doc.text))
            }
        };
        let bump = Bump::new();
        if plan.order() == Order::Relevance {
            let mut ranked = plan.ranked(&bump);
            for doc in docs.iter().rev() {
                if ranked
                    .push(&DocView::from(doc), text(doc))
                    .unwrap()
                    .is_break()
                {
                    break;
                }
            }
            ranked.finish().unwrap();
        } else {
            let mut timeline = plan.timeline();
            let fed: Vec<&Doc> = if plan.order() == Order::Oldest {
                docs.iter().collect()
            } else {
                docs.iter().rev().collect()
            };
            for doc in fed {
                let flow = timeline
                    .push(&DocView::from(doc), text(doc), |_| Ok(false))
                    .unwrap();
                if flow.is_break() {
                    break;
                }
            }
            let _ = timeline.finish();
        }
        read.into_inner()
    }

    #[test]
    fn a_ranked_search_reads_the_text_of_only_the_docs_its_filters_pass() {
        let query = prompts(Query {
            terms: vec!["needle".to_owned()],
            ..Query::default()
        });
        assert_eq!(read_texts(&query), [6, 4, 2]);
    }

    #[test]
    fn a_timeline_with_terms_reads_the_text_of_only_the_docs_its_filters_pass() {
        for (order, read) in [(Order::Newest, [6, 4, 2]), (Order::Oldest, [2, 4, 6])] {
            let query = prompts(Query {
                terms: vec!["needle".to_owned()],
                order,
                ..Query::default()
            });
            assert_eq!(read_texts(&query), read, "{order:?}");
        }
    }

    #[test]
    fn a_timeline_without_terms_reads_no_text() {
        for limit in [1, 20] {
            for query in [
                Query {
                    limit,
                    ..Query::default()
                },
                prompts(Query {
                    limit,
                    ..Query::default()
                }),
            ] {
                assert_eq!(read_texts(&query), [0_u64; 0], "{query:?}");
            }
        }
    }

    #[test]
    fn excluded_terms_read_the_text_of_only_the_docs_the_filters_pass() {
        let query = prompts(Query {
            exclude: vec!["absent".to_owned()],
            ..Query::default()
        });
        assert_eq!(read_texts(&query), [6, 4, 2]);
    }

    #[test]
    fn a_page_leaves_out_a_hit_that_does_not_read_back_and_stops_once_interrupted() {
        let index = index();
        let docs = index.scan(None, Lsn(6), 6).unwrap();
        let chosen = || Chosen {
            hits: docs.iter().map(|doc| doc.id).collect(),
            next: None,
        };
        let query = Query::default();
        let counts = Counts::default();
        let plan = Plan::new(&index, &query, &PlainSeal, &Interrupt::NEVER, &counts).unwrap();
        let page = plan
            .page(chosen(), |id| {
                let entry = index.checkpoint_at_or_before(id.lsn)?;
                Ok((id.lsn.0 % 2 == 0).then(|| {
                    let doc = docs.iter().find(|doc| doc.id == id).unwrap().clone();
                    (doc, index.printed_entry(entry).unwrap())
                }))
            })
            .unwrap();
        let read: Vec<&str> = page
            .hits
            .iter()
            .map(|hit| hit.snippet.text.as_str())
            .collect();
        assert_eq!(read, ["needle 2", "needle 4", "needle 6"]);

        let (interrupt, _) = interrupt_after(1);
        let counts = Counts::default();
        let plan = Plan::new(&index, &query, &PlainSeal, &interrupt, &counts).unwrap();
        let stopped = plan.page(chosen(), |_| -> Result<Option<(Doc, _)>, _> {
            panic!("read after the interrupt")
        });
        assert!(matches!(stopped, Err(SearchError::Interrupted)));
    }

    #[test]
    fn admits_reads_a_doc_s_text_only_once_it_passes_the_filters_and_a_term_needs_it() {
        let index = index();
        let docs = index.scan(None, Lsn(6), 6).unwrap();
        let (response, prompt) = (&docs[0], &docs[1]);
        let unread = || -> Result<Option<&str>, SearchError> { panic!("the text was read") };
        let with_terms = prompts(Query {
            terms: vec!["needle".to_owned()],
            ..Query::default()
        });
        let without_terms = prompts(Query::default());
        let mut scratch = Scratch::default();
        for query in [&with_terms, &without_terms] {
            let counts = Counts::default();
            let plan = Plan::new(&index, query, &PlainSeal, &Interrupt::NEVER, &counts).unwrap();
            let admitted = plan.admits(&DocView::from(response), unread, &mut scratch);
            assert!(!admitted.unwrap());
        }
        let counts = Counts::default();
        let plan = Plan::new(
            &index,
            &without_terms,
            &PlainSeal,
            &Interrupt::NEVER,
            &counts,
        )
        .unwrap();
        let admitted = plan.admits(&DocView::from(prompt), unread, &mut scratch);
        assert!(admitted.unwrap());
        let counts = Counts::default();
        let plan = Plan::new(&index, &with_terms, &PlainSeal, &Interrupt::NEVER, &counts).unwrap();
        let text = || Ok(Some(prompt.text.as_str()));
        assert!(
            plan.admits(&DocView::from(prompt), text, &mut scratch)
                .unwrap()
        );
        let unreadable = || -> Result<Option<&str>, SearchError> { Ok(None) };
        assert!(
            !plan
                .admits(&DocView::from(prompt), unreadable, &mut scratch)
                .unwrap()
        );
        let failed = || -> Result<Option<&str>, SearchError> { Err(SearchError::Interrupted) };
        assert!(matches!(
            plan.admits(&DocView::from(prompt), failed, &mut scratch),
            Err(SearchError::Interrupted)
        ));
    }
}
