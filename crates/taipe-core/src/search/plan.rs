use std::collections::HashSet;
use std::ops::ControlFlow;

use bumpalo::Bump;

use super::matcher::Matcher;
use super::rank::{Candidate, rank};
use super::snippet::snippet;
use super::{
    After, Cursor, EntryRef, Hit, Interrupt, MAX_EXCLUDED, MAX_LIMIT, MAX_LISTED, MAX_TERM_BYTES,
    MAX_TERMS, Order, Page, Query, RELEVANCE_CAP, SearchError, TimeKey,
};
use crate::index::{
    Checkpoint, Doc, DocId, IndexRead, Kind, MAX_ID_BYTES, NulInTerm, SessionId, Timestamp,
    VariantArray,
};
use crate::log::{Digest, Lsn};

/// A query checked against the index it searches: where it reads the index,
/// and how it decides doc by doc. Implementations of [`Search`] feed it docs
/// through [`Ranked`] or [`Timeline`] and read back the docs it chooses.
/// Both stop with [`SearchError::Interrupted`] once its [`Interrupt`] does,
/// asking it once per doc fed and per hit read back.
///
/// [`Search`]: super::Search
pub struct Plan<'q> {
    query: &'q Query,
    interrupt: &'q Interrupt,
    matcher: Matcher,
    order: Order,
    sessions: HashSet<&'q str>,
    exclude_sessions: HashSet<&'q str>,
    kinds: HashSet<Kind>,
    tools: HashSet<&'q str>,
    exclude_texts: HashSet<Digest>,
    at: Checkpoint,
    after: Option<After>,
    excluded: HashSet<Lsn>,
    ignored: Vec<usize>,
}

/// What a search decides a doc by, borrowed from wherever it is stored.
#[derive(Clone, Copy, Debug)]
pub struct DocView<'a> {
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<&'a str>,
    pub kind: Kind,
    pub tool: Option<&'a str>,
    pub text: &'a str,
}

impl<'a> From<&'a Doc> for DocView<'a> {
    fn from(doc: &'a Doc) -> Self {
        Self {
            id: doc.id,
            ts: doc.ts,
            session: doc.session.as_ref().map(|session| session.0.as_str()),
            kind: doc.kind,
            tool: doc.tool.as_deref(),
            text: &doc.text,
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
    hits: Vec<(DocId, Option<f32>)>,
    next: Option<After>,
}

impl<'q> Plan<'q> {
    /// # Errors
    ///
    /// Returns [`SearchError`] if `query` breaks a limit, has an empty term
    /// or one holding a NUL byte, or has terms all too short to search for;
    /// if its cursor is from another order or names a checkpoint `index` no
    /// longer holds; if `index` fails; or if `interrupt` has already
    /// stopped the search.
    pub fn new(
        index: &dyn IndexRead,
        query: &'q Query,
        interrupt: &'q Interrupt,
    ) -> Result<Self, SearchError> {
        check_limits(query)?;
        interrupt.check()?;
        let order = match query.order {
            Order::Relevance if query.terms.is_empty() => Order::Newest,
            order => order,
        };
        let (at, after) = match query.after {
            None => (index.position()?, None),
            Some(cursor) => {
                if index.checkpoint_at_or_before(cursor.at.lsn)? != cursor.at {
                    return Err(SearchError::StaleCursor(cursor.at.lsn));
                }
                match (order, cursor.after) {
                    (Order::Relevance, After::Rank(_))
                    | (Order::Newest, After::Newest(_))
                    | (Order::Oldest, After::Oldest(_)) => (cursor.at, Some(cursor.after)),
                    _ => return Err(SearchError::CursorOrder),
                }
            }
        };
        let mut excluded = HashSet::new();
        let mut ignored = Vec::new();
        for (position, entry) in query.exclude_entries.iter().enumerate() {
            let held = entry.lsn > Lsn(0)
                && entry.lsn <= at.lsn
                && index.checkpoint_at_or_before(entry.lsn)?
                    == Checkpoint {
                        lsn: entry.lsn,
                        topic_chain: entry.topic_chain,
                    };
            if held {
                excluded.insert(entry.lsn);
            } else {
                ignored.push(position);
            }
        }
        let filter = &query.filter;
        let names = |sessions: &'q [crate::index::SessionId]| {
            sessions.iter().map(|session| session.0.as_str()).collect()
        };
        Ok(Self {
            query,
            interrupt,
            matcher: Matcher::new(&query.terms, &query.exclude),
            order,
            sessions: names(&filter.sessions),
            exclude_sessions: names(&filter.exclude_sessions),
            kinds: filter.kinds.iter().copied().collect(),
            tools: filter.tools.iter().map(String::as_str).collect(),
            exclude_texts: query.exclude_texts.iter().copied().collect(),
            at,
            after,
            excluded,
            ignored,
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

    /// Returns the session if the filter admits exactly one.
    #[must_use]
    pub fn session(&self) -> Option<&'q str> {
        match &self.query.filter.sessions[..] {
            [only] => Some(&only.0),
            _ => None,
        }
    }

    /// Returns whether `doc` passes every part of the query but the cursor.
    pub fn admits(&self, doc: &DocView<'_>, scratch: &mut Scratch) -> bool {
        self.check(doc, scratch).is_some()
    }

    /// Returns the builder of a [`Order::Relevance`] page.
    #[must_use]
    pub fn ranked<'a>(&'a self, bump: &'a Bump) -> Ranked<'a> {
        Ranked {
            plan: self,
            bump,
            scratch: Scratch::default(),
            candidates: Vec::new(),
        }
    }

    /// Returns the builder of a page in a time order.
    #[must_use]
    pub fn timeline<'a>(&'a self, bump: &'a Bump) -> Timeline<'a> {
        Timeline {
            plan: self,
            bump,
            scratch: Scratch::default(),
            seen: HashSet::new(),
            hits: Vec::new(),
            more: false,
        }
    }

    /// Returns the page of `chosen`, reading each doc and the topic chain at
    /// its entry with `read`.
    ///
    /// # Errors
    ///
    /// Returns the first error `read` does, or [`SearchError::Interrupted`].
    pub fn page(
        &self,
        chosen: Chosen,
        mut read: impl FnMut(DocId) -> Result<(Doc, Digest), SearchError>,
    ) -> Result<Page, SearchError> {
        let hits = chosen
            .hits
            .into_iter()
            .map(|(id, score)| {
                self.interrupt.check()?;
                let (doc, topic_chain) = read(id)?;
                Ok(Hit {
                    doc: doc.id,
                    entry: EntryRef {
                        lsn: doc.id.lsn,
                        topic_chain,
                    },
                    text: Digest::of(doc.text.as_bytes()),
                    len: doc.text.len() as u64,
                    truncated: doc.truncated,
                    snippet: snippet(&doc.text, &self.matcher),
                    ts: doc.ts,
                    session: doc.session,
                    agent: doc.agent,
                    kind: doc.kind,
                    tool: doc.tool,
                    call: doc.call,
                    score,
                })
            })
            .collect::<Result<_, SearchError>>()?;
        Ok(Page {
            hits,
            at: self.at.lsn,
            next: chosen.next.map(|after| Cursor { at: self.at, after }),
            ignored: self.ignored.clone(),
        })
    }

    /// Returns the length in characters of `doc`'s text if it passes, with
    /// each term's frequency in `scratch.tf`.
    fn check(&self, doc: &DocView<'_>, scratch: &mut Scratch) -> Option<usize> {
        if self.excluded.contains(&doc.id.lsn) || !self.filters(doc) {
            return None;
        }
        self.matcher
            .matches(doc.text, &mut scratch.folded, &mut scratch.tf)
    }

    fn filters(&self, doc: &DocView<'_>) -> bool {
        let filter = &self.query.filter;
        filter
            .time
            .as_ref()
            .is_none_or(|time| doc.ts.is_some_and(|ts| time.contains(&ts)))
            && (self.sessions.is_empty() || doc.session.is_some_and(|s| self.sessions.contains(s)))
            && doc
                .session
                .is_none_or(|s| !self.exclude_sessions.contains(s))
            && (self.kinds.is_empty() || self.kinds.contains(&doc.kind))
            && (self.tools.is_empty() || doc.tool.is_some_and(|tool| self.tools.contains(tool)))
            && (self.exclude_texts.is_empty()
                || !self
                    .exclude_texts
                    .contains(&Digest::of(doc.text.as_bytes())))
    }

    fn limit(&self) -> usize {
        usize::from(self.query.limit)
    }

    fn collapses(&self) -> bool {
        self.query.collapse.is_some()
    }
}

fn check_limits(query: &Query) -> Result<(), SearchError> {
    if !(1..=MAX_LIMIT).contains(&query.limit) {
        return Err(SearchError::Limit(query.limit));
    }
    let filter = &query.filter;
    for (list, len, max) in [
        ("terms", query.terms.len() + query.exclude.len(), MAX_TERMS),
        ("sessions", filter.sessions.len(), MAX_LISTED),
        (
            "excluded sessions",
            filter.exclude_sessions.len(),
            MAX_LISTED,
        ),
        ("kinds", filter.kinds.len(), Kind::VARIANTS.len()),
        ("tools", filter.tools.len(), MAX_LISTED),
        (
            "excluded entries",
            query.exclude_entries.len(),
            MAX_EXCLUDED,
        ),
        ("excluded texts", query.exclude_texts.len(), MAX_EXCLUDED),
    ] {
        if len > max {
            return Err(SearchError::TooMany { list, len, max });
        }
    }
    let session = |session: &SessionId| session.0.len();
    check_lengths(
        "terms",
        query.terms.iter().chain(&query.exclude).map(String::len),
        MAX_TERM_BYTES,
    )?;
    check_lengths(
        "sessions",
        filter.sessions.iter().map(session),
        MAX_ID_BYTES,
    )?;
    check_lengths(
        "excluded sessions",
        filter.exclude_sessions.iter().map(session),
        MAX_ID_BYTES,
    )?;
    check_lengths("tools", filter.tools.iter().map(String::len), MAX_ID_BYTES)?;
    for term in query.terms.iter().chain(&query.exclude) {
        if term.is_empty() {
            return Err(SearchError::EmptyTerm);
        }
        if term.contains('\0') {
            return Err(NulInTerm.into());
        }
    }
    if !query.terms.is_empty() && query.terms.iter().all(|term| term.chars().nth(2).is_none()) {
        return Err(SearchError::ShortTerms);
    }
    Ok(())
}

fn check_lengths(
    list: &'static str,
    mut lens: impl Iterator<Item = usize>,
    max: usize,
) -> Result<(), SearchError> {
    match lens.find(|&len| len > max) {
        Some(len) => Err(SearchError::TooLong { list, len, max }),
        None => Ok(()),
    }
}

/// Builds a [`Order::Relevance`] page from the matches, fed newest
/// [`DocId`] first.
pub struct Ranked<'a> {
    plan: &'a Plan<'a>,
    bump: &'a Bump,
    scratch: Scratch,
    candidates: Vec<Candidate<'a>>,
}

impl Ranked<'_> {
    /// Offers the next doc, and breaks once [`RELEVANCE_CAP`] docs matched.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::Interrupted`].
    pub fn push(&mut self, doc: &DocView<'_>) -> Result<ControlFlow<()>, SearchError> {
        self.plan.interrupt.check()?;
        if let Some(chars) = self.plan.check(doc, &mut self.scratch) {
            self.candidates.push(Candidate {
                key: TimeKey::new(doc.ts, doc.id),
                session: doc.session.map(|session| &*self.bump.alloc_str(session)),
                tf: self.bump.alloc_slice_copy(&self.scratch.tf),
                chars,
            });
            if self.candidates.len() == RELEVANCE_CAP {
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
        let mut ranked = rank(&self.candidates).into_iter().filter(|&(i, _)| {
            !self.plan.collapses()
                || self.candidates[i]
                    .session
                    .is_none_or(|session| seen.insert(session))
        });
        let hits: Vec<_> = ranked
            .by_ref()
            .skip(shown)
            .take(self.plan.limit())
            .map(|(i, score)| (self.candidates[i].key.doc, Some(score)))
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
    bump: &'a Bump,
    scratch: Scratch,
    seen: HashSet<&'a str>,
    hits: Vec<TimeKey>,
    more: bool,
}

impl Timeline<'_> {
    /// Offers the next doc, and breaks once the page is full and another
    /// hit is known to follow.
    ///
    /// Docs at or before the cursor may be fed, and then only tell which
    /// sessions had their hit on an earlier page. A backend that starts at
    /// the cursor answers that instead through `shown_earlier`, which is
    /// asked about each session it has not fed a doc of under
    /// [`Collapse::Session`](super::Collapse::Session).
    ///
    /// # Errors
    ///
    /// Returns the error of `shown_earlier`, or [`SearchError::Interrupted`].
    pub fn push(
        &mut self,
        doc: &DocView<'_>,
        shown_earlier: impl FnOnce(&str) -> Result<bool, SearchError>,
    ) -> Result<ControlFlow<()>, SearchError> {
        self.plan.interrupt.check()?;
        if self.plan.check(doc, &mut self.scratch).is_none() {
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
            && let Some(session) = doc.session
        {
            if self.seen.contains(session) {
                return Ok(ControlFlow::Continue(()));
            }
            self.seen.insert(self.bump.alloc_str(session));
            if !follows || shown_earlier(session)? {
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
            hits: self.hits.into_iter().map(|key| (key.doc, None)).collect(),
            next,
        }
    }
}
