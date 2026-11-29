#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod fold;
mod grep;
mod interrupt;
mod matcher;
mod plan;
mod rank;
mod readers;
mod show;
mod snippet;

use std::ops::Range;

#[cfg(any(test, feature = "conformance"))]
pub use fold::fold;
pub use grep::GrepSearch;
pub use interrupt::Interrupt;
pub use readers::{MemoryReaders, Readers, SearchIndex, started};
pub use show::{
    CONTEXT_BYTES, ENTRY_BYTES, MAX_CONTEXT, MAX_READ_AROUND, SHOW_BYTES, Shown, ShownDoc,
    ShownEntry, TextPosition,
};

use crate::index::{
    Checkpoint, DocId, Kind, MAX_ID_BYTES, NulInTerm, Printed, SessionId, Timestamp, UnknownName,
    VariantArray,
};
use crate::log::{Digest, Lsn, StorageError};

/// What implementations of [`Search`] share, so that they check, rank and
/// page docs alike: a [`Plan`](backend::Plan) fed docs in a page's order.
pub mod backend {
    pub use super::plan::{Chosen, DocView, Plan, Ranked, Scratch, Timeline};
}

pub trait Search {
    /// Returns the page of docs that `query` selects, as of the index's
    /// position for a first page and as of the cursor's for later ones,
    /// unless `interrupt` stops it first.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError`] if the query is malformed, its cursor no
    /// longer matches the index, the store fails, or `interrupt` stops the
    /// search ([`SearchError::Interrupted`]).
    fn search(&self, query: &Query, interrupt: &Interrupt) -> Result<Page, SearchError>;
}

/// Most terms and excluded terms a query can hold, together.
pub const MAX_TERMS: usize = 16;
/// Longest term or excluded term, in bytes.
pub const MAX_TERM_BYTES: usize = 256;
/// Most items in each of a query's lists of sessions, excluded sessions and
/// tools, each at most [`MAX_ID_BYTES`](crate::index::MAX_ID_BYTES) long.
pub const MAX_LISTED: usize = 32;
/// Largest [`Query::limit`].
pub const MAX_LIMIT: u16 = 40;
/// Most matches [`Order::Relevance`] ranks: the newest by [`DocId`].
pub const RELEVANCE_CAP: usize = 2_000;
/// Longest [`Snippet::text`], in bytes.
pub const SNIPPET_BYTES: usize = 240;
/// Most sessions an [`Ambiguous`] prefix offers.
pub const MAX_CANDIDATES: usize = 5;

/// A search. `C` is its cursor: [`Cursor`] on the server, and the bytes
/// the server made on a client, which does not read them.
#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Query<C = Cursor> {
    /// Each must appear in a doc's text, ignoring case.
    pub terms: Vec<String>,
    /// None may appear in a doc's text, ignoring case.
    pub exclude: Vec<String>,
    pub filter: Filter,
    pub order: Order,
    pub collapse: Option<Collapse>,
    pub limit: u16,
    /// The [`Page::next`] of the previous page.
    pub after: Option<C>,
}

impl<C> Default for Query<C> {
    fn default() -> Self {
        Self {
            terms: Vec::new(),
            exclude: Vec::new(),
            filter: Filter::default(),
            order: Order::Relevance,
            collapse: None,
            limit: 20,
            after: None,
        }
    }
}

impl<C> Query<C> {
    /// Checks the query against the caps, whatever its cursor: every list
    /// short enough, every item of it short enough, no term empty or holding
    /// NUL, and some term long enough to search for.
    ///
    /// # Errors
    ///
    /// Returns the [`SearchError`] of the first cap the query passes.
    pub fn check(&self) -> Result<(), SearchError> {
        if !(1..=MAX_LIMIT).contains(&self.limit) {
            return Err(SearchError::Limit(self.limit));
        }
        let filter = &self.filter;
        for (list, len, max) in [
            ("terms", self.terms.len() + self.exclude.len(), MAX_TERMS),
            ("sessions", filter.sessions.len(), MAX_LISTED),
            (
                "excluded sessions",
                filter.exclude_sessions.len(),
                MAX_LISTED,
            ),
            ("kinds", filter.kinds.len(), Kind::VARIANTS.len()),
            ("tools", filter.tools.len(), MAX_LISTED),
        ] {
            if len > max {
                return Err(SearchError::TooMany { list, len, max });
            }
        }
        let session = |session: &SessionId| session.0.len();
        check_lengths(
            "terms",
            self.terms.iter().chain(&self.exclude).map(String::len),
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
        for term in self.terms.iter().chain(&self.exclude) {
            if term.is_empty() {
                return Err(SearchError::EmptyTerm);
            }
            if term.contains('\0') {
                return Err(NulInTerm.into());
            }
        }
        if !self.terms.is_empty() && self.terms.iter().all(|term| term.chars().nth(2).is_none()) {
            return Err(SearchError::ShortTerms);
        }
        Ok(())
    }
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

/// An entry by its LSN and the topic chain at it, which tells whether the
/// log or the index still holds the same entry there.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EntryRef {
    pub lsn: Lsn,
    pub topic_chain: Digest,
}

/// Narrows a query to docs that pass every non-empty part.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Filter {
    /// Docs without a time never pass a time filter.
    pub time: Option<Range<Timestamp>>,
    pub sessions: Vec<SessionId>,
    pub exclude_sessions: Vec<SessionId>,
    pub kinds: Vec<Kind>,
    pub tools: Vec<String>,
}

/// How a page is ordered. The time orders sort by [`TimeKey`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, strum::VariantArray, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Order {
    /// By BM25 over the terms, blended with recency at the top. Without
    /// terms, the same as [`Order::Newest`].
    Relevance,
    Newest,
    Oldest,
}

impl Order {
    /// Returns the order's name, such as `newest`.
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }
}

impl std::str::FromStr for Order {
    type Err = UnknownName;

    fn from_str(name: &str) -> Result<Self, UnknownName> {
        UnknownName::find(name, Self::VARIANTS, Self::name)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Collapse {
    /// One hit per session: the best under [`Order::Relevance`], the first
    /// under a time order. Docs without a session are kept each.
    Session,
}

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Page<C = Cursor> {
    pub hits: Vec<Hit>,
    /// The index position the page was computed at.
    pub at: Lsn,
    /// Where the next page starts, if there are more hits.
    pub next: Option<C>,
}

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Hit {
    pub doc: DocId,
    pub entry: EntryRef,
    /// Digest of the doc's text.
    pub text: Digest,
    /// Length in bytes of the doc's text.
    pub len: u64,
    /// Whether the text comes from a stub and lacks the line's middle.
    pub truncated: bool,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    /// Under [`Order::Relevance`] with terms only.
    pub score: Option<f32>,
    pub snippet: Snippet,
}

/// An excerpt of a doc's text, cut at character boundaries.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Snippet {
    pub text: String,
    /// Byte offset of the excerpt in the doc's text.
    pub start: usize,
    /// Byte ranges of the excerpt that matched a term, in order and apart.
    pub matches: Vec<Range<usize>>,
}

/// The input of a search that a failure refuses.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Input {
    /// [`Query::after`].
    After,
    /// The item of [`Filter::sessions`] at this place.
    Session(usize),
    /// The item of [`Filter::exclude_sessions`] at this place.
    ExcludedSession(usize),
}

/// A session prefix that more than one session starts with.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Ambiguous {
    pub input: Input,
    /// The first [`MAX_CANDIDATES`] of those sessions, in handle order.
    pub candidates: Vec<Candidate>,
    /// Whether more sessions than `candidates` start with the prefix.
    pub more: bool,
}

/// A session an ambiguous prefix could name, by its newest doc.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Candidate {
    pub handle: Printed,
    pub ts: Option<Timestamp>,
    pub kind: Kind,
    /// At most [`SNIPPET_BYTES`] from the start of the doc's text, cut at a
    /// character boundary.
    pub text: String,
    /// Length in bytes of the doc's whole text.
    pub len: u64,
}

/// Where a page ends: the index position it was computed at, so later pages
/// see the same docs, and the last hit's place in the order.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Cursor {
    pub at: Checkpoint,
    pub after: After,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum After {
    /// The number of hits on earlier pages of a [`Order::Relevance`] search.
    Rank(usize),
    Newest(TimeKey),
    Oldest(TimeKey),
}

/// A doc's place in the time orders: its time, then its [`DocId`]. A doc
/// without a time sorts as the earliest possible one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TimeKey {
    pub ts: Timestamp,
    pub doc: DocId,
}

impl TimeKey {
    /// The time of a doc that has none.
    pub const UNDATED: Timestamp = Timestamp(i64::MIN);

    #[must_use]
    pub fn new(ts: Option<Timestamp>, doc: DocId) -> Self {
        Self {
            ts: ts.unwrap_or(Self::UNDATED),
            doc,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error("every search term is shorter than three characters, too short to search for")]
    ShortTerms,
    #[error("search term is empty")]
    EmptyTerm,
    #[error(transparent)]
    NulInTerm(#[from] NulInTerm),
    #[error("{list} holds {len} items, more than {max}")]
    TooMany {
        list: &'static str,
        len: usize,
        max: usize,
    },
    #[error("an item of {list} is {len} bytes long, more than {max}")]
    TooLong {
        list: &'static str,
        len: usize,
        max: usize,
    },
    #[error("limit {0} is not in 1..={MAX_LIMIT}")]
    Limit(u16),
    #[error("cursor is from an index that no longer holds what it saw up to {0:?}")]
    StaleCursor(Lsn),
    #[error("cursor is for another order")]
    CursorOrder,
    #[error("the search was stopped: its deadline passed or it was cancelled")]
    Interrupted,
    #[error(transparent)]
    Storage(#[from] StorageError),
}
