#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod cursor;
mod fold;
mod grep;
mod interrupt;
mod matcher;
mod plan;
mod rank;
mod readers;
mod show;
mod snippet;

use std::cell::Cell;
use std::ops::Range;

#[cfg(any(test, feature = "conformance"))]
pub use cursor::PlainSeal;
pub use cursor::{Cursor, CursorAd, CursorSeal, MAX_CURSOR, SealError, SealedCursor};
#[cfg(any(test, feature = "conformance"))]
pub use fold::fold;
pub use grep::GrepSearch;
pub use interrupt::Interrupt;
pub use readers::{MemoryReaders, Readers, SearchIndex, started};
pub use show::{
    CONTEXT_BYTES, ENTRY_BYTES, MAX_CONTEXT, MAX_READ_AROUND, MAX_READ_PAST, SHOW_BYTES, Shown,
    ShownDoc, ShownEntry, TextPosition,
};

pub use crate::index::TimeKey;
use crate::index::{
    HandlePrefix, Kind, NulInTerm, Parsers, Printed, Timestamp, UnknownName, VariantArray,
};
use crate::log::{Lsn, StorageError};

/// What implementations of [`Search`] share, so that they check, rank and
/// page docs alike: a [`Plan`](backend::Plan) fed docs in a page's order.
pub mod backend {
    pub use super::plan::{Chosen, DocView, Plan, Ranked, Scratch, Timeline};
}

pub trait Search {
    /// Returns the page of docs that `query` selects, as of the index's
    /// position for a first page and as of the cursor's for later ones,
    /// unless `interrupt` stops it first. `seal` opens the query's cursor
    /// and seals the page's. Adds to `counts` as it runs, whether it then
    /// returns a page or fails.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError`] if the query is malformed, its cursor does
    /// not open or no longer matches the index, the store fails, no cursor
    /// can be sealed, or `interrupt` stops the search
    /// ([`SearchError::Interrupted`]).
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &Counts,
    ) -> Result<Page, SearchError>;
}

/// What searches added up as they ran: the docs fed to their
/// [`Plan`](backend::Plan) by a search with terms, and the docs whose text
/// was read back and matched against the terms and excluded terms.
#[derive(Default, Debug)]
pub struct Counts {
    candidates: Cell<u64>,
    checked: Cell<u64>,
}

impl Counts {
    #[must_use]
    pub fn candidates(&self) -> u64 {
        self.candidates.get()
    }

    #[must_use]
    pub fn checked(&self) -> u64 {
        self.checked.get()
    }

    fn add_candidate(&self) {
        self.candidates.set(self.candidates.get() + 1);
    }

    fn add_checked(&self) {
        self.checked.set(self.checked.get() + 1);
    }
}

/// Most terms and excluded terms a query can hold, together.
pub const MAX_TERMS: usize = 16;
/// Longest term or excluded term, in bytes.
pub const MAX_TERM_BYTES: usize = 256;
/// Most items in each of a query's lists of sessions, excluded sessions and
/// tools; a tool is at most [`Parsers::MAX_TOOL_AND_CALL_BYTES`] long.
pub const MAX_LISTED: usize = 32;
/// Largest [`Query::limit`].
pub const MAX_LIMIT: u16 = 40;
/// Most matches [`Order::Relevance`] ranks: the newest by
/// [`DocId`](crate::index::DocId).
pub const RELEVANCE_CAP: usize = 2_000;
/// Longest [`Snippet::text`], in bytes.
pub const SNIPPET_BYTES: usize = 240;
/// Most sessions or entries an ambiguous prefix offers.
pub const MAX_CANDIDATES: usize = 5;

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Query {
    /// Each must appear in a doc's text, ignoring case.
    pub terms: Vec<String>,
    /// None may appear in a doc's text, ignoring case.
    pub exclude: Vec<String>,
    pub filter: Filter,
    pub order: Order,
    pub collapse: Option<Collapse>,
    pub limit: u16,
    /// The [`Page::next`] of the previous page.
    pub after: Option<SealedCursor>,
}

impl Default for Query {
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

impl Query {
    /// Checks the query against the caps: every list short enough, every
    /// item of it short enough, no term empty or holding NUL, some term long
    /// enough to search for, and no time range beside a cursor.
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
        check_lengths(
            "terms",
            self.terms.iter().chain(&self.exclude).map(String::len),
            MAX_TERM_BYTES,
        )?;
        check_lengths(
            "tools",
            filter.tools.iter().map(String::len),
            Parsers::MAX_TOOL_AND_CALL_BYTES,
        )?;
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
        if self.after.is_some() && filter.time.is_some() {
            return Err(SearchError::TimeWithCursor);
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

/// Narrows a query to docs that pass every non-empty part.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Filter {
    /// Docs without a time never pass a time filter.
    pub time: Option<Range<Timestamp>>,
    /// Each names the one session the index holds whose handle starts with
    /// it.
    pub sessions: Vec<HandlePrefix>,
    pub exclude_sessions: Vec<HandlePrefix>,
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
pub struct Page {
    pub hits: Vec<Hit>,
    /// Where the next page starts, if there are more hits.
    pub next: Option<SealedCursor>,
}

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Hit {
    /// The entry's reference, as printed.
    pub reference: Printed,
    /// Length in bytes of the doc's text.
    pub len: u64,
    /// Whether the text is of the line's two ends and lacks its middle.
    pub truncated: bool,
    pub ts: Option<Timestamp>,
    pub session: Option<Printed>,
    pub kind: Kind,
    pub tool: Option<String>,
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

/// The input of a request that a failure refuses.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Input {
    /// [`Query::after`].
    After,
    /// The item of [`Filter::sessions`] at this place.
    Session(usize),
    /// The item of [`Filter::exclude_sessions`] at this place.
    ExcludedSession(usize),
    /// The entry reference a show names.
    Entry,
}

/// A session prefix that more than one session starts with, or an entry
/// reference's prefix that more than one entry's topic chain begins with.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Ambiguous {
    pub input: Input,
    /// The first [`MAX_CANDIDATES`] of those sessions or entries, in the
    /// index's order: by handle for sessions; by the topic chain's first 4
    /// bytes, then by LSN, for entries.
    pub candidates: Vec<Candidate>,
    /// Whether more than `candidates` start with the prefix.
    pub more: bool,
}

/// A session or an entry an ambiguous prefix could name: a session by its
/// newest doc, an entry by its first doc.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Candidate {
    /// The session's handle or the entry's reference, as printed.
    pub handle: Printed,
    pub ts: Option<Timestamp>,
    pub kind: Kind,
    /// At most [`SNIPPET_BYTES`] from the start of the doc's text, cut at a
    /// character boundary.
    pub text: String,
    /// Length in bytes of the doc's whole text.
    pub len: u64,
    /// The doc's tool; for an entry only.
    pub tool: Option<String>,
    /// The doc's session, as printed; for an entry only.
    pub session: Option<Printed>,
    /// Whether the search's cursor pages on with this session in place of
    /// the refused prefix, which was the search's one input to fail.
    pub opens_cursor: bool,
}

/// The last hit's place in a page's order.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum After {
    /// The number of hits on earlier pages of a [`Order::Relevance`] search.
    Rank(usize),
    Newest(TimeKey),
    Oldest(TimeKey),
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
    #[error(
        "the cursor does not open: it was changed, is another search's, or was sealed under another key"
    )]
    CursorUnopened,
    #[error("cursor is from an index that no longer holds what it saw up to LSN {0}")]
    StaleCursor(Lsn),
    #[error("a search with a cursor keeps its first page's time range, and takes none")]
    TimeWithCursor,
    #[error("no session starts with {0:?}")]
    UnknownSession(Input),
    #[error("more than one session starts with {:?}", .0.input)]
    Ambiguous(Ambiguous),
    #[error("the search was stopped: its deadline passed or it was cancelled")]
    Interrupted,
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Seal(#[from] SealError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_cursor_error_formats_lsn_in_decimal() {
        assert_eq!(
            SearchError::StaleCursor(Lsn(42)).to_string(),
            "cursor is from an index that no longer holds what it saw up to LSN 42"
        );
    }
}
