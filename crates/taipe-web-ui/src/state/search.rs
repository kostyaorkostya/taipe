//! Search form, term parsers (space+quoted and literal chips), live
//! `Query::check()` validation, search hits pagination, and error/ambiguous
//! view state.

use std::ops::Range;

use jiff::Timestamp as JiffTimestamp;
use taipe_core::index::{HandlePrefix, Kind, RefPrefix, Timestamp};
use taipe_core::search::{
    Candidate, Collapse, Filter, Hit, Input, Order, Page, Query, SealedCursor, SearchError,
};
use taipe_query_cli::When;
use taipe_query_cli::args::DEFAULT_LIMIT;
use taipe_wire::query::{Failure, Reason, SearchArgs};

use crate::queue::{ConnectionLoss, DeliverError, QueueError};
use crate::route::{RouteTopic, SearchRoute};

#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub enum TermInputMode {
    /// Space-separated words with `"quoted phrases"` (default).
    #[default]
    Parsed,
    /// Explicit literal chips where every chip is sent verbatim without
    /// quote or whitespace splitting.
    LiteralChips,
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum TermParseError {
    #[error("unclosed quote in search terms")]
    UnclosedQuote,
}

/// Parses space-separated terms with `"quoted phrases"` supporting `\"` and
/// `\\` escapes inside double quotes.
pub fn parse_search_terms(input: &str) -> Result<Vec<String>, TermParseError> {
    let mut terms = Vec::new();
    let mut current = String::new();
    let mut in_term = false;
    let mut chars = input.chars();

    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => {
                if in_term {
                    terms.push(std::mem::take(&mut current));
                    in_term = false;
                }
            }
            '"' => {
                in_term = true;
                let mut closed = false;
                while let Some(inner) = chars.next() {
                    match inner {
                        '"' => {
                            closed = true;
                            break;
                        }
                        '\\' => match chars.next() {
                            Some(escaped @ ('"' | '\\')) => current.push(escaped),
                            Some(other) => {
                                current.push('\\');
                                current.push(other);
                            }
                            None => return Err(TermParseError::UnclosedQuote),
                        },
                        other => current.push(other),
                    }
                }
                if !closed {
                    return Err(TermParseError::UnclosedQuote);
                }
            }
            other => {
                in_term = true;
                current.push(other);
            }
        }
    }

    if in_term {
        terms.push(current);
    }
    Ok(terms)
}

/// Formats literal terms into a single string that [`parse_search_terms`]
/// reads back identically.
pub fn format_search_terms(terms: &[String]) -> String {
    terms
        .iter()
        .map(|term| {
            let needs_quotes =
                term.is_empty() || term.chars().any(|c| c.is_whitespace() || c == '"');
            if !needs_quotes {
                return term.clone();
            }
            let mut quoted = String::with_capacity(term.len() + 2);
            quoted.push('"');
            for c in term.chars() {
                if c == '"' || c == '\\' {
                    quoted.push('\\');
                }
                quoted.push(c);
            }
            quoted.push('"');
            quoted
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum SearchValidationError {
    #[error(transparent)]
    Terms(#[from] TermParseError),
    #[error("invalid `since` time: {0}")]
    Since(String),
    #[error("invalid `until` time: {0}")]
    Until(String),
    #[error("`since` must not be after `until`")]
    InvertedTimeRange,
    #[error("invalid session filter `{value}`: {detail}")]
    Session { value: String, detail: String },
    #[error("invalid excluded session `{value}`: {detail}")]
    ExcludeSession { value: String, detail: String },
    #[error("{0}")]
    Query(String),
}

#[derive(Clone, PartialEq, Debug)]
pub struct SearchForm {
    pub input_mode: TermInputMode,
    pub query_input: String,
    pub literal_chips: Vec<String>,
    pub chip_draft: String,
    pub filters_expanded: bool,
    pub exclude: Vec<String>,
    pub kinds: Vec<Kind>,
    pub since: String,
    pub until: String,
    pub tools: Vec<String>,
    pub sessions: Vec<String>,
    pub exclude_sessions: Vec<String>,
    pub order: Order,
    pub collapse: bool,
    pub limit: u16,
}

impl Default for SearchForm {
    fn default() -> Self {
        Self {
            input_mode: TermInputMode::Parsed,
            query_input: String::new(),
            literal_chips: Vec::new(),
            chip_draft: String::new(),
            filters_expanded: false,
            exclude: Vec::new(),
            kinds: Vec::new(),
            since: String::new(),
            until: String::new(),
            tools: Vec::new(),
            sessions: Vec::new(),
            exclude_sessions: Vec::new(),
            order: Order::Relevance,
            collapse: false,
            limit: DEFAULT_LIMIT,
        }
    }
}

impl SearchForm {
    pub fn from_route(route: &SearchRoute) -> Self {
        let mut form = Self {
            exclude: route.exclude.clone(),
            kinds: route.kinds.clone(),
            since: route
                .since
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
            until: route
                .until
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
            tools: route.tools.clone(),
            sessions: route.sessions.clone(),
            exclude_sessions: route.exclude_sessions.clone(),
            order: route.order,
            collapse: route.collapse,
            limit: route.limit,
            ..Self::default()
        };
        let needs_chips = route
            .terms
            .iter()
            .any(|term| term.contains('\n') || term.contains('\r'));
        if needs_chips {
            form.input_mode = TermInputMode::LiteralChips;
            form.literal_chips.clone_from(&route.terms);
        } else {
            form.input_mode = TermInputMode::Parsed;
            form.query_input = format_search_terms(&route.terms);
        }
        form
    }

    /// Switches between space+quoted input and explicit literal-chip mode,
    /// preserving the current terms when valid.
    pub fn set_input_mode(&mut self, mode: TermInputMode) -> Result<(), TermParseError> {
        if self.input_mode == mode {
            return Ok(());
        }
        match mode {
            TermInputMode::LiteralChips => {
                let parsed = parse_search_terms(&self.query_input)?;
                self.literal_chips = parsed;
                self.chip_draft.clear();
                self.input_mode = TermInputMode::LiteralChips;
            }
            TermInputMode::Parsed => {
                let mut terms = self.literal_chips.clone();
                if !self.chip_draft.is_empty() {
                    terms.push(std::mem::take(&mut self.chip_draft));
                }
                self.query_input = format_search_terms(&terms);
                self.input_mode = TermInputMode::Parsed;
            }
        }
        Ok(())
    }

    pub fn add_chip(&mut self, term: String) {
        if !term.is_empty() {
            self.literal_chips.push(term);
        }
    }

    pub fn commit_chip_draft(&mut self) {
        let draft = std::mem::take(&mut self.chip_draft);
        self.add_chip(draft);
    }

    pub fn remove_chip(&mut self, index: usize) {
        if index < self.literal_chips.len() {
            self.literal_chips.remove(index);
        }
    }

    pub fn toggle_filters(&mut self) {
        self.filters_expanded = !self.filters_expanded;
    }

    pub fn toggle_kind(&mut self, kind: Kind) {
        if let Some(pos) = self.kinds.iter().position(|&item| item == kind) {
            self.kinds.remove(pos);
        } else {
            self.kinds.push(kind);
            self.kinds.sort();
        }
    }

    pub fn include_session(&mut self, handle: &str) {
        let lowered = handle.trim().to_ascii_lowercase();
        if lowered.is_empty() {
            return;
        }
        self.exclude_sessions
            .retain(|item| !item.eq_ignore_ascii_case(&lowered));
        if !self
            .sessions
            .iter()
            .any(|item| item.eq_ignore_ascii_case(&lowered))
        {
            self.sessions.push(lowered);
        }
    }

    pub fn exclude_session(&mut self, handle: &str) {
        let lowered = handle.trim().to_ascii_lowercase();
        if lowered.is_empty() {
            return;
        }
        self.sessions
            .retain(|item| !item.eq_ignore_ascii_case(&lowered));
        if !self
            .exclude_sessions
            .iter()
            .any(|item| item.eq_ignore_ascii_case(&lowered))
        {
            self.exclude_sessions.push(lowered);
        }
    }

    /// Returns the count of active exclude, kind, time, tool, and session filters.
    pub fn active_filter_count(&self) -> usize {
        self.exclude.len()
            + self.kinds.len()
            + usize::from(!self.since.trim().is_empty())
            + usize::from(!self.until.trim().is_empty())
            + self.tools.len()
            + self.sessions.len()
            + self.exclude_sessions.len()
    }

    pub fn resolved_terms(&self) -> Result<Vec<String>, TermParseError> {
        match self.input_mode {
            TermInputMode::Parsed => parse_search_terms(&self.query_input),
            TermInputMode::LiteralChips => {
                let mut terms = self.literal_chips.clone();
                if !self.chip_draft.is_empty() {
                    terms.push(self.chip_draft.clone());
                }
                Ok(terms)
            }
        }
    }

    /// Validates the form against `taipe_core::search::Query::check()` and
    /// builds a wire-ready [`SearchArgs`] resolved against `now`.
    pub fn validate(
        &self,
        now: JiffTimestamp,
        cursor: Option<SealedCursor>,
    ) -> Result<SearchArgs, SearchValidationError> {
        let terms = self.resolved_terms()?;
        let time = if cursor.is_some() {
            None
        } else {
            resolve_time_range(&self.since, &self.until, now)?
        };

        let sessions = Self::parse_session_list(&self.sessions, false)?;
        let exclude_sessions = Self::parse_session_list(&self.exclude_sessions, true)?;

        let mut kinds = self.kinds.clone();
        kinds.sort();
        kinds.dedup();

        let query = Query {
            terms,
            exclude: self.exclude.clone(),
            filter: Filter {
                time,
                sessions,
                exclude_sessions,
                kinds,
                tools: self.tools.clone(),
            },
            order: self.order,
            collapse: self.collapse.then_some(Collapse::Session),
            limit: self.limit,
            after: cursor,
        };
        query
            .check()
            .map_err(|err: SearchError| SearchValidationError::Query(err.to_string()))?;
        Ok(SearchArgs { query })
    }

    pub fn to_route(
        &self,
        topic: RouteTopic,
        cursor: Option<taipe_query_cli::Cursor>,
        selected: Option<String>,
    ) -> Result<SearchRoute, SearchValidationError> {
        let terms = self.resolved_terms()?;
        let since = parse_optional_when(&self.since).map_err(SearchValidationError::Since)?;
        let until = parse_optional_when(&self.until).map_err(SearchValidationError::Until)?;
        let mut kinds = self.kinds.clone();
        kinds.sort();
        kinds.dedup();
        Ok(SearchRoute {
            topic,
            terms,
            exclude: self.exclude.clone(),
            order: self.order,
            collapse: self.collapse,
            sessions: self.sessions.clone(),
            exclude_sessions: self.exclude_sessions.clone(),
            kinds,
            tools: self.tools.clone(),
            since,
            until,
            limit: self.limit,
            cursor,
            selected,
        })
    }

    fn parse_session_list(
        values: &[String],
        excluded: bool,
    ) -> Result<Vec<HandlePrefix>, SearchValidationError> {
        let mut parsed = Vec::with_capacity(values.len());
        for raw in values {
            let trimmed = raw.trim();
            match trimmed.parse::<HandlePrefix>() {
                Ok(prefix) => parsed.push(prefix),
                Err(err) => {
                    let detail = if trimmed.parse::<RefPrefix>().is_ok() {
                        "looks like an entry reference (letters k..z), not a hex session handle"
                            .to_owned()
                    } else {
                        err.to_string()
                    };
                    return Err(if excluded {
                        SearchValidationError::ExcludeSession {
                            value: raw.clone(),
                            detail,
                        }
                    } else {
                        SearchValidationError::Session {
                            value: raw.clone(),
                            detail,
                        }
                    });
                }
            }
        }
        Ok(parsed)
    }
}

pub(crate) fn parse_optional_when(raw: &str) -> Result<Option<When>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    trimmed.parse::<When>().map(Some)
}

pub(crate) fn resolve_time_range(
    since_raw: &str,
    until_raw: &str,
    now: JiffTimestamp,
) -> Result<Option<Range<Timestamp>>, SearchValidationError> {
    let since = parse_optional_when(since_raw).map_err(SearchValidationError::Since)?;
    let until = parse_optional_when(until_raw).map_err(SearchValidationError::Until)?;
    if since.is_none() && until.is_none() {
        return Ok(None);
    }
    let start = since.map_or(Timestamp(i64::MIN), |when| when.resolve(now));
    let end = until.map_or(Timestamp(i64::MAX), |when| when.resolve(now));
    if start > end {
        return Err(SearchValidationError::InvertedTimeRange);
    }
    Ok(Some(start..end))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ViewErrorKind {
    Denied,
    NotIndexed,
    Stale,
    Deadline,
    Busy,
    Unavailable,
    Invalid,
    Unsupported,
    Connection,
    Cancelled,
    Unknown,
}

impl ViewErrorKind {
    pub fn slug(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::NotIndexed => "not_indexed",
            Self::Stale => "stale",
            Self::Deadline => "deadline",
            Self::Busy => "busy",
            Self::Unavailable => "unavailable",
            Self::Invalid => "invalid",
            Self::Unsupported => "unsupported",
            Self::Connection => "connection",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ViewError {
    pub kind: ViewErrorKind,
    pub message: String,
    pub can_retry: bool,
    pub can_restart_from_first_page: bool,
}

impl ViewError {
    pub fn from_deliver_error(err: &DeliverError, had_cursor: bool) -> Self {
        match err {
            DeliverError::Failure(failure) => Self::from_failure(failure, had_cursor),
            DeliverError::Queue(queue_err) => Self::from_queue_error(queue_err),
        }
    }

    pub fn from_failure(failure: &Failure, had_cursor: bool) -> Self {
        match failure {
            Failure::Denied => Self {
                kind: ViewErrorKind::Denied,
                message: "Access denied for this topic or capability.".to_owned(),
                can_retry: false,
                can_restart_from_first_page: false,
            },
            Failure::NotIndexed => Self {
                kind: ViewErrorKind::NotIndexed,
                message: "Topic or entry is not indexed yet; try again shortly.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: false,
            },
            Failure::Stale(Some(Input::After)) => Self {
                kind: ViewErrorKind::Stale,
                message: "Page cursor is stale; start again from the first page.".to_owned(),
                can_retry: false,
                can_restart_from_first_page: true,
            },
            Failure::Stale(Some(Input::Entry)) => Self {
                kind: ViewErrorKind::Stale,
                message: "Entry reference is stale; search again.".to_owned(),
                can_retry: false,
                can_restart_from_first_page: false,
            },
            Failure::Stale(_) => Self {
                kind: ViewErrorKind::Stale,
                message: "Session handle prefix is stale or not indexed yet.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: had_cursor,
            },
            Failure::Deadline => Self {
                kind: ViewErrorKind::Deadline,
                message: if had_cursor {
                    "Search exceeded its budget on this page; retry or narrow your filters."
                        .to_owned()
                } else {
                    "Search exceeded its budget; add longer terms or narrow filters.".to_owned()
                },
                can_retry: true,
                can_restart_from_first_page: had_cursor,
            },
            Failure::Busy { .. } => Self {
                kind: ViewErrorKind::Busy,
                message: "Server is busy; retry shortly.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: false,
            },
            Failure::Unavailable => Self {
                kind: ViewErrorKind::Unavailable,
                message: "Server is temporarily unavailable; try again shortly.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: false,
            },
            Failure::Invalid(detail) => Self {
                kind: ViewErrorKind::Invalid,
                message: format!("Invalid request: {detail}"),
                can_retry: false,
                can_restart_from_first_page: false,
            },
            Failure::Unsupported => Self {
                kind: ViewErrorKind::Unsupported,
                message: "Server does not support this request.".to_owned(),
                can_retry: false,
                can_restart_from_first_page: false,
            },
            Failure::Ambiguous { .. } | Failure::Unspecified => Self {
                kind: ViewErrorKind::Unknown,
                message: "Server refused the request for an unknown reason.".to_owned(),
                can_retry: false,
                can_restart_from_first_page: false,
            },
        }
    }

    pub fn from_queue_error(err: &QueueError) -> Self {
        match err {
            QueueError::BusyExhausted => Self {
                kind: ViewErrorKind::Busy,
                message: "Server stayed busy for 30 s; try again later.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: false,
            },
            QueueError::Cancelled => Self {
                kind: ViewErrorKind::Cancelled,
                message: "Retry cancelled.".to_owned(),
                can_retry: true,
                can_restart_from_first_page: false,
            },
            QueueError::ConnectionLost(loss) => Self {
                kind: ViewErrorKind::Connection,
                message: match loss {
                    ConnectionLoss::End(Reason::Shutdown) => {
                        "Server is shutting down; try again shortly.".to_owned()
                    }
                    ConnectionLoss::End(Reason::Protocol) | ConnectionLoss::Protocol(_) => {
                        "Connection closed due to a protocol error.".to_owned()
                    }
                    ConnectionLoss::HandshakeFailed(detail) => {
                        format!("Handshake failed: {detail}")
                    }
                    ConnectionLoss::End(_) | ConnectionLoss::UnexpectedClose => {
                        "Connection closed before receiving an answer; try again.".to_owned()
                    }
                },
                can_retry: true,
                can_restart_from_first_page: false,
            },
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct AmbiguousState {
    pub input: Input,
    pub given: String,
    pub candidates: Vec<Candidate>,
    pub more: bool,
    pub pending_cursor: Option<SealedCursor>,
    pub for_load_more: bool,
}

/// Search hits pane state with cursor pagination and split-pane selection.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct HitsState {
    pub hits: Vec<Hit>,
    pub next_cursor: Option<SealedCursor>,
    pub selected_index: Option<usize>,
    pub active_query: Option<SearchArgs>,
    pub loading: bool,
    pub loading_more: bool,
    pub error: Option<ViewError>,
    pub ambiguous: Option<AmbiguousState>,
}

impl HitsState {
    pub fn begin_search(&mut self, query: SearchArgs) {
        self.active_query = Some(query);
        self.loading = true;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
    }

    pub fn begin_load_more(&mut self) -> Option<SearchArgs> {
        if self.loading_more {
            return None;
        }
        let cursor = self.next_cursor.clone()?;
        let mut next = self.active_query.clone()?;
        next.query.after = Some(cursor);
        // `docs/spec/search.md`: a search carrying a cursor carries no time range.
        next.query.filter.time = None;
        self.begin_load_more_with(next.clone());
        Some(next)
    }

    pub fn begin_load_more_with(&mut self, query: SearchArgs) {
        self.active_query = Some(query);
        self.loading = false;
        self.loading_more = true;
        self.error = None;
        self.ambiguous = None;
    }

    /// Replaces the current hits with `page` and returns the entry reference
    /// that should auto-open in the split-pane `Show` panel (honoring an
    /// explicit `deep_linked_ref` if provided, otherwise hit 0).
    pub fn apply_first_page(
        &mut self,
        page: Page,
        deep_linked_ref: Option<&str>,
    ) -> Option<String> {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
        self.hits = page.hits;
        self.next_cursor = page.next;

        if let Some(target) = deep_linked_ref {
            self.selected_index = self
                .hits
                .iter()
                .position(|hit| hit.reference.0.eq_ignore_ascii_case(target));
            return Some(target.to_owned());
        }

        if let Some(first) = self.hits.first() {
            self.selected_index = Some(0);
            Some(first.reference.0.clone())
        } else {
            self.selected_index = None;
            None
        }
    }

    pub fn apply_next_page(&mut self, page: Page) {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
        self.hits.extend(page.hits);
        self.next_cursor = page.next;
    }

    pub fn select_index(&mut self, index: usize) -> Option<&Hit> {
        if index < self.hits.len() {
            self.selected_index = Some(index);
            self.hits.get(index)
        } else {
            None
        }
    }

    pub fn select_next(&mut self) -> Option<&Hit> {
        if self.hits.is_empty() {
            return None;
        }
        let next = match self.selected_index {
            Some(idx) if idx + 1 < self.hits.len() => idx + 1,
            Some(idx) => idx,
            None => 0,
        };
        self.selected_index = Some(next);
        self.hits.get(next)
    }

    pub fn select_prev(&mut self) -> Option<&Hit> {
        if self.hits.is_empty() {
            return None;
        }
        let prev = match self.selected_index {
            Some(idx) => idx.saturating_sub(1),
            None => 0,
        };
        self.selected_index = Some(prev);
        self.hits.get(prev)
    }

    pub fn select_last(&mut self) -> Option<&Hit> {
        let last = self.hits.len().checked_sub(1)?;
        self.selected_index = Some(last);
        self.hits.get(last)
    }

    pub fn selected_reference(&self) -> Option<&str> {
        self.selected_index
            .and_then(|idx| self.hits.get(idx))
            .map(|hit| hit.reference.0.as_str())
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use taipe_core::index::Printed;
    use taipe_core::search::Snippet;

    use super::*;

    fn now() -> JiffTimestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn sample_hit(reference: &str) -> Hit {
        Hit {
            reference: Printed(reference.to_owned()),
            len: 12,
            truncated: false,
            ts: Some(Timestamp(1_700_000_000_000)),
            session: Some(Printed("0d54d8fc".to_owned())),
            kind: Kind::Response,
            tool: None,
            snippet: Snippet {
                text: "hello world!".to_owned(),
                start: 0,
                matches: vec![Range { start: 0, end: 5 }],
            },
        }
    }

    #[test]
    fn parses_space_separated_and_quoted_terms_and_switches_literal_chips() {
        assert_eq!(
            parse_search_terms(r#"  "connection refused" zigbuild "say \"hi\""  "#),
            Ok(vec![
                "connection refused".to_owned(),
                "zigbuild".to_owned(),
                r#"say "hi""#.to_owned(),
            ])
        );
        assert_eq!(
            parse_search_terms(r#""unclosed"#),
            Err(TermParseError::UnclosedQuote)
        );
        assert_eq!(
            parse_search_terms(r#""trailing\"#),
            Err(TermParseError::UnclosedQuote)
        );

        let mut form = SearchForm::default();
        assert!(!form.filters_expanded);
        form.query_input = r#""connection refused" zigbuild"#.to_owned();
        form.set_input_mode(TermInputMode::LiteralChips).unwrap();
        assert_eq!(
            form.literal_chips,
            vec!["connection refused".to_owned(), "zigbuild".to_owned()]
        );

        form.add_chip(r#"--flag "x y""#.to_owned());
        form.set_input_mode(TermInputMode::Parsed).unwrap();
        assert_eq!(
            form.resolved_terms().unwrap(),
            vec![
                "connection refused".to_owned(),
                "zigbuild".to_owned(),
                r#"--flag "x y""#.to_owned(),
            ]
        );
    }

    #[test]
    fn validates_against_core_query_check_time_range_and_session_prefixes() {
        let mut form = SearchForm {
            query_input: "ab".to_owned(),
            ..SearchForm::default()
        };
        assert!(matches!(
            form.validate(now(), None),
            Err(SearchValidationError::Query(msg)) if msg.contains("shorter than three")
        ));

        form.query_input = "error".to_owned();
        form.since = "1h".to_owned();
        form.until = "7d".to_owned();
        assert_eq!(
            form.validate(now(), None),
            Err(SearchValidationError::InvertedTimeRange)
        );

        form.since = "7d".to_owned();
        form.until = "1h".to_owned();
        form.sessions = vec!["zyxwvuts".to_owned()];
        assert!(matches!(
            form.validate(now(), None),
            Err(SearchValidationError::Session { detail, .. }) if detail.contains("entry reference")
        ));

        form.sessions = vec!["0D54".to_owned()];
        form.exclude_sessions = vec!["ff00".to_owned()];
        form.kinds = vec![Kind::ToolCall, Kind::Prompt, Kind::ToolCall];
        let args = form.validate(now(), None).unwrap();
        assert_eq!(args.query.terms, vec!["error".to_owned()]);
        assert_eq!(args.query.filter.kinds, vec![Kind::Prompt, Kind::ToolCall]);
        assert!(args.query.filter.time.is_some());

        let cursor = SealedCursor::new(b"cursor-1".to_vec().into()).unwrap();
        let paged = form.validate(now(), Some(cursor)).unwrap();
        assert!(paged.query.after.is_some());
        assert!(paged.query.filter.time.is_none());
    }

    #[test]
    fn hits_auto_open_first_hit_paginate_and_step_selection() {
        let mut hits = HitsState::default();
        let form = SearchForm {
            query_input: "hello".to_owned(),
            since: "7d".to_owned(),
            ..SearchForm::default()
        };
        let args = form.validate(now(), None).unwrap();
        hits.begin_search(args);

        let c1 = SealedCursor::new(b"page2".to_vec().into()).unwrap();
        let opened = hits.apply_first_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: Some(c1.clone()),
            },
            None,
        );
        assert_eq!(opened.as_deref(), Some("zzzzzzzz"));
        assert_eq!(hits.selected_index, Some(0));

        assert_eq!(hits.select_next().unwrap().reference.0, "yyyyyyyy");
        assert_eq!(hits.select_next().unwrap().reference.0, "yyyyyyyy");
        assert_eq!(hits.select_prev().unwrap().reference.0, "zzzzzzzz");

        let next_args = hits.begin_load_more().unwrap();
        assert_eq!(next_args.query.after, Some(c1));
        assert!(next_args.query.filter.time.is_none());

        hits.apply_next_page(Page {
            hits: vec![sample_hit("xxxxxxxx")],
            next: None,
        });
        assert_eq!(hits.hits.len(), 3);
        assert_eq!(hits.selected_index, Some(0));
        assert!(hits.begin_load_more().is_none());
    }

    #[test]
    fn filter_helpers_caps_and_view_error_classifications() {
        let mut form = SearchForm::default();
        assert_eq!(form.active_filter_count(), 0);
        form.include_session("0D54");
        assert_eq!(form.sessions, vec!["0d54".to_owned()]);
        form.exclude_session("0d54");
        assert_eq!(form.sessions, Vec::<String>::new());
        assert_eq!(form.exclude_sessions, vec!["0d54".to_owned()]);
        form.toggle_kind(Kind::ToolCall);
        form.toggle_kind(Kind::Prompt);
        assert_eq!(form.kinds, vec![Kind::Prompt, Kind::ToolCall]);
        form.toggle_kind(Kind::Prompt);
        assert_eq!(form.kinds, vec![Kind::ToolCall]);
        assert_eq!(form.active_filter_count(), 2);

        let route = SearchRoute {
            terms: vec!["line1\nline2".to_owned()],
            ..SearchRoute::default()
        };
        let from_route = SearchForm::from_route(&route);
        assert_eq!(from_route.input_mode, TermInputMode::LiteralChips);
        assert_eq!(from_route.literal_chips, vec!["line1\nline2".to_owned()]);

        let mut bad = SearchForm {
            limit: 41,
            ..SearchForm::default()
        };
        assert!(matches!(
            bad.validate(now(), None),
            Err(SearchValidationError::Query(_))
        ));
        bad.limit = 20;
        bad.input_mode = TermInputMode::LiteralChips;
        bad.chip_draft = "abc\0def".to_owned();
        bad.commit_chip_draft();
        assert!(matches!(
            bad.validate(now(), None),
            Err(SearchValidationError::Query(_))
        ));
        bad.remove_chip(0);
        assert!(bad.validate(now(), None).is_ok());

        assert_eq!(
            ViewError::from_failure(&Failure::Denied, false).kind,
            ViewErrorKind::Denied
        );
        assert_eq!(
            ViewError::from_failure(&Failure::NotIndexed, false).kind,
            ViewErrorKind::NotIndexed
        );
        let stale_cursor = ViewError::from_failure(&Failure::Stale(Some(Input::After)), true);
        assert_eq!(stale_cursor.kind, ViewErrorKind::Stale);
        assert!(stale_cursor.can_restart_from_first_page);
        let deadline_later = ViewError::from_failure(&Failure::Deadline, true);
        assert_eq!(deadline_later.kind, ViewErrorKind::Deadline);
        assert!(deadline_later.can_restart_from_first_page);
        assert_eq!(
            ViewError::from_failure(&Failure::Invalid("bad".to_owned()), false).kind,
            ViewErrorKind::Invalid
        );
        assert_eq!(
            ViewError::from_failure(&Failure::Unsupported, false).kind,
            ViewErrorKind::Unsupported
        );
        assert_eq!(
            ViewError::from_queue_error(&QueueError::BusyExhausted).kind,
            ViewErrorKind::Busy
        );
        assert_eq!(
            ViewError::from_queue_error(&QueueError::Cancelled).kind,
            ViewErrorKind::Cancelled
        );
        assert_eq!(
            ViewError::from_queue_error(&QueueError::ConnectionLost(ConnectionLoss::End(
                Reason::Shutdown
            )))
            .kind,
            ViewErrorKind::Connection
        );
    }

    proptest! {
        #[test]
        fn format_and_parse_search_terms_round_trip(
            terms in prop::collection::vec(any::<String>(), 0..10),
        ) {
            let formatted = format_search_terms(&terms);
            prop_assert_eq!(parse_search_terms(&formatted), Ok(terms));
        }
    }
}
