//! Sessions list and chronological session reader state.

use jiff::Timestamp as JiffTimestamp;
use taipe_core::index::{HandlePrefix, Kind};
use taipe_core::search::{
    Collapse, Filter, Hit, Order, Page, Query, SealedCursor, Shown, TextPosition,
};
use taipe_query_cli::args::DEFAULT_LIMIT;
use taipe_wire::query::{SearchArgs, ShowArgs};

use crate::format::{ExcerptBounds, pretty_json_or_raw};
use crate::route::{RouteTopic, SessionRoute, SessionsRoute};
use crate::state::prefs::UiPrefs;
use crate::state::search::{
    AmbiguousState, SearchValidationError, ViewError, parse_optional_when, resolve_time_range,
};

/// Inline full-doc expansion fetched on demand via `Show(before=0, after=0)`
/// when a session doc exceeds the 240-byte hit snippet.
#[derive(Clone, PartialEq, Eq, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent inline-expansion loading, metadata, and display toggles"
)]
pub struct InlineExpansion {
    pub loading: bool,
    pub text: String,
    pub start: u64,
    pub len: u64,
    pub cut_at_ingest: bool,
    pub redacted: bool,
    pub more: Option<TextPosition>,
    pub pretty_json: bool,
    pub wrap: bool,
    pub error: Option<String>,
}

/// One doc card inside [`SessionReaderState`].
#[derive(Clone, PartialEq, Debug)]
pub struct SessionEntryItem {
    pub hit: Hit,
    pub collapsed: bool,
    pub is_subagent: bool,
    pub inline_expansion: Option<InlineExpansion>,
}

impl SessionEntryItem {
    pub fn from_hit(hit: Hit, reader_handle: &str, prefs: &UiPrefs) -> Self {
        let collapsed = prefs.default_collapse_tools_think
            && matches!(hit.kind, Kind::Thinking | Kind::ToolOutput);
        let is_subagent = hit.session.as_ref().is_some_and(|session| {
            !session
                .0
                .to_ascii_lowercase()
                .starts_with(&reader_handle.to_ascii_lowercase())
        });
        Self {
            hit,
            collapsed,
            is_subagent,
            inline_expansion: None,
        }
    }

    pub fn is_excerpt(&self) -> bool {
        let start = u64::try_from(self.hit.snippet.start).unwrap_or(u64::MAX);
        ExcerptBounds::of(start, self.hit.snippet.text.len(), self.hit.len).is_excerpt()
    }
}

/// Chronological reader for a single session and its subagent descendants.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct SessionReaderState {
    pub handle: String,
    pub kinds: Vec<Kind>,
    pub limit: u16,
    pub entries: Vec<SessionEntryItem>,
    pub next_cursor: Option<SealedCursor>,
    pub active_query: Option<SearchArgs>,
    pub loading: bool,
    pub loading_more: bool,
    pub error: Option<ViewError>,
    pub ambiguous: Option<AmbiguousState>,
}

impl SessionReaderState {
    pub fn from_route(route: &SessionRoute) -> Self {
        Self {
            handle: route.handle.clone(),
            kinds: route.kinds.clone(),
            limit: route.limit,
            ..Self::default()
        }
    }

    pub fn build_query(
        &self,
        cursor: Option<SealedCursor>,
    ) -> Result<SearchArgs, SearchValidationError> {
        let prefix = self.handle.trim().parse::<HandlePrefix>().map_err(|err| {
            SearchValidationError::Session {
                value: self.handle.clone(),
                detail: err.to_string(),
            }
        })?;
        let mut kinds = self.kinds.clone();
        kinds.sort();
        kinds.dedup();
        let query = Query {
            terms: Vec::new(),
            exclude: Vec::new(),
            filter: Filter {
                time: None,
                sessions: vec![prefix],
                exclude_sessions: Vec::new(),
                kinds,
                tools: Vec::new(),
            },
            order: Order::Oldest,
            collapse: None,
            limit: if self.limit == 0 {
                DEFAULT_LIMIT
            } else {
                self.limit
            },
            after: cursor,
        };
        query
            .check()
            .map_err(|err| SearchValidationError::Query(err.to_string()))?;
        Ok(SearchArgs { query })
    }

    pub fn begin_load(&mut self, args: SearchArgs) {
        self.active_query = Some(args);
        self.loading = true;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
    }

    pub fn begin_load_more(&mut self) -> Option<SearchArgs> {
        let cursor = self.next_cursor.clone()?;
        let mut next = self.active_query.clone()?;
        next.query.after = Some(cursor);
        next.query.filter.time = None;
        self.loading_more = true;
        self.error = None;
        self.ambiguous = None;
        Some(next)
    }

    pub fn apply_first_page(&mut self, page: Page, prefs: &UiPrefs) {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
        self.entries = page
            .hits
            .into_iter()
            .map(|hit| SessionEntryItem::from_hit(hit, &self.handle, prefs))
            .collect();
        self.next_cursor = page.next;
    }

    pub fn apply_next_page(&mut self, page: Page, prefs: &UiPrefs) {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.ambiguous = None;
        let handle = self.handle.clone();
        self.entries.extend(
            page.hits
                .into_iter()
                .map(|hit| SessionEntryItem::from_hit(hit, &handle, prefs)),
        );
        self.next_cursor = page.next;
    }

    pub fn toggle_collapse(&mut self, index: usize) {
        if let Some(item) = self.entries.get_mut(index) {
            item.collapsed = !item.collapsed;
        }
    }

    pub fn toggle_kind(&mut self, kind: Kind) {
        if let Some(pos) = self.kinds.iter().position(|&item| item == kind) {
            self.kinds.remove(pos);
        } else {
            self.kinds.push(kind);
            self.kinds.sort();
        }
    }

    /// Returns distinct subagent session handles seen in the loaded entries.
    pub fn subagent_handles(&self) -> Vec<String> {
        let mut handles = Vec::new();
        for item in &self.entries {
            if item.is_subagent
                && let Some(session) = &item.hit.session
                && !handles.contains(&session.0)
            {
                handles.push(session.0.clone());
            }
        }
        handles
    }

    /// Starts an inline `Show(before=0, after=0)` expansion (or continuation
    /// from `more`) for entry card `index`.
    pub fn begin_inline_expand(&mut self, index: usize) -> Option<ShowArgs> {
        let item = self.entries.get_mut(index)?;
        item.collapsed = false;
        let from = item.inline_expansion.as_ref().and_then(|exp| exp.more);
        if let Some(exp) = &mut item.inline_expansion {
            if exp.loading {
                return None;
            }
            exp.loading = true;
            exp.error = None;
        } else {
            item.inline_expansion = Some(InlineExpansion {
                loading: true,
                text: String::new(),
                start: 0,
                len: item.hit.len,
                cut_at_ingest: item.hit.truncated,
                redacted: false,
                more: None,
                pretty_json: false,
                wrap: true,
                error: None,
            });
        }
        Some(ShowArgs {
            entry: item.hit.reference.0.clone(),
            before: 0,
            after: 0,
            from,
        })
    }

    /// Merges the `Show(before=0, after=0)` response into entry card `index`.
    pub fn apply_inline_expand(&mut self, index: usize, shown: Shown) {
        let Some(item) = self.entries.get_mut(index) else {
            return;
        };
        let Some(entry) = shown.entries.into_iter().find(|entry| entry.named) else {
            if let Some(exp) = &mut item.inline_expansion {
                exp.loading = false;
                exp.error = Some("entry not returned".to_owned());
            }
            return;
        };

        let matching_doc = entry
            .docs
            .iter()
            .find(|doc| doc.kind == item.hit.kind && doc.tool == item.hit.tool)
            .or_else(|| entry.docs.first());

        let Some(doc) = matching_doc else {
            if let Some(exp) = &mut item.inline_expansion {
                exp.loading = false;
                exp.more = None;
            }
            return;
        };

        let exp = item.inline_expansion.get_or_insert(InlineExpansion {
            loading: false,
            text: String::new(),
            start: doc.start,
            len: doc.len,
            cut_at_ingest: doc.truncated,
            redacted: entry.redacted,
            more: None,
            pretty_json: false,
            wrap: true,
            error: None,
        });
        if exp.text.is_empty() {
            exp.start = doc.start;
            exp.text.clone_from(&doc.text);
        } else {
            let existing_end = exp.start.saturating_add(exp.text.len() as u64);
            if doc.start <= existing_end {
                let overlap = usize::try_from(existing_end - doc.start).unwrap_or(usize::MAX);
                if overlap < doc.text.len() {
                    let safe = doc.text.ceil_char_boundary(overlap);
                    exp.text.push_str(&doc.text[safe..]);
                }
            } else {
                exp.text.push_str(&doc.text);
            }
        }
        exp.len = exp.len.max(doc.len);
        exp.cut_at_ingest |= doc.truncated;
        exp.redacted |= entry.redacted;
        exp.more = entry.more;
        exp.pretty_json =
            item.hit.kind == Kind::ToolCall && pretty_json_or_raw(&exp.text).is_valid_json;
        exp.loading = false;
        exp.error = None;
    }

    pub fn to_route(
        &self,
        topic: RouteTopic,
        cursor: Option<taipe_query_cli::Cursor>,
    ) -> SessionRoute {
        SessionRoute {
            topic,
            handle: self.handle.clone(),
            kinds: self.kinds.clone(),
            limit: if self.limit == 0 {
                DEFAULT_LIMIT
            } else {
                self.limit
            },
            cursor,
        }
    }
}

/// Time-filtered main sessions list plus the open [`SessionReaderState`].
#[derive(Clone, PartialEq, Debug)]
pub struct SessionsState {
    pub since: String,
    pub until: String,
    pub limit: u16,
    pub sessions: Vec<Hit>,
    pub next_cursor: Option<SealedCursor>,
    pub active_query: Option<SearchArgs>,
    pub loading: bool,
    pub loading_more: bool,
    pub error: Option<ViewError>,
    pub reader: Option<SessionReaderState>,
}

impl Default for SessionsState {
    fn default() -> Self {
        Self {
            since: String::new(),
            until: String::new(),
            limit: DEFAULT_LIMIT,
            sessions: Vec::new(),
            next_cursor: None,
            active_query: None,
            loading: false,
            loading_more: false,
            error: None,
            reader: None,
        }
    }
}

impl SessionsState {
    pub fn apply_route(&mut self, route: &SessionsRoute) {
        self.since = route
            .since
            .as_ref()
            .map_or_else(String::new, ToString::to_string);
        self.until = route
            .until
            .as_ref()
            .map_or_else(String::new, ToString::to_string);
        self.limit = route.limit;
    }

    pub fn build_list_query(
        &self,
        now: JiffTimestamp,
        cursor: Option<SealedCursor>,
    ) -> Result<SearchArgs, SearchValidationError> {
        let time = if cursor.is_some() {
            None
        } else {
            resolve_time_range(&self.since, &self.until, now)?
        };
        let query = Query {
            terms: Vec::new(),
            exclude: Vec::new(),
            filter: Filter {
                time,
                sessions: Vec::new(),
                exclude_sessions: Vec::new(),
                kinds: Vec::new(),
                tools: Vec::new(),
            },
            order: Order::Newest,
            collapse: Some(Collapse::Session),
            limit: self.limit,
            after: cursor,
        };
        query
            .check()
            .map_err(|err| SearchValidationError::Query(err.to_string()))?;
        Ok(SearchArgs { query })
    }

    pub fn begin_list(&mut self, args: SearchArgs) {
        self.active_query = Some(args);
        self.loading = true;
        self.loading_more = false;
        self.error = None;
    }

    pub fn begin_list_more(&mut self) -> Option<SearchArgs> {
        let cursor = self.next_cursor.clone()?;
        let mut next = self.active_query.clone()?;
        next.query.after = Some(cursor);
        next.query.filter.time = None;
        self.loading_more = true;
        self.error = None;
        Some(next)
    }

    pub fn apply_list_first_page(&mut self, page: Page) {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.sessions = page.hits;
        self.next_cursor = page.next;
    }

    pub fn apply_list_next_page(&mut self, page: Page) {
        self.loading = false;
        self.loading_more = false;
        self.error = None;
        self.sessions.extend(page.hits);
        self.next_cursor = page.next;
    }

    pub fn to_route(
        &self,
        topic: RouteTopic,
        cursor: Option<taipe_query_cli::Cursor>,
    ) -> Result<SessionsRoute, SearchValidationError> {
        let since = parse_optional_when(&self.since).map_err(SearchValidationError::Since)?;
        let until = parse_optional_when(&self.until).map_err(SearchValidationError::Until)?;
        Ok(SessionsRoute {
            topic,
            since,
            until,
            limit: self.limit,
            cursor,
        })
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::index::{Printed, Timestamp};
    use taipe_core::search::{ShownDoc, ShownEntry, Snippet};

    use super::*;

    fn hit(reference: &str, kind: Kind, session: &str, text: &str, total_len: u64) -> Hit {
        Hit {
            reference: Printed(reference.to_owned()),
            len: total_len,
            truncated: false,
            ts: Some(Timestamp(1_700_000_000_000)),
            session: Some(Printed(session.to_owned())),
            kind,
            tool: (kind == Kind::ToolCall || kind == Kind::ToolOutput).then(|| "Bash".to_owned()),
            snippet: Snippet {
                text: text.to_owned(),
                start: 0,
                matches: Vec::new(),
            },
        }
    }

    #[test]
    fn session_reader_collapses_thinking_and_tool_output_by_default_and_expands_inline() {
        let prefs = UiPrefs::default();
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        reader.apply_first_page(
            Page {
                hits: vec![
                    hit("zzzzzzzz", Kind::Prompt, "0d54d8fc", "ask", 3),
                    hit("yyyyyyyy", Kind::Thinking, "0d54d8fc", "ponder", 6),
                    hit("xxxxxxxx", Kind::ToolOutput, "aa11bb22", "part1", 10),
                ],
                next: None,
            },
            &prefs,
        );

        assert!(!reader.entries[0].collapsed);
        assert!(reader.entries[1].collapsed);
        assert!(reader.entries[2].collapsed);
        assert!(reader.entries[2].is_subagent);
        assert_eq!(reader.subagent_handles(), vec!["aa11bb22".to_owned()]);
        assert!(reader.entries[2].is_excerpt());

        let req = reader.begin_inline_expand(2).unwrap();
        assert_eq!(req.entry, "xxxxxxxx");
        assert_eq!(req.before, 0);
        assert_eq!(req.after, 0);
        assert_eq!(req.from, None);
        assert!(!reader.entries[2].collapsed);

        reader.apply_inline_expand(
            2,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("xxxxxxxx".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::ToolOutput,
                        ts: None,
                        session: Some(Printed("aa11bb22".to_owned())),
                        tool: Some("Bash".to_owned()),
                        text: "part1".to_owned(),
                        start: 0,
                        len: 10,
                        truncated: false,
                    }],
                    more: Some(TextPosition { doc: 0, offset: 5 }),
                }],
                more_before: false,
                more_after: false,
            },
        );
        let exp = reader.entries[2].inline_expansion.as_ref().unwrap();
        assert_eq!(exp.text, "part1");
        assert_eq!(exp.more, Some(TextPosition { doc: 0, offset: 5 }));

        let req2 = reader.begin_inline_expand(2).unwrap();
        assert_eq!(req2.from, Some(TextPosition { doc: 0, offset: 5 }));
        reader.apply_inline_expand(
            2,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("xxxxxxxx".to_owned()),
                    named: true,
                    redacted: true,
                    docs: vec![ShownDoc {
                        kind: Kind::ToolOutput,
                        ts: None,
                        session: Some(Printed("aa11bb22".to_owned())),
                        tool: Some("Bash".to_owned()),
                        text: "part2".to_owned(),
                        start: 5,
                        len: 10,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: false,
                more_after: false,
            },
        );
        let exp = reader.entries[2].inline_expansion.as_ref().unwrap();
        assert_eq!(exp.text, "part1part2");
        assert_eq!(exp.more, None);
        assert!(exp.redacted);
    }

    #[test]
    fn sessions_list_builds_collapsed_newest_query_and_clears_time_on_cursor_page() {
        let now: JiffTimestamp = "2026-11-09T12:00:00Z".parse().unwrap();
        let mut sessions = SessionsState {
            since: "7d".to_owned(),
            ..SessionsState::default()
        };
        let args = sessions.build_list_query(now, None).unwrap();
        assert_eq!(args.query.order, Order::Newest);
        assert_eq!(args.query.collapse, Some(Collapse::Session));
        assert_eq!(args.query.terms, Vec::<String>::new());
        assert!(args.query.filter.time.is_some());

        sessions.begin_list(args);
        let c1 = SealedCursor::new(b"sess-p2".to_vec().into()).unwrap();
        sessions.apply_list_first_page(Page {
            hits: vec![hit("zzzzzzzz", Kind::Response, "0d54d8fc", "hi", 2)],
            next: Some(c1.clone()),
        });
        let next = sessions.begin_list_more().unwrap();
        assert_eq!(next.query.after, Some(c1));
        assert!(next.query.filter.time.is_none());
    }
}
