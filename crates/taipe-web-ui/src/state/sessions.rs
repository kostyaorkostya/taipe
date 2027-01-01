//! Sessions list and chronological session reader state.

use jiff::Timestamp as JiffTimestamp;
use taipe_core::index::{HandlePrefix, Kind};
use taipe_core::search::{
    Collapse, Filter, Hit, Order, Page, Query, SealedCursor, Shown, TextPosition,
};
use taipe_query_cli::args::DEFAULT_LIMIT;
use taipe_wire::query::{SearchArgs, ShowArgs};

use crate::format::{ExcerptBounds, PrettyJson};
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
    pub doc_index: Option<u32>,
    pub requested_from: Option<TextPosition>,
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

#[derive(Clone, PartialEq, Debug)]
pub enum SessionEntryToggle {
    Collapsed(bool),
    ExpandFull(ShowArgs),
    NoOp,
}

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
        let reader_lc = reader_handle.to_ascii_lowercase();
        let is_subagent = hit.session.as_ref().is_some_and(|session| {
            let session_lc = session.0.to_ascii_lowercase();
            !session_lc.starts_with(&reader_lc) && !reader_lc.starts_with(&session_lc)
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
    pub focused_entry: Option<usize>,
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
        if self.loading_more {
            return None;
        }
        let cursor = self.next_cursor.clone()?;
        let mut next = self.active_query.clone()?;
        next.query.after = Some(cursor);
        next.query.filter.time = None;
        self.begin_load_more_with(next.clone());
        Some(next)
    }

    pub fn begin_load_more_with(&mut self, args: SearchArgs) {
        self.active_query = Some(args);
        self.loading = false;
        self.loading_more = true;
        self.error = None;
        self.ambiguous = None;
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
        self.focused_entry = None;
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

    pub fn focus_initial_entry(&mut self) -> Option<usize> {
        if let Some(idx) = self.focused_entry
            && idx < self.entries.len()
        {
            return Some(idx);
        }
        self.focused_entry = (!self.entries.is_empty()).then_some(0);
        self.focused_entry
    }

    pub fn focus_next_entry(&mut self) -> Option<usize> {
        if self.entries.is_empty() {
            self.focused_entry = None;
            return None;
        }
        let next = match self.focused_entry {
            Some(idx) if idx + 1 < self.entries.len() => idx + 1,
            Some(idx) => idx,
            None => 0,
        };
        self.focused_entry = Some(next);
        Some(next)
    }

    pub fn focus_prev_entry(&mut self) -> Option<usize> {
        if self.entries.is_empty() {
            self.focused_entry = None;
            return None;
        }
        let prev = match self.focused_entry {
            Some(idx) => idx.saturating_sub(1),
            None => 0,
        };
        self.focused_entry = Some(prev);
        Some(prev)
    }

    pub fn focus_last_entry(&mut self) -> Option<usize> {
        let last = self.entries.len().checked_sub(1)?;
        self.focused_entry = Some(last);
        Some(last)
    }

    pub fn cycle_entry(&mut self, index: usize) -> SessionEntryToggle {
        let Some(item) = self.entries.get_mut(index) else {
            return SessionEntryToggle::NoOp;
        };
        if item.collapsed {
            item.collapsed = false;
            return SessionEntryToggle::Collapsed(false);
        }
        if item.is_excerpt() && item.inline_expansion.is_none() {
            return self
                .begin_inline_expand(index)
                .map_or(SessionEntryToggle::NoOp, SessionEntryToggle::ExpandFull);
        }
        item.collapsed = true;
        SessionEntryToggle::Collapsed(true)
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
            exp.requested_from = from;
            exp.error = None;
        } else {
            item.inline_expansion = Some(InlineExpansion {
                loading: true,
                doc_index: None,
                requested_from: None,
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
    ///
    /// Returns a follow-up [`ShowArgs`] when earlier docs filled the response
    /// before the target doc appeared and `entry.more` advances forward.
    pub fn apply_inline_expand(&mut self, index: usize, shown: Shown) -> Option<ShowArgs> {
        let item = self.entries.get_mut(index)?;
        let exp = item.inline_expansion.get_or_insert(InlineExpansion {
            loading: false,
            doc_index: None,
            requested_from: None,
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
        let Some(entry) = shown.entries.into_iter().find(|entry| entry.named) else {
            exp.loading = false;
            exp.error = Some("entry not returned".to_owned());
            return None;
        };

        let first_doc = exp.requested_from.map_or(0, |pos| pos.doc);
        let matched = if let Some(target_idx) = exp.doc_index {
            entry.docs.iter().enumerate().find_map(|(offset, doc)| {
                let doc_idx = first_doc.saturating_add(u32::try_from(offset).unwrap_or(0));
                (doc_idx == target_idx).then_some((doc_idx, doc))
            })
        } else {
            Self::find_matching_doc(&item.hit, first_doc, &entry.docs)
        };

        let Some((doc_idx, doc)) = matched else {
            if let Some(next_pos) = entry.more
                && Self::position_advances(exp.requested_from, next_pos)
            {
                exp.requested_from = Some(next_pos);
                exp.more = Some(next_pos);
                exp.loading = true;
                exp.error = None;
                return Some(ShowArgs {
                    entry: item.hit.reference.0.clone(),
                    before: 0,
                    after: 0,
                    from: Some(next_pos),
                });
            }
            exp.loading = false;
            exp.more = None;
            exp.error = Some("matching doc not found in entry".to_owned());
            return None;
        };

        exp.doc_index = Some(doc_idx);
        let was_empty = exp.text.is_empty();
        if was_empty {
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
        exp.more = entry.more.filter(|pos| pos.doc == doc_idx);
        if was_empty {
            exp.pretty_json =
                item.hit.kind == Kind::ToolCall && PrettyJson::parse(&exp.text).is_valid_json;
        }
        exp.loading = false;
        exp.error = None;
        None
    }

    pub fn fail_inline_expand(&mut self, index: usize, message: String) {
        if let Some(item) = self.entries.get_mut(index)
            && let Some(exp) = &mut item.inline_expansion
        {
            exp.loading = false;
            exp.error = Some(message);
        }
    }

    fn find_matching_doc<'a>(
        hit: &Hit,
        first_doc: u32,
        docs: &'a [taipe_core::search::ShownDoc],
    ) -> Option<(u32, &'a taipe_core::search::ShownDoc)> {
        let hit_start = u64::try_from(hit.snippet.start).unwrap_or(u64::MAX);
        let hit_end = hit_start.saturating_add(hit.snippet.text.len() as u64);
        let mut fallback: Option<(u32, &'a taipe_core::search::ShownDoc)> = None;

        for (offset, doc) in docs.iter().enumerate() {
            if doc.start > 0
                || doc.kind != hit.kind
                || doc.tool != hit.tool
                || doc.len != hit.len
                || doc.truncated != hit.truncated
            {
                continue;
            }
            let doc_idx = first_doc.saturating_add(u32::try_from(offset).unwrap_or(0));
            let doc_end = doc.start.saturating_add(doc.text.len() as u64);
            let overlap_start = doc.start.max(hit_start);
            let overlap_end = doc_end.min(hit_end);
            if overlap_start < overlap_end {
                let d_from = usize::try_from(overlap_start - doc.start).unwrap_or(usize::MAX);
                let d_to = usize::try_from(overlap_end - doc.start).unwrap_or(usize::MAX);
                let h_from = usize::try_from(overlap_start - hit_start).unwrap_or(usize::MAX);
                let h_to = usize::try_from(overlap_end - hit_start).unwrap_or(usize::MAX);
                if doc.text.get(d_from..d_to) == hit.snippet.text.get(h_from..h_to) {
                    return Some((doc_idx, doc));
                }
            } else if fallback.is_none() {
                fallback = Some((doc_idx, doc));
            }
        }
        fallback
    }

    fn position_advances(previous: Option<TextPosition>, next: TextPosition) -> bool {
        match previous {
            None => true,
            Some(prev) => (next.doc, next.offset) > (prev.doc, prev.offset),
        }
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
        if self.loading_more {
            return None;
        }
        let cursor = self.next_cursor.clone()?;
        let mut next = self.active_query.clone()?;
        next.query.after = Some(cursor);
        next.query.filter.time = None;
        self.active_query = Some(next.clone());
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

    pub fn selected_session_index(&self) -> Option<usize> {
        let active = self.reader.as_ref()?.handle.to_ascii_lowercase();
        self.sessions.iter().position(|hit| {
            hit.session.as_ref().is_some_and(|session| {
                let h = session.0.to_ascii_lowercase();
                !h.is_empty() && (active.starts_with(&h) || h.starts_with(&active))
            })
        })
    }

    pub fn next_session_handle(&self) -> Option<String> {
        if self.sessions.is_empty() {
            return None;
        }
        let next_idx = match self.selected_session_index() {
            Some(idx) if idx + 1 < self.sessions.len() => idx + 1,
            Some(idx) => idx,
            None => 0,
        };
        self.sessions
            .get(next_idx)
            .and_then(|hit| hit.session.as_ref().map(|s| s.0.clone()))
    }

    pub fn prev_session_handle(&self) -> Option<String> {
        if self.sessions.is_empty() {
            return None;
        }
        let prev_idx = match self.selected_session_index() {
            Some(idx) => idx.saturating_sub(1),
            None => 0,
        };
        self.sessions
            .get(prev_idx)
            .and_then(|hit| hit.session.as_ref().map(|s| s.0.clone()))
    }

    pub fn last_session_handle(&self) -> Option<String> {
        self.sessions
            .last()
            .and_then(|hit| hit.session.as_ref().map(|s| s.0.clone()))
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
        assert_eq!(
            sessions.active_query.as_ref().unwrap().query.after,
            next.query.after
        );
    }

    #[test]
    fn full_handle_in_reader_matches_short_printed_prefix_as_main_session() {
        let prefs = UiPrefs::default();
        let full_handle = "0d54d8fc0102030405060708090a0b0c";
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, full_handle));
        reader.apply_first_page(
            Page {
                hits: vec![
                    hit("zzzzzzzz", Kind::Prompt, "0d54d8fc", "main", 4),
                    hit("yyyyyyyy", Kind::Response, "aa11bb22", "sub", 3),
                ],
                next: None,
            },
            &prefs,
        );
        assert!(!reader.entries[0].is_subagent);
        assert!(reader.entries[1].is_subagent);
        assert_eq!(reader.subagent_handles(), vec!["aa11bb22".to_owned()]);
    }

    #[test]
    fn inline_expand_pages_past_earlier_docs_and_clears_sibling_more() {
        let prefs = UiPrefs::default();
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        reader.apply_first_page(
            Page {
                hits: vec![hit(
                    "xxxxxxxx",
                    Kind::ToolOutput,
                    "0d54d8fc",
                    "target-body",
                    16,
                )],
                next: None,
            },
            &prefs,
        );

        let req1 = reader.begin_inline_expand(0).unwrap();
        assert_eq!(req1.from, None);

        let follow_up = reader
            .apply_inline_expand(
                0,
                Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("xxxxxxxx".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::Thinking,
                            ts: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            tool: None,
                            text: "unrelated thinking".to_owned(),
                            start: 0,
                            len: 18,
                            truncated: false,
                        }],
                        more: Some(TextPosition { doc: 1, offset: 0 }),
                    }],
                    more_before: false,
                    more_after: false,
                },
            )
            .unwrap();
        assert_eq!(follow_up.from, Some(TextPosition { doc: 1, offset: 0 }));
        assert!(reader.entries[0].inline_expansion.as_ref().unwrap().loading);

        let follow_up2 = reader.apply_inline_expand(
            0,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("xxxxxxxx".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![
                        ShownDoc {
                            kind: Kind::ToolOutput,
                            ts: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            tool: Some("Bash".to_owned()),
                            text: "other-body-12345".to_owned(),
                            start: 0,
                            len: 16,
                            truncated: false,
                        },
                        ShownDoc {
                            kind: Kind::ToolOutput,
                            ts: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            tool: Some("Bash".to_owned()),
                            text: "target-body-1234".to_owned(),
                            start: 0,
                            len: 16,
                            truncated: false,
                        },
                    ],
                    more: Some(TextPosition { doc: 3, offset: 0 }),
                }],
                more_before: false,
                more_after: false,
            },
        );
        assert_eq!(follow_up2, None);
        let exp = reader.entries[0].inline_expansion.as_ref().unwrap();
        assert!(!exp.loading);
        assert_eq!(exp.doc_index, Some(2));
        assert_eq!(exp.text, "target-body-1234");
        assert_eq!(exp.more, None);
    }

    #[test]
    fn inline_expand_reports_missing_doc_and_failure() {
        let prefs = UiPrefs::default();
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        reader.apply_first_page(
            Page {
                hits: vec![hit("yyyyyyyy", Kind::ToolOutput, "0d54d8fc", "missing", 9)],
                next: None,
            },
            &prefs,
        );

        let _ = reader.begin_inline_expand(0).unwrap();
        let next = reader.apply_inline_expand(
            0,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("yyyyyyyy".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::Prompt,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "wrong".to_owned(),
                        start: 0,
                        len: 5,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: false,
                more_after: false,
            },
        );
        assert_eq!(next, None);
        let err_exp = reader.entries[0].inline_expansion.as_ref().unwrap();
        assert!(!err_exp.loading);
        assert!(err_exp.error.is_some());
        assert_eq!(err_exp.text, "");

        let _ = reader.begin_inline_expand(0).unwrap();
        reader.fail_inline_expand(0, "boom".to_owned());
        let failed = reader.entries[0].inline_expansion.as_ref().unwrap();
        assert!(!failed.loading);
        assert_eq!(failed.error.as_deref(), Some("boom"));

        let mut reader2 =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        reader2.apply_first_page(
            Page {
                hits: vec![hit("zzzzzzzz", Kind::ToolOutput, "0d54d8fc", "hello", 100)],
                next: None,
            },
            &prefs,
        );
        let _ = reader2.begin_inline_expand(0).unwrap();
        let page1 = reader2
            .apply_inline_expand(
                0,
                Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("zzzzzzzz".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::ToolOutput,
                            ts: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            tool: Some("Bash".to_owned()),
                            text: "other".to_owned(),
                            start: 50,
                            len: 100,
                            truncated: false,
                        }],
                        more: Some(TextPosition { doc: 1, offset: 0 }),
                    }],
                    more_before: false,
                    more_after: false,
                },
            )
            .unwrap();
        assert_eq!(page1.from, Some(TextPosition { doc: 1, offset: 0 }));

        let stagnant = reader2.apply_inline_expand(
            0,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("zzzzzzzz".to_owned()),
                    named: true,
                    redacted: false,
                    docs: Vec::new(),
                    more: Some(TextPosition { doc: 1, offset: 0 }),
                }],
                more_before: false,
                more_after: false,
            },
        );
        assert_eq!(stagnant, None);
        let stagnant_exp = reader2.entries[0].inline_expansion.as_ref().unwrap();
        assert!(!stagnant_exp.loading);
        assert!(stagnant_exp.error.is_some());
    }

    #[test]
    fn cycle_entry_steps_through_collapsed_snippet_full_and_collapsed() {
        let prefs = UiPrefs::default();
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        reader.apply_first_page(
            Page {
                hits: vec![
                    hit("zzzzzzzz", Kind::Prompt, "0d54d8fc", "short", 5),
                    hit("yyyyyyyy", Kind::ToolOutput, "0d54d8fc", "part1", 10),
                    hit("xxxxxxxx", Kind::Prompt, "0d54d8fc", "head", 12),
                ],
                next: None,
            },
            &prefs,
        );

        assert_eq!(reader.cycle_entry(99), SessionEntryToggle::NoOp);

        assert_eq!(reader.cycle_entry(0), SessionEntryToggle::Collapsed(true));
        assert!(reader.entries[0].collapsed);
        assert_eq!(reader.cycle_entry(0), SessionEntryToggle::Collapsed(false));
        assert!(!reader.entries[0].collapsed);

        assert!(reader.entries[1].collapsed);
        assert_eq!(reader.cycle_entry(1), SessionEntryToggle::Collapsed(false));
        assert!(!reader.entries[1].collapsed);
        assert!(reader.entries[1].inline_expansion.is_none());

        let SessionEntryToggle::ExpandFull(args) = reader.cycle_entry(1) else {
            panic!("expected ExpandFull on second cycle of excerpt");
        };
        assert_eq!(args.entry, "yyyyyyyy");
        assert_eq!(args.before, 0);
        assert_eq!(args.after, 0);
        assert_eq!(args.from, None);

        reader.apply_inline_expand(
            1,
            Shown {
                entries: vec![ShownEntry {
                    reference: Printed("yyyyyyyy".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::ToolOutput,
                        ts: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        tool: Some("Bash".to_owned()),
                        text: "part1part2".to_owned(),
                        start: 0,
                        len: 10,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: false,
                more_after: false,
            },
        );

        assert_eq!(reader.cycle_entry(1), SessionEntryToggle::Collapsed(true));
        assert!(reader.entries[1].collapsed);
        assert_eq!(reader.cycle_entry(1), SessionEntryToggle::Collapsed(false));
        assert!(!reader.entries[1].collapsed);

        let SessionEntryToggle::ExpandFull(prompt_args) = reader.cycle_entry(2) else {
            panic!("expected ExpandFull on first cycle of expanded prompt excerpt");
        };
        assert_eq!(prompt_args.entry, "xxxxxxxx");
    }

    #[test]
    fn focus_entry_and_session_stepping_handle_empty_none_and_clamping() {
        let prefs = UiPrefs::default();
        let mut reader =
            SessionReaderState::from_route(&SessionRoute::new(RouteTopic::Default, "0d54d8fc"));
        assert_eq!(reader.focus_initial_entry(), None);
        assert_eq!(reader.focus_next_entry(), None);
        assert_eq!(reader.focus_prev_entry(), None);
        assert_eq!(reader.focus_last_entry(), None);

        reader.apply_first_page(
            Page {
                hits: vec![hit("zzzzzzzz", Kind::Prompt, "0d54d8fc", "one", 3)],
                next: None,
            },
            &prefs,
        );
        assert_eq!(reader.focus_next_entry(), Some(0));
        assert_eq!(reader.focus_next_entry(), Some(0));
        assert_eq!(reader.focus_initial_entry(), Some(0));
        reader.focused_entry = None;
        assert_eq!(reader.focus_prev_entry(), Some(0));

        let mut sessions = SessionsState::default();
        sessions.apply_list_first_page(Page {
            hits: vec![hit("zzzzzzzz", Kind::Prompt, "aaaa1111", "one", 3)],
            next: None,
        });
        assert_eq!(sessions.prev_session_handle().as_deref(), Some("aaaa1111"));
        sessions.reader = Some(SessionReaderState::from_route(&SessionRoute::new(
            RouteTopic::Default,
            "aaaa1111",
        )));
        assert_eq!(sessions.next_session_handle().as_deref(), Some("aaaa1111"));
    }
}
