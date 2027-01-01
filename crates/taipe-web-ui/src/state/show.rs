//! Entry `Show` state: per-doc collapse/JSON/wrap toggles, `(cut at ingest)`
//! vs `ShownEntry.more` continuation merging (on named and neighbor entries),
//! and earlier/later context splicing.

use taipe_core::index::{Kind, Timestamp};
use taipe_core::search::{MAX_CONTEXT, Shown, ShownDoc, ShownEntry, TextPosition};
use taipe_query_cli::args::DEFAULT_CONTEXT;
use taipe_wire::query::ShowArgs;

use crate::format::{ExcerptBounds, PrettyJson};
use crate::route::{RouteTopic, ShowRoute};
use crate::state::prefs::UiPrefs;
use crate::state::search::{AmbiguousState, ViewError};

#[derive(Clone, PartialEq, Eq, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent doc-metadata and per-card display toggles"
)]
pub struct ShowDocState {
    pub doc_index: u32,
    pub kind: Kind,
    pub ts: Option<Timestamp>,
    pub session: Option<String>,
    pub tool: Option<String>,
    pub text: String,
    pub start: u64,
    pub len: u64,
    /// True when the line was truncated to a stub at ingest (middle missing).
    pub cut_at_ingest: bool,
    pub collapsed: bool,
    pub pretty_json: bool,
    pretty_json_override: Option<bool>,
    pub wrap: bool,
}

impl ShowDocState {
    /// Default auto-collapse threshold for surrounding `tool_output` docs.
    pub const LONG_TOOL_OUTPUT_LINES: usize = 15;
    /// Default auto-collapse byte threshold for surrounding `tool_output` docs.
    pub const LONG_TOOL_OUTPUT_BYTES: usize = 1024;

    pub fn from_shown_doc(
        doc_index: u32,
        doc: ShownDoc,
        is_named_entry: bool,
        prefs: &UiPrefs,
    ) -> Self {
        let collapsed = if is_named_entry || !prefs.default_collapse_tools_think {
            false
        } else {
            match doc.kind {
                Kind::Thinking => true,
                Kind::ToolOutput => {
                    doc.len > Self::LONG_TOOL_OUTPUT_BYTES as u64
                        || doc.text.len() > Self::LONG_TOOL_OUTPUT_BYTES
                        || doc.text.lines().count() > Self::LONG_TOOL_OUTPUT_LINES
                }
                Kind::Prompt | Kind::Response | Kind::ToolCall | Kind::Other => false,
            }
        };
        let pretty_json = doc.kind == Kind::ToolCall && PrettyJson::parse(&doc.text).is_valid_json;
        Self {
            doc_index,
            kind: doc.kind,
            ts: doc.ts,
            session: doc.session.map(|s| s.0),
            tool: doc.tool,
            text: doc.text,
            start: doc.start,
            len: doc.len,
            cut_at_ingest: doc.truncated,
            collapsed,
            pretty_json,
            pretty_json_override: None,
            wrap: true,
        }
    }

    pub fn can_pretty_print(&self) -> bool {
        PrettyJson::parse(&self.text).is_valid_json
    }

    /// Returns the display text respecting `pretty_json` (falling back to raw
    /// if the loaded slice is not valid JSON).
    pub fn rendered_text(&self) -> PrettyJson<'_> {
        if self.pretty_json {
            PrettyJson::parse(&self.text)
        } else {
            PrettyJson {
                text: std::borrow::Cow::Borrowed(&self.text),
                is_valid_json: false,
            }
        }
    }

    pub fn excerpt_bounds(&self) -> ExcerptBounds {
        ExcerptBounds::of(self.start, self.text.len(), self.len)
    }

    pub fn format_bytes(&self) -> String {
        if self.excerpt_bounds().is_excerpt() {
            format!("{}/{} B", self.text.len(), self.len)
        } else {
            format!("{} B", self.len)
        }
    }

    pub fn toggle_collapse(&mut self) {
        self.collapsed = !self.collapsed;
    }

    pub fn toggle_pretty_json(&mut self) {
        let next = !self.pretty_json;
        self.pretty_json = next;
        self.pretty_json_override = Some(next);
    }

    pub fn toggle_wrap(&mut self) {
        self.wrap = !self.wrap;
    }

    fn merge_continuation(&mut self, incoming: &ShownDoc) {
        let existing_end = self.start.saturating_add(self.text.len() as u64);
        if incoming.start <= existing_end {
            let overlap = usize::try_from(existing_end - incoming.start).unwrap_or(usize::MAX);
            if overlap < incoming.text.len() {
                let safe = incoming.text.ceil_char_boundary(overlap);
                self.text.push_str(&incoming.text[safe..]);
            }
        } else {
            self.text.push_str(&incoming.text);
        }
        self.len = self.len.max(incoming.len);
        self.cut_at_ingest |= incoming.truncated;
        if self.kind == Kind::ToolCall && self.pretty_json_override.is_none() {
            self.pretty_json = PrettyJson::parse(&self.text).is_valid_json;
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ShowEntryState {
    pub reference: String,
    pub named: bool,
    pub redacted: bool,
    pub docs: Vec<ShowDocState>,
    /// Where the entry's text continues when response size cut it.
    pub more: Option<TextPosition>,
    pub loading_more: bool,
    pub load_more_error: Option<String>,
}

impl ShowEntryState {
    pub fn from_shown_entry(
        entry: ShownEntry,
        first_doc_index: u32,
        named: bool,
        prefs: &UiPrefs,
    ) -> Self {
        let docs = entry
            .docs
            .into_iter()
            .enumerate()
            .map(|(offset, doc)| {
                let doc_index = first_doc_index.saturating_add(u32::try_from(offset).unwrap_or(0));
                ShowDocState::from_shown_doc(doc_index, doc, named, prefs)
            })
            .collect();
        Self {
            reference: entry.reference.0,
            named,
            redacted: entry.redacted,
            docs,
            more: entry.more,
            loading_more: false,
            load_more_error: None,
        }
    }

    pub fn has_more_text(&self) -> bool {
        self.more.is_some()
    }
}

/// Entry reader state for both the split-pane `Show` panel and full-width
/// `#/t/<topic>/show/<ref>`.
#[derive(Clone, PartialEq, Eq, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent pagination boundary and async loading flags"
)]
pub struct ShowState {
    pub topic: RouteTopic,
    pub requested_ref: String,
    pub before: u32,
    pub after: u32,
    pub initial_from: Option<TextPosition>,
    pub entries: Vec<ShowEntryState>,
    pub more_before: bool,
    pub more_after: bool,
    pub loading: bool,
    pub loading_earlier: bool,
    pub loading_later: bool,
    pub error: Option<ViewError>,
    pub ambiguous: Option<AmbiguousState>,
    pub focused_doc: Option<(String, u32)>,
}

impl ShowState {
    pub const CONTEXT_LOAD_STEP: u32 = MAX_CONTEXT;

    pub fn new(route: &ShowRoute) -> Self {
        Self {
            topic: route.topic,
            requested_ref: route.entry.clone(),
            before: route.before.unwrap_or(DEFAULT_CONTEXT).min(MAX_CONTEXT),
            after: route.after.unwrap_or(DEFAULT_CONTEXT).min(MAX_CONTEXT),
            initial_from: route.from.map(|pos| pos.0),
            entries: Vec::new(),
            more_before: false,
            more_after: false,
            loading: false,
            loading_earlier: false,
            loading_later: false,
            error: None,
            ambiguous: None,
            focused_doc: None,
        }
    }

    pub fn initial_request(&mut self) -> ShowArgs {
        self.loading = true;
        self.error = None;
        self.ambiguous = None;
        ShowArgs {
            entry: self.requested_ref.clone(),
            before: self.before,
            after: self.after,
            from: self.initial_from,
        }
    }

    pub fn apply_initial(&mut self, shown: Shown, prefs: &UiPrefs) {
        self.loading = false;
        self.loading_earlier = false;
        self.loading_later = false;
        self.error = None;
        self.ambiguous = None;
        let named_first_doc = self.initial_from.map_or(0, |pos| pos.doc);
        self.entries = shown
            .entries
            .into_iter()
            .map(|entry| {
                let is_named = entry.named;
                let first_doc = if is_named { named_first_doc } else { 0 };
                ShowEntryState::from_shown_entry(entry, first_doc, is_named, prefs)
            })
            .collect();
        self.more_before = shown.more_before;
        self.more_after = shown.more_after;
        self.focused_doc = None;
    }

    pub fn focus_initial_doc(&mut self) -> Option<(&str, u32)> {
        if let Some((ref entry_ref, doc_idx)) = self.focused_doc
            && self.entries.iter().any(|e| {
                e.reference.eq_ignore_ascii_case(entry_ref)
                    && e.docs.iter().any(|d| d.doc_index == doc_idx)
            })
        {
            return self.focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx));
        }
        let target = self
            .entries
            .iter()
            .find(|e| e.named)
            .and_then(|e| e.docs.first().map(|d| (e.reference.clone(), d.doc_index)))
            .or_else(|| {
                self.entries
                    .iter()
                    .find_map(|e| e.docs.first().map(|d| (e.reference.clone(), d.doc_index)))
            });
        self.focused_doc = target;
        self.focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx))
    }

    pub fn focus_next_doc(&mut self) -> Option<(&str, u32)> {
        let keys = self.doc_keys();
        if keys.is_empty() {
            self.focused_doc = None;
            return None;
        }
        let next = match &self.focused_doc {
            Some((r, idx)) => {
                let pos = keys
                    .iter()
                    .position(|(kr, ki)| kr.eq_ignore_ascii_case(r) && *ki == *idx);
                match pos {
                    Some(i) if i + 1 < keys.len() => keys[i + 1].clone(),
                    Some(i) => keys[i].clone(),
                    None => keys[0].clone(),
                }
            }
            None => keys[0].clone(),
        };
        self.focused_doc = Some(next);
        self.focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx))
    }

    pub fn focus_prev_doc(&mut self) -> Option<(&str, u32)> {
        let keys = self.doc_keys();
        if keys.is_empty() {
            self.focused_doc = None;
            return None;
        }
        let prev = match &self.focused_doc {
            Some((r, idx)) => {
                let pos = keys
                    .iter()
                    .position(|(kr, ki)| kr.eq_ignore_ascii_case(r) && *ki == *idx);
                match pos {
                    Some(i) => keys[i.saturating_sub(1)].clone(),
                    None => keys[0].clone(),
                }
            }
            None => keys[0].clone(),
        };
        self.focused_doc = Some(prev);
        self.focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx))
    }

    pub fn focus_last_doc(&mut self) -> Option<(&str, u32)> {
        let last = self.doc_keys().pop()?;
        self.focused_doc = Some(last);
        self.focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx))
    }

    pub fn toggle_focused_doc_collapse(&mut self) -> Option<(String, u32, bool)> {
        let (entry_ref, doc_index) = self.focused_doc.clone()?;
        let entry = self
            .entries
            .iter_mut()
            .find(|e| e.reference.eq_ignore_ascii_case(&entry_ref))?;
        let doc = entry.docs.iter_mut().find(|d| d.doc_index == doc_index)?;
        doc.toggle_collapse();
        Some((entry.reference.clone(), doc_index, doc.collapsed))
    }

    fn doc_keys(&self) -> Vec<(String, u32)> {
        let mut keys = Vec::new();
        for entry in &self.entries {
            for doc in &entry.docs {
                keys.push((entry.reference.clone(), doc.doc_index));
            }
        }
        keys
    }

    /// Builds a continuation request (`[Load next 32 KiB]`) for either the
    /// named entry or a neighbor entry matching `entry_ref`.
    pub fn begin_load_more_entry(&mut self, entry_ref: &str) -> Option<ShowArgs> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.reference.eq_ignore_ascii_case(entry_ref))?;
        if entry.loading_more {
            return None;
        }
        let from = entry.more?;
        entry.loading_more = true;
        entry.load_more_error = None;
        Some(ShowArgs {
            entry: entry.reference.clone(),
            before: 0,
            after: 0,
            from: Some(from),
        })
    }

    /// Merges a `TextPosition` continuation response into the entry matching
    /// `entry_ref` without disturbing sibling entries or existing card toggles.
    pub fn apply_entry_continuation(
        &mut self,
        entry_ref: &str,
        requested_from: TextPosition,
        shown: Shown,
        prefs: &UiPrefs,
    ) {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.reference.eq_ignore_ascii_case(entry_ref))
        else {
            return;
        };
        entry.loading_more = false;
        entry.load_more_error = None;

        let Some(incoming) = shown.entries.into_iter().find(|candidate| candidate.named) else {
            entry.load_more_error = Some("continuation entry missing from response".to_owned());
            return;
        };

        if incoming.reference.0.len() > entry.reference.len() {
            let old_ref = entry.reference.clone();
            entry.reference = incoming.reference.0;
            if let Some((focused_ref, _)) = &mut self.focused_doc
                && focused_ref.eq_ignore_ascii_case(&old_ref)
            {
                focused_ref.clone_from(&entry.reference);
            }
        }
        entry.redacted |= incoming.redacted;
        entry.more = incoming.more;

        for (offset, doc) in incoming.docs.into_iter().enumerate() {
            let doc_index = requested_from
                .doc
                .saturating_add(u32::try_from(offset).unwrap_or(0));
            if let Some(existing) = entry.docs.iter_mut().find(|d| d.doc_index == doc_index) {
                existing.merge_continuation(&doc);
            } else {
                entry.docs.push(ShowDocState::from_shown_doc(
                    doc_index,
                    doc,
                    entry.named,
                    prefs,
                ));
            }
        }
    }

    pub fn fail_entry_continuation(&mut self, entry_ref: &str, message: String) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.reference.eq_ignore_ascii_case(entry_ref))
        {
            entry.loading_more = false;
            entry.load_more_error = Some(message);
        }
    }

    /// Requests up to [`Self::CONTEXT_LOAD_STEP`] earlier entries before the
    /// first loaded entry.
    pub fn begin_load_earlier(&mut self) -> Option<ShowArgs> {
        if !self.more_before || self.loading_earlier {
            return None;
        }
        let first = self.entries.first()?;
        self.loading_earlier = true;
        self.error = None;
        Some(ShowArgs {
            entry: first.reference.clone(),
            before: Self::CONTEXT_LOAD_STEP,
            after: 0,
            from: None,
        })
    }

    /// Splices earlier entries ahead of `self.entries`, preserving all
    /// existing entries and their toggle/continuation state.
    pub fn apply_earlier(&mut self, shown: Shown, prefs: &UiPrefs) {
        self.loading_earlier = false;
        let anchor = shown
            .entries
            .iter()
            .position(|entry| entry.named)
            .unwrap_or(shown.entries.len());
        let existing_refs: Vec<String> = self
            .entries
            .iter()
            .map(|entry| entry.reference.clone())
            .collect();
        let mut prepended = Vec::with_capacity(anchor);
        for entry in shown.entries.into_iter().take(anchor) {
            if !existing_refs.contains(&entry.reference.0) {
                prepended.push(ShowEntryState::from_shown_entry(entry, 0, false, prefs));
            }
        }
        if !prepended.is_empty() {
            prepended.append(&mut self.entries);
            self.entries = prepended;
        }
        self.more_before = shown.more_before;
    }

    /// Requests up to [`Self::CONTEXT_LOAD_STEP`] later entries after the last
    /// loaded entry.
    pub fn begin_load_later(&mut self) -> Option<ShowArgs> {
        if !self.more_after || self.loading_later {
            return None;
        }
        let last = self.entries.last()?;
        self.loading_later = true;
        self.error = None;
        Some(ShowArgs {
            entry: last.reference.clone(),
            before: 0,
            after: Self::CONTEXT_LOAD_STEP,
            from: None,
        })
    }

    /// Splices later entries after `self.entries`, preserving all existing
    /// entries and their toggle/continuation state.
    pub fn apply_later(&mut self, shown: Shown, prefs: &UiPrefs) {
        self.loading_later = false;
        let anchor = shown.entries.iter().position(|entry| entry.named);
        let start = anchor.map_or(0, |idx| idx + 1);
        for entry in shown.entries.into_iter().skip(start) {
            if !self
                .entries
                .iter()
                .any(|existing| existing.reference == entry.reference.0)
            {
                self.entries
                    .push(ShowEntryState::from_shown_entry(entry, 0, false, prefs));
            }
        }
        self.more_after = shown.more_after;
    }

    pub fn to_route(&self) -> ShowRoute {
        ShowRoute {
            topic: self.topic,
            entry: self.requested_ref.clone(),
            before: (self.before != DEFAULT_CONTEXT).then_some(self.before),
            after: (self.after != DEFAULT_CONTEXT).then_some(self.after),
            from: self.initial_from.map(taipe_query_cli::Position),
        }
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::index::Printed;

    use super::*;

    fn doc(kind: Kind, text: &str, start: u64, len: u64, truncated: bool) -> ShownDoc {
        ShownDoc {
            kind,
            ts: Some(Timestamp(1_700_000_000_000)),
            session: Some(Printed("0d54d8fc".to_owned())),
            tool: (kind == Kind::ToolCall || kind == Kind::ToolOutput).then(|| "Bash".to_owned()),
            text: text.to_owned(),
            start,
            len,
            truncated,
        }
    }

    fn entry(
        reference: &str,
        named: bool,
        docs: Vec<ShownDoc>,
        more: Option<TextPosition>,
    ) -> ShownEntry {
        ShownEntry {
            reference: Printed(reference.to_owned()),
            named,
            redacted: false,
            docs,
            more,
        }
    }

    #[test]
    fn collapse_and_pretty_json_defaults_respect_named_and_thresholds() {
        let prefs = UiPrefs::default();
        let long_lines = (0..16)
            .map(|n| format!("line {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        let short_output = "ok\n";
        let big_bytes = "x".repeat(1025);

        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        show.apply_initial(
            Shown {
                entries: vec![
                    entry(
                        "zzzzzzzz",
                        false,
                        vec![
                            doc(Kind::Thinking, "thought", 0, 7, false),
                            doc(
                                Kind::ToolOutput,
                                short_output,
                                0,
                                short_output.len() as u64,
                                false,
                            ),
                            doc(
                                Kind::ToolOutput,
                                &long_lines,
                                0,
                                long_lines.len() as u64,
                                false,
                            ),
                            doc(
                                Kind::ToolOutput,
                                &big_bytes,
                                0,
                                big_bytes.len() as u64,
                                true,
                            ),
                        ],
                        None,
                    ),
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![
                            doc(Kind::Thinking, "named thinking", 0, 14, false),
                            doc(Kind::ToolCall, r#"{"cmd":"ls"}"#, 0, 12, false),
                            doc(Kind::ToolCall, "not-json", 0, 8, false),
                            doc(
                                Kind::ToolOutput,
                                &big_bytes,
                                0,
                                big_bytes.len() as u64,
                                false,
                            ),
                        ],
                        Some(TextPosition {
                            doc: 3,
                            offset: 512,
                        }),
                    ),
                ],
                more_before: true,
                more_after: true,
            },
            &prefs,
        );

        let neighbor = &show.entries[0];
        assert!(neighbor.docs[0].collapsed);
        assert!(!neighbor.docs[1].collapsed);
        assert!(neighbor.docs[2].collapsed);
        assert!(neighbor.docs[3].collapsed);
        assert!(neighbor.docs[3].cut_at_ingest);
        assert!(!neighbor.has_more_text());

        let named = &mut show.entries[1];
        assert!(named.docs.iter().all(|d| !d.collapsed));
        assert!(named.has_more_text());
        assert!(named.docs[1].pretty_json);
        assert!(named.docs[1].rendered_text().text.contains('\n'));
        assert!(!named.docs[2].pretty_json);

        named.docs[1].toggle_pretty_json();
        assert!(!named.docs[1].pretty_json);
        assert_eq!(named.docs[1].rendered_text().text, r#"{"cmd":"ls"}"#);

        assert!(named.docs[1].wrap);
        named.docs[1].toggle_wrap();
        assert!(!named.docs[1].wrap);
    }

    #[test]
    fn merges_text_position_continuations_on_both_named_and_neighbor_entries() {
        let prefs = UiPrefs::default();
        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        show.apply_initial(
            Shown {
                entries: vec![
                    entry(
                        "zzzzzzzz",
                        false,
                        vec![doc(Kind::ToolCall, r#"{"cmd":"#, 0, 14, false)],
                        Some(TextPosition { doc: 0, offset: 7 }),
                    ),
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![doc(Kind::Response, "hello ", 0, 11, false)],
                        Some(TextPosition { doc: 0, offset: 6 }),
                    ),
                ],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );

        assert!(!show.entries[0].docs[0].pretty_json);
        let neighbor_req = show.begin_load_more_entry("zzzzzzzz").unwrap();
        assert_eq!(neighbor_req.entry, "zzzzzzzz");
        assert_eq!(neighbor_req.before, 0);
        assert_eq!(neighbor_req.after, 0);
        assert_eq!(neighbor_req.from, Some(TextPosition { doc: 0, offset: 7 }));

        show.apply_entry_continuation(
            "zzzzzzzz",
            neighbor_req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "zzzzzzzz",
                    true,
                    vec![
                        doc(Kind::ToolCall, r#""echo"}"#, 7, 14, false),
                        doc(Kind::ToolOutput, "done", 0, 4, false),
                    ],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.entries[0].docs.len(), 2);
        assert_eq!(show.entries[0].docs[0].text, r#"{"cmd":"echo"}"#);
        assert!(show.entries[0].docs[0].pretty_json);
        assert_eq!(show.entries[0].docs[1].doc_index, 1);
        assert_eq!(show.entries[0].docs[1].text, "done");
        assert!(!show.entries[0].has_more_text());
        assert!(!show.entries[0].named);

        let named_req = show.begin_load_more_entry("mmmmmmmm").unwrap();
        assert_eq!(named_req.entry, "mmmmmmmm");
        assert_eq!(named_req.from, Some(TextPosition { doc: 0, offset: 6 }));
        show.apply_entry_continuation(
            "mmmmmmmm",
            named_req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![
                        doc(Kind::Response, "world", 6, 11, false),
                        doc(Kind::Thinking, "afterthought", 0, 12, false),
                    ],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.entries[1].docs[0].text, "hello world");
        assert_eq!(show.entries[1].docs[1].doc_index, 1);
        assert!(!show.entries[1].docs[1].collapsed);
        assert!(show.entries[1].named);
    }

    #[test]
    fn splices_earlier_and_later_entries_preserving_existing_card_state() {
        let prefs = UiPrefs::default();
        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        show.apply_initial(
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![doc(Kind::Prompt, "middle", 0, 6, false)],
                    None,
                )],
                more_before: true,
                more_after: true,
            },
            &prefs,
        );
        show.entries[0].docs[0].toggle_wrap();
        assert!(!show.entries[0].docs[0].wrap);

        let earlier_req = show.begin_load_earlier().unwrap();
        assert_eq!(earlier_req.entry, "mmmmmmmm");
        assert_eq!(earlier_req.before, MAX_CONTEXT);
        assert_eq!(earlier_req.after, 0);
        show.apply_earlier(
            Shown {
                entries: vec![
                    entry(
                        "zzzzzzzz",
                        false,
                        vec![doc(Kind::Prompt, "e0", 0, 2, false)],
                        None,
                    ),
                    entry(
                        "yyyyyyyy",
                        false,
                        vec![doc(Kind::Thinking, "e1", 0, 2, false)],
                        None,
                    ),
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![doc(Kind::Prompt, "middle", 0, 6, false)],
                        None,
                    ),
                ],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert!(!show.more_before);
        assert!(show.more_after);
        assert_eq!(
            show.entries
                .iter()
                .map(|e| e.reference.as_str())
                .collect::<Vec<_>>(),
            vec!["zzzzzzzz", "yyyyyyyy", "mmmmmmmm"]
        );
        assert!(show.entries[2].named);
        assert!(!show.entries[2].docs[0].wrap);
        assert!(show.entries[1].docs[0].collapsed);

        let later_req = show.begin_load_later().unwrap();
        assert_eq!(later_req.entry, "mmmmmmmm");
        assert_eq!(later_req.before, 0);
        assert_eq!(later_req.after, MAX_CONTEXT);
        show.apply_later(
            Shown {
                entries: vec![
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![doc(Kind::Prompt, "middle", 0, 6, false)],
                        None,
                    ),
                    entry(
                        "kkkkkkkk",
                        false,
                        vec![doc(Kind::Response, "l1", 0, 2, false)],
                        None,
                    ),
                ],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert!(!show.more_after);
        assert_eq!(
            show.entries
                .iter()
                .map(|e| e.reference.as_str())
                .collect::<Vec<_>>(),
            vec!["zzzzzzzz", "yyyyyyyy", "mmmmmmmm", "kkkkkkkk"]
        );
        assert!(show.entries[2].named);
        assert!(!show.entries[2].docs[0].wrap);
    }

    #[test]
    fn initial_from_preserves_doc_index_and_respects_operator_raw_override_and_errors() {
        let mut prefs = UiPrefs {
            default_collapse_tools_think: false,
            ..UiPrefs::default()
        };
        let mut route = ShowRoute::new(RouteTopic::Default, "mmmmmmmm");
        route.from = Some(taipe_query_cli::Position(TextPosition {
            doc: 2,
            offset: 10,
        }));
        let mut show = ShowState::new(&route);
        let init_req = show.initial_request();
        assert_eq!(init_req.from, Some(TextPosition { doc: 2, offset: 10 }));

        show.apply_initial(
            Shown {
                entries: vec![
                    entry(
                        "zzzzzzzz",
                        false,
                        vec![doc(Kind::Thinking, "expanded when pref off", 0, 22, false)],
                        None,
                    ),
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![doc(Kind::ToolCall, r#"{"a":"#, 10, 17, false)],
                        Some(TextPosition { doc: 2, offset: 15 }),
                    ),
                ],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert!(!show.entries[0].docs[0].collapsed);
        assert_eq!(show.entries[1].docs[0].doc_index, 2);

        show.entries[1].docs[0].toggle_pretty_json();
        show.entries[1].docs[0].toggle_pretty_json();
        assert!(!show.entries[1].docs[0].pretty_json);

        let _ = show.begin_load_more_entry("mmmmmmmm").unwrap();
        show.fail_entry_continuation("mmmmmmmm", "stale".to_owned());
        assert!(!show.entries[1].loading_more);
        assert_eq!(show.entries[1].load_more_error.as_deref(), Some("stale"));

        let req = show.begin_load_more_entry("mmmmmmmm").unwrap();
        prefs.default_collapse_tools_think = true;
        show.apply_entry_continuation(
            "mmmmmmmm",
            req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![
                        doc(Kind::ToolCall, "1}", 15, 17, false),
                        doc(Kind::Response, "doc3", 0, 4, false),
                    ],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.entries[1].docs[0].text, r#"{"a":1}"#);
        assert!(!show.entries[1].docs[0].pretty_json);
        assert_eq!(show.entries[1].docs[1].doc_index, 3);
        assert_eq!(show.entries[1].docs[1].text, "doc3");
    }

    #[test]
    fn in_flight_entry_continuation_survives_apply_earlier_index_shift() {
        let prefs = UiPrefs::default();
        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        show.apply_initial(
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![doc(Kind::Response, "part1 ", 0, 11, false)],
                    Some(TextPosition { doc: 0, offset: 6 }),
                )],
                more_before: true,
                more_after: false,
            },
            &prefs,
        );

        let cont_req = show.begin_load_more_entry("mmmmmmmm").unwrap();
        assert!(show.entries[0].loading_more);

        let _ = show.begin_load_earlier().unwrap();
        show.apply_earlier(
            Shown {
                entries: vec![
                    entry(
                        "zzzzzzzz",
                        false,
                        vec![doc(Kind::Prompt, "e0", 0, 2, false)],
                        None,
                    ),
                    entry(
                        "yyyyyyyy",
                        false,
                        vec![doc(Kind::Prompt, "e1", 0, 2, false)],
                        None,
                    ),
                    entry(
                        "mmmmmmmm",
                        true,
                        vec![doc(Kind::Response, "part1 ", 0, 11, false)],
                        None,
                    ),
                ],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.entries[2].reference, "mmmmmmmm");

        show.apply_entry_continuation(
            "mmmmmmmm",
            cont_req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![doc(Kind::Response, "part2", 6, 11, false)],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );

        assert_eq!(show.entries[0].docs[0].text, "e0");
        assert_eq!(show.entries[2].docs[0].text, "part1 part2");
        assert!(!show.entries[2].loading_more);
        assert_eq!(show.entries[2].more, None);
    }

    #[test]
    fn non_tool_call_json_stays_raw_and_overlapping_utf8_continuation_merges_cleanly() {
        let prefs = UiPrefs::default();
        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        show.apply_initial(
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![
                        doc(Kind::Response, r#"{"valid":true}"#, 0, 14, false),
                        doc(Kind::Prompt, "a🦀", 0, 8, false),
                    ],
                    Some(TextPosition { doc: 1, offset: 5 }),
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert!(!show.entries[0].docs[0].pretty_json);
        assert!(!show.entries[0].docs[1].cut_at_ingest);

        let req = show.begin_load_more_entry("mmmmmmmm").unwrap();
        show.apply_entry_continuation(
            "mmmmmmmm",
            req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "mmmmmmmm",
                    true,
                    vec![doc(Kind::Prompt, "🦀bé", 1, 8, true)],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.entries[0].docs[1].text, "a🦀bé");
        assert!(show.entries[0].docs[1].cut_at_ingest);

        show.entries[0].more = Some(TextPosition { doc: 1, offset: 8 });
        let req2 = show.begin_load_more_entry("mmmmmmmm").unwrap();
        show.apply_entry_continuation(
            "mmmmmmmm",
            req2.from.unwrap(),
            Shown {
                entries: Vec::new(),
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert!(!show.entries[0].loading_more);
        assert!(show.entries[0].load_more_error.is_some());
    }

    #[test]
    fn focus_doc_navigation_handles_empty_missing_unnamed_and_prefix_extension() {
        let prefs = UiPrefs::default();
        let mut show = ShowState::new(&ShowRoute::new(RouteTopic::Default, "mmmmmmmm"));
        assert_eq!(show.focus_next_doc(), None);
        assert_eq!(show.focus_prev_doc(), None);
        assert_eq!(show.focus_last_doc(), None);
        assert_eq!(show.toggle_focused_doc_collapse(), None);

        show.apply_initial(
            Shown {
                entries: vec![entry(
                    "zzzzzzzz",
                    false,
                    vec![doc(Kind::Prompt, "a", 0, 1, false)],
                    Some(TextPosition { doc: 0, offset: 1 }),
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.focus_initial_doc(), Some(("zzzzzzzz", 0)));
        assert_eq!(show.focus_initial_doc(), Some(("zzzzzzzz", 0)));

        show.focused_doc = Some(("stale".to_owned(), 9));
        assert_eq!(show.toggle_focused_doc_collapse(), None);
        assert_eq!(show.focus_next_doc(), Some(("zzzzzzzz", 0)));

        show.focused_doc = Some(("zzzzzzzz".to_owned(), 9));
        assert_eq!(show.toggle_focused_doc_collapse(), None);
        assert_eq!(show.focus_prev_doc(), Some(("zzzzzzzz", 0)));

        show.focused_doc = None;
        assert_eq!(show.focus_next_doc(), Some(("zzzzzzzz", 0)));
        show.focused_doc = None;
        assert_eq!(show.focus_prev_doc(), Some(("zzzzzzzz", 0)));

        let req = show.begin_load_more_entry("zzzzzzzz").unwrap();
        show.apply_entry_continuation(
            "zzzzzzzz",
            req.from.unwrap(),
            Shown {
                entries: vec![entry(
                    "zzzzzzzzkkkk",
                    true,
                    vec![doc(Kind::Prompt, "b", 1, 2, false)],
                    None,
                )],
                more_before: false,
                more_after: false,
            },
            &prefs,
        );
        assert_eq!(show.focused_doc, Some(("zzzzzzzzkkkk".to_owned(), 0)));
    }
}
