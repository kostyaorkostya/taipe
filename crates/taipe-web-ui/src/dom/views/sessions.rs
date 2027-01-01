use taipe_core::index::{Kind, VariantArray};
use taipe_core::search::Hit;
use wasm_bindgen::JsCast;
use web_sys::{Document, Element, HtmlElement};

use crate::dom::el::{
    append, button, clear_children, el_class, el_text, input, scroll_into_view_nearest, set_attr,
    submit_button, toggle_class,
};
use crate::dom::time::LocalTimeFormatter;
use crate::dom::views::common::{
    TIME_PRESETS, apply_split_width_cssom, kind_badge, render_ambiguous_picker,
    render_error_banner, timestamp_span,
};
use crate::format::{PrettyJson, TimezoneMode, escape};
use crate::state::{
    ActivePane, AmbiguousTarget, AppState, SessionEntryItem, SessionReaderState, UiPrefs,
};

pub fn render_sessions_into(
    doc: &Document,
    workspace: &Element,
    state: &AppState,
    full_reader: bool,
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(workspace);

    let toolbar = el_class(doc, "section", "view-toolbar");
    let form = el_class(doc, "form", "search-bar-row");
    set_attr(&form, "data-action", "sessions-filter-submit");

    append(&form, &el_text(doc, "span", "filter-group-label", "Time"));
    for (label, value) in TIME_PRESETS {
        let active = state.sessions.since.trim() == value && state.sessions.until.trim().is_empty();
        let btn = button(doc, "btn-sm", label, "sessions-time-preset");
        set_attr(&btn, "data-since", value);
        toggle_class(&btn, "is-active", active && !value.is_empty());
        append(&form, &btn);
    }

    let since_in = input(doc, "text", "filter-input-sm", "sessions_since");
    set_attr(&since_in, "placeholder", "Since (7d / date)");
    set_attr(&since_in, "data-action-input", "sessions-since-input");
    since_in.set_value(&state.sessions.since);
    append(&form, &since_in);

    let until_in = input(doc, "text", "filter-input-sm", "sessions_until");
    set_attr(&until_in, "placeholder", "Until (date)");
    set_attr(&until_in, "data-action-input", "sessions-until-input");
    until_in.set_value(&state.sessions.until);
    append(&form, &until_in);

    append(&form, &submit_button(doc, "btn-primary btn-sm", "Filter"));
    append(&form, &button(doc, "btn-sm", "Copy CLI", "copy-cli"));
    append(&toolbar, &form);
    append(workspace, &toolbar);

    let is_full = full_reader && state.sessions.reader.is_some();
    let split = el_class(
        doc,
        "div",
        if is_full {
            "split-pane is-full-reader"
        } else {
            "split-pane"
        },
    );
    set_attr(&split, "data-slot", "sessions-split");
    if let Ok(split_html) = split.clone().dyn_into::<HtmlElement>() {
        apply_split_width_cssom(
            &split_html,
            state.prefs.split_ratio,
            UiPrefs::DEFAULT_SPLIT_RATIO,
        );
    }

    let left = el_class(
        doc,
        "div",
        if state.active_pane == ActivePane::Left {
            "split-left is-pane-active"
        } else {
            "split-left"
        },
    );
    set_attr(&left, "data-slot", "sessions-list-pane");
    render_sessions_list_into(doc, &left, state, time_fmt);
    append(&split, &left);

    let divider = el_class(doc, "div", "split-divider");
    set_attr(&divider, "role", "separator");
    set_attr(&divider, "aria-orientation", "vertical");
    set_attr(&divider, "aria-label", "Resize sessions and reader panes");
    set_attr(&divider, "tabindex", "0");
    set_attr(&divider, "data-role", "split-divider");
    append(&split, &divider);

    let right = el_class(
        doc,
        "div",
        if state.active_pane == ActivePane::Right {
            "split-right is-pane-active"
        } else {
            "split-right"
        },
    );
    set_attr(&right, "data-slot", "session-reader-pane");
    render_session_reader_into(doc, &right, state, full_reader, time_fmt);
    append(&split, &right);

    append(workspace, &split);
}

pub fn render_sessions_list_into(
    doc: &Document,
    pane: &Element,
    state: &AppState,
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(pane);

    if let Some(err) = &state.sessions.error {
        append(
            pane,
            &render_error_banner(doc, err, "sessions-retry", Some("sessions-restart")),
        );
    }

    if state.sessions.loading && state.sessions.sessions.is_empty() {
        append(
            pane,
            &el_text(doc, "div", "empty-state", "Loading sessions..."),
        );
        return;
    }

    if state.sessions.sessions.is_empty() {
        append(
            pane,
            &el_text(doc, "div", "empty-state", "No sessions found."),
        );
        return;
    }

    let active_handle = state.sessions.reader.as_ref().map(|r| r.handle.as_str());
    let list = el_class(doc, "div", "sessions-list");
    set_attr(&list, "data-slot", "sessions-list");
    for hit in &state.sessions.sessions {
        append(
            &list,
            &build_session_list_item(doc, hit, active_handle, &state.prefs.timezone, time_fmt),
        );
    }
    append(pane, &list);

    let footer = el_class(doc, "div", "pane-footer");
    set_attr(&footer, "data-slot", "sessions-footer");
    render_sessions_footer_into(doc, &footer, state);
    append(pane, &footer);
}

pub fn append_sessions_page(
    doc: &Document,
    pane: &Element,
    state: &AppState,
    prev_len: usize,
    time_fmt: &LocalTimeFormatter,
) {
    let active_handle = state.sessions.reader.as_ref().map(|r| r.handle.as_str());
    if let Ok(Some(list)) = pane.query_selector("[data-slot=\"sessions-list\"]") {
        for hit in state.sessions.sessions.iter().skip(prev_len) {
            append(
                &list,
                &build_session_list_item(doc, hit, active_handle, &state.prefs.timezone, time_fmt),
            );
        }
    }
    if let Ok(Some(footer)) = pane.query_selector("[data-slot=\"sessions-footer\"]") {
        render_sessions_footer_into(doc, &footer, state);
    }
}

pub fn render_sessions_footer_into(doc: &Document, footer: &Element, state: &AppState) {
    clear_children(footer);
    if state.sessions.next_cursor.is_some() {
        let btn = button(
            doc,
            "btn-sm",
            if state.sessions.loading_more {
                "Loading more..."
            } else {
                "Load more"
            },
            "sessions-load-more",
        );
        btn.set_disabled(state.sessions.loading_more);
        append(footer, &btn);
    }
}

fn build_session_list_item(
    doc: &Document,
    hit: &Hit,
    active_handle: Option<&str>,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let handle = hit.session.as_ref().map_or("", |s| s.0.as_str());
    let selected = active_handle.is_some_and(|active| {
        let a = active.to_ascii_lowercase();
        let h = handle.to_ascii_lowercase();
        !h.is_empty() && (a.starts_with(&h) || h.starts_with(&a))
    });

    let item = el_class(
        doc,
        "article",
        if selected {
            "session-item is-selected"
        } else {
            "session-item"
        },
    );
    set_attr(&item, "data-action", "open-session");
    set_attr(&item, "data-session-handle", handle);
    set_attr(&item, "tabindex", "0");

    let meta = el_class(doc, "div", "card-meta");
    append(&meta, &el_text(doc, "span", "mono", handle));
    append(&meta, &kind_badge(doc, hit.kind));
    if let Some(tool) = &hit.tool {
        append(
            &meta,
            &el_text(doc, "span", "badge badge-tool", &escape(tool, false)),
        );
    }
    if let Some(ts) = hit.ts {
        append(&meta, &timestamp_span(doc, ts.0, tz, time_fmt));
    }
    append(&item, &meta);

    let preview = el_text(
        doc,
        "p",
        "session-preview",
        &escape(&hit.snippet.text, true),
    );
    append(&item, &preview);
    item
}

pub fn render_session_reader_into(
    doc: &Document,
    pane: &Element,
    state: &AppState,
    full_reader: bool,
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(pane);
    let Some(reader) = &state.sessions.reader else {
        append(
            pane,
            &el_text(
                doc,
                "div",
                "empty-state",
                "Select a session on the left to read it chronologically.",
            ),
        );
        return;
    };

    let header = el_class(doc, "div", "reader-header");
    let title_row = el_class(doc, "div", "reader-title-row");
    append(
        &title_row,
        &el_text(doc, "span", "mono", &format!("Session {}", reader.handle)),
    );
    append(&header, &title_row);

    let actions = el_class(doc, "div", "reader-actions");
    let search_btn = button(doc, "btn-sm", "Search in session", "session-search-in");
    set_attr(&search_btn, "data-session-handle", &reader.handle);
    append(&actions, &search_btn);

    let full_btn = button(
        doc,
        "btn-sm",
        if full_reader { "Split" } else { "Full" },
        "session-toggle-full",
    );
    append(&actions, &full_btn);

    append(&actions, &button(doc, "btn-sm", "Copy CLI", "copy-cli"));
    append(&header, &actions);
    append(pane, &header);

    let subagent_bar = el_class(doc, "div", "subagent-bar");
    set_attr(&subagent_bar, "data-slot", "subagent-bar");
    render_subagent_bar_into(doc, &subagent_bar, reader);
    append(pane, &subagent_bar);

    let kind_bar = el_class(doc, "div", "kind-filter-bar");
    append(
        &kind_bar,
        &el_text(doc, "span", "filter-group-label", "Kinds"),
    );
    for &kind in Kind::VARIANTS {
        let active = reader.kinds.contains(&kind);
        let btn = button(doc, "btn-sm", kind.name(), "session-toggle-kind");
        set_attr(&btn, "data-kind", kind.name());
        set_attr(&btn, "aria-pressed", if active { "true" } else { "false" });
        toggle_class(&btn, "is-active", active);
        append(&kind_bar, &btn);
    }
    append(pane, &kind_bar);

    if let Some(ambiguous) = &reader.ambiguous {
        append(
            pane,
            &render_ambiguous_picker(
                doc,
                ambiguous,
                AmbiguousTarget::Session,
                &state.prefs.timezone,
                time_fmt,
            ),
        );
    }

    if let Some(err) = &reader.error {
        append(
            pane,
            &render_error_banner(doc, err, "session-retry", Some("session-restart")),
        );
    }

    if reader.loading && reader.entries.is_empty() {
        append(
            pane,
            &el_text(doc, "div", "empty-state", "Loading session..."),
        );
        return;
    }

    if reader.entries.is_empty() {
        append(
            pane,
            &el_text(doc, "div", "empty-state", "No docs in this session."),
        );
        return;
    }

    let entries_el = el_class(doc, "div", "session-entries");
    set_attr(&entries_el, "data-slot", "session-entries");
    let show_focus = state.active_pane == ActivePane::Right;
    for (idx, item) in reader.entries.iter().enumerate() {
        let focused = show_focus && reader.focused_entry == Some(idx);
        append(
            &entries_el,
            &build_session_entry_card(doc, idx, item, focused, &state.prefs.timezone, time_fmt),
        );
    }
    append(pane, &entries_el);

    let footer = el_class(doc, "div", "pane-footer");
    set_attr(&footer, "data-slot", "session-reader-footer");
    render_session_reader_footer_into(doc, &footer, reader);
    append(pane, &footer);
}

fn render_subagent_bar_into(doc: &Document, bar: &Element, reader: &SessionReaderState) {
    clear_children(bar);
    let handles = reader.subagent_handles();
    if handles.is_empty() {
        set_attr(bar, "hidden", "");
        return;
    }
    let _ = bar.remove_attribute("hidden");
    append(
        bar,
        &el_text(doc, "span", "filter-group-label", "Subagents"),
    );
    for handle in handles {
        let pill = button(doc, "btn-sm mono", &handle, "open-session");
        set_attr(&pill, "data-session-handle", &handle);
        append(bar, &pill);
    }
}

pub fn render_session_reader_footer_into(
    doc: &Document,
    footer: &Element,
    reader: &SessionReaderState,
) {
    clear_children(footer);
    if reader.next_cursor.is_some() {
        let btn = button(
            doc,
            "btn-sm",
            if reader.loading_more {
                "Loading more..."
            } else {
                "Load more"
            },
            "session-load-more",
        );
        btn.set_disabled(reader.loading_more);
        append(footer, &btn);
    }
}

pub fn append_session_entries(
    doc: &Document,
    pane: &Element,
    reader: &SessionReaderState,
    prev_len: usize,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) {
    if let Ok(Some(list)) = pane.query_selector("[data-slot=\"session-entries\"]") {
        for (idx, item) in reader.entries.iter().enumerate().skip(prev_len) {
            append(
                &list,
                &build_session_entry_card(doc, idx, item, false, tz, time_fmt),
            );
        }
    }
    if let Ok(Some(bar)) = pane.query_selector("[data-slot=\"subagent-bar\"]") {
        render_subagent_bar_into(doc, &bar, reader);
    }
    if let Ok(Some(footer)) = pane.query_selector("[data-slot=\"session-reader-footer\"]") {
        render_session_reader_footer_into(doc, &footer, reader);
    }
}

fn build_session_entry_card(
    doc: &Document,
    index: usize,
    item: &SessionEntryItem,
    focused: bool,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let class = match (item.collapsed, focused) {
        (true, true) => "session-entry is-collapsed is-focused",
        (true, false) => "session-entry is-collapsed",
        (false, true) => "session-entry is-focused",
        (false, false) => "session-entry",
    };
    let card = el_class(doc, "section", class);
    let idx_str = index.to_string();
    set_attr(&card, "data-session-entry-idx", &idx_str);

    let header = el_class(doc, "div", "session-entry-header");
    set_attr(&header, "data-action", "session-toggle-collapse");
    set_attr(&header, "data-session-entry-idx", &idx_str);

    let meta = el_class(doc, "div", "card-meta");
    let collapse_btn = button(
        doc,
        "btn-sm btn-ghost disclosure-btn",
        if item.collapsed {
            "\u{25b8}"
        } else {
            "\u{25be}"
        },
        "session-toggle-collapse",
    );
    set_attr(&collapse_btn, "data-session-entry-idx", &idx_str);
    set_attr(
        &collapse_btn,
        "aria-expanded",
        if item.collapsed { "false" } else { "true" },
    );
    set_attr(
        &collapse_btn,
        "aria-label",
        if item.collapsed {
            "Expand entry"
        } else {
            "Collapse entry"
        },
    );
    append(&meta, &collapse_btn);
    append(&meta, &kind_badge(doc, item.hit.kind));
    if let Some(tool) = &item.hit.tool {
        append(
            &meta,
            &el_text(doc, "span", "badge badge-tool", &escape(tool, false)),
        );
    }
    if item.is_subagent
        && let Some(sub) = &item.hit.session
    {
        let pill = button(
            doc,
            "btn-sm badge badge-subagent",
            &format!("subagent {}", sub.0),
            "open-session",
        );
        set_attr(&pill, "data-session-handle", &sub.0);
        append(&meta, &pill);
    }
    if let Some(ts) = item.hit.ts {
        append(&meta, &timestamp_span(doc, ts.0, tz, time_fmt));
    }

    let ref_btn = button(
        doc,
        "btn-sm btn-ghost mono",
        &item.hit.reference.0,
        "open-show",
    );
    set_attr(&ref_btn, "data-entry-ref", &item.hit.reference.0);
    append(&meta, &ref_btn);

    append(
        &meta,
        &el_text(doc, "span", "mono muted", &format!("{} B", item.hit.len)),
    );
    append(&header, &meta);
    append(&card, &header);

    let body = el_class(doc, "div", "session-entry-body");
    render_session_entry_body_into(doc, &body, index, item);
    append(&card, &body);

    card
}

fn render_session_entry_body_into(
    doc: &Document,
    body: &Element,
    index: usize,
    item: &SessionEntryItem,
) {
    clear_children(body);

    if let Some(exp) = &item.inline_expansion {
        let display_text = if exp.text.is_empty() {
            item.hit.snippet.text.as_str()
        } else {
            exp.text.as_str()
        };
        let rendered = if exp.pretty_json {
            PrettyJson::parse(display_text).text.into_owned()
        } else {
            display_text.to_owned()
        };
        let pre = el_class(
            doc,
            "pre",
            if exp.wrap {
                "doc-body"
            } else {
                "doc-body is-nowrap"
            },
        );
        pre.set_text_content(Some(&escape(&rendered, true)));
        append(body, &pre);

        let footer = el_class(doc, "div", "session-entry-footer");
        if exp.cut_at_ingest {
            append(
                &footer,
                &el_text(doc, "span", "badge badge-warn", "(cut at ingest)"),
            );
        }
        if exp.redacted {
            append(
                &footer,
                &el_text(doc, "span", "badge badge-warn", "redacted"),
            );
        }
        if !exp.text.is_empty() && PrettyJson::parse(&exp.text).is_valid_json {
            let pretty_btn = button(
                doc,
                "btn-sm",
                if exp.pretty_json { "Raw" } else { "Pretty" },
                "session-inline-toggle-pretty",
            );
            set_attr(&pretty_btn, "data-session-entry-idx", &index.to_string());
            append(&footer, &pretty_btn);
        }
        let wrap_btn = button(
            doc,
            "btn-sm",
            if exp.wrap { "No wrap" } else { "Wrap" },
            "session-inline-toggle-wrap",
        );
        set_attr(&wrap_btn, "data-session-entry-idx", &index.to_string());
        append(&footer, &wrap_btn);

        if exp.loading {
            append(
                &footer,
                &el_text(doc, "span", "muted", "Loading full doc..."),
            );
        } else if exp.more.is_some() {
            let more_btn = button(doc, "btn-sm", "Load next 32 KiB", "session-inline-expand");
            set_attr(&more_btn, "data-session-entry-idx", &index.to_string());
            append(&footer, &more_btn);
        } else if exp.error.is_some() && exp.text.is_empty() {
            let retry_btn = button(doc, "btn-sm", "Retry full doc", "session-inline-expand");
            set_attr(&retry_btn, "data-session-entry-idx", &index.to_string());
            append(&footer, &retry_btn);
        }
        if let Some(err) = &exp.error {
            append(&footer, &el_text(doc, "span", "jump-error", err));
        }
        append(body, &footer);
        return;
    }

    let pre = el_class(doc, "pre", "doc-body");
    pre.set_text_content(Some(&escape(&item.hit.snippet.text, true)));
    append(body, &pre);

    if item.hit.truncated || item.is_excerpt() {
        let footer = el_class(doc, "div", "session-entry-footer");
        if item.hit.truncated {
            append(
                &footer,
                &el_text(doc, "span", "badge badge-warn", "(cut at ingest)"),
            );
        }
        if item.is_excerpt() {
            let expand_btn = button(
                doc,
                "btn-sm",
                &format!("Expand full doc ({} B)", item.hit.len),
                "session-inline-expand",
            );
            set_attr(&expand_btn, "data-session-entry-idx", &index.to_string());
            append(&footer, &expand_btn);
        }
        append(body, &footer);
    }
}

pub fn patch_selected_session(pane: &Element, active_handle: Option<&str>) {
    let Ok(nodes) = pane.query_selector_all(".session-item[data-session-handle]") else {
        return;
    };
    let active_lc = active_handle.map(str::to_ascii_lowercase);
    for i in 0..nodes.length() {
        let Some(node) = nodes.item(i) else {
            continue;
        };
        let Ok(item) = node.dyn_into::<Element>() else {
            continue;
        };
        let handle_lc = item
            .get_attribute("data-session-handle")
            .unwrap_or_default()
            .to_ascii_lowercase();
        let selected = active_lc.as_deref().is_some_and(|a| {
            !handle_lc.is_empty() && (a.starts_with(&handle_lc) || handle_lc.starts_with(a))
        });
        toggle_class(&item, "is-selected", selected);
        if selected {
            scroll_into_view_nearest(&item);
        }
    }
}

pub fn patch_focused_session_entry(pane: &Element, focused_index: Option<usize>) {
    let Ok(nodes) = pane.query_selector_all(".session-entry[data-session-entry-idx]") else {
        return;
    };
    let target = focused_index.map(|i| i.to_string());
    for i in 0..nodes.length() {
        let Some(node) = nodes.item(i) else {
            continue;
        };
        let Ok(card) = node.dyn_into::<Element>() else {
            continue;
        };
        let is_focused =
            target.as_deref() == card.get_attribute("data-session-entry-idx").as_deref();
        toggle_class(&card, "is-focused", is_focused);
        if is_focused {
            scroll_into_view_nearest(&card);
        }
    }
}

fn find_session_entry_card(pane: &Element, index: usize) -> Option<Element> {
    pane.query_selector(&format!(
        ".session-entry[data-session-entry-idx=\"{index}\"]"
    ))
    .ok()
    .flatten()
}

pub fn patch_session_entry_collapse(pane: &Element, index: usize, collapsed: bool) {
    let Some(card) = find_session_entry_card(pane, index) else {
        return;
    };
    toggle_class(&card, "is-collapsed", collapsed);
    if let Ok(Some(btn)) = card.query_selector("button[data-action=\"session-toggle-collapse\"]") {
        btn.set_text_content(Some(if collapsed { "\u{25b8}" } else { "\u{25be}" }));
        set_attr(
            &btn,
            "aria-expanded",
            if collapsed { "false" } else { "true" },
        );
        set_attr(
            &btn,
            "aria-label",
            if collapsed {
                "Expand entry"
            } else {
                "Collapse entry"
            },
        );
    }
}

pub fn patch_session_entry_inline(
    doc: &Document,
    pane: &Element,
    index: usize,
    item: &SessionEntryItem,
) {
    let Some(card) = find_session_entry_card(pane, index) else {
        return;
    };
    toggle_class(&card, "is-collapsed", item.collapsed);
    if let Ok(Some(btn)) = card.query_selector("button[data-action=\"session-toggle-collapse\"]") {
        btn.set_text_content(Some(if item.collapsed {
            "\u{25b8}"
        } else {
            "\u{25be}"
        }));
        set_attr(
            &btn,
            "aria-expanded",
            if item.collapsed { "false" } else { "true" },
        );
        set_attr(
            &btn,
            "aria-label",
            if item.collapsed {
                "Expand entry"
            } else {
                "Collapse entry"
            },
        );
    }
    if let Ok(Some(body)) = card.query_selector(".session-entry-body") {
        render_session_entry_body_into(doc, &body, index, item);
    }
}
