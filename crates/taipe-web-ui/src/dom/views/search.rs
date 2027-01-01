use jiff::Timestamp as JiffTimestamp;
use taipe_core::index::{Kind, VariantArray};
use taipe_core::search::{Hit, Order};
use wasm_bindgen::JsCast;
use web_sys::{Document, Element, HtmlElement, HtmlOptionElement, HtmlSelectElement};

use crate::dom::el::{
    append, button, clear_children, el, el_class, el_text, input, scroll_into_view_nearest,
    set_attr, submit_button, toggle_class,
};
use crate::dom::time::LocalTimeFormatter;
use crate::dom::views::common::{
    TIME_PRESETS, apply_split_width_cssom, kind_badge, render_ambiguous_picker,
    render_error_banner, render_snippet_into, timestamp_span,
};
use crate::dom::views::show::render_show_into;
use crate::format::{TimezoneMode, escape};
use crate::state::{ActivePane, AmbiguousTarget, AppState, TermInputMode, UiPrefs};

pub fn render_search_into(
    doc: &Document,
    workspace: &Element,
    state: &AppState,
    time_fmt: &LocalTimeFormatter,
    now: JiffTimestamp,
) {
    clear_children(workspace);

    let toolbar = el_class(doc, "section", "view-toolbar");
    set_attr(&toolbar, "data-slot", "search-toolbar");
    render_search_toolbar_into(doc, &toolbar, state, now);
    append(workspace, &toolbar);
    append(workspace, &render_search_split(doc, state, time_fmt));
}

pub fn render_search_toolbar_into(
    doc: &Document,
    toolbar: &Element,
    state: &AppState,
    now: JiffTimestamp,
) {
    clear_children(toolbar);
    let form = el_class(doc, "form", "search-bar-row");
    set_attr(&form, "data-action", "search-submit");

    let mode_label = match state.search_form.input_mode {
        TermInputMode::Parsed => "Mode: Parsed",
        TermInputMode::LiteralChips => "Mode: Literal chips",
    };
    let mode_btn = button(doc, "btn-sm", mode_label, "search-toggle-mode");
    set_attr(&mode_btn, "data-slot", "search-mode-btn");
    append(&form, &mode_btn);

    let input_wrap = render_search_terms_input(doc, state);
    append(&form, &input_wrap);

    let order_select: HtmlSelectElement = el_class(doc, "select", "").unchecked_into();
    set_attr(&order_select, "data-action-change", "search-order");
    set_attr(&order_select, "aria-label", "Sort order");
    for (ord, label) in [
        (Order::Relevance, "Relevance"),
        (Order::Newest, "Newest"),
        (Order::Oldest, "Oldest"),
    ] {
        let opt: HtmlOptionElement = el(doc, "option").unchecked_into();
        opt.set_value(ord.name());
        opt.set_text_content(Some(label));
        opt.set_selected(state.search_form.order == ord);
        append(&order_select, &opt);
    }
    append(&form, &order_select);

    let collapse_lbl = el_class(doc, "label", "checkbox-label");
    let collapse_cb = input(doc, "checkbox", "", "collapse");
    set_attr(&collapse_cb, "data-action-change", "search-toggle-collapse");
    collapse_cb.set_checked(state.search_form.collapse);
    append(&collapse_lbl, &collapse_cb);
    append(&collapse_lbl, &doc.create_text_node("Collapse by session"));
    append(&form, &collapse_lbl);

    let filter_count = state.search_form.active_filter_count();
    let filters_label = if filter_count > 0 {
        format!("Filters ({filter_count})")
    } else {
        "Filters".to_owned()
    };
    let filters_btn = button(doc, "btn-sm", &filters_label, "search-toggle-filters");
    set_attr(&filters_btn, "data-slot", "filters-toggle-btn");
    set_attr(
        &filters_btn,
        "aria-expanded",
        if state.search_form.filters_expanded {
            "true"
        } else {
            "false"
        },
    );
    toggle_class(
        &filters_btn,
        "is-active",
        state.search_form.filters_expanded || filter_count > 0,
    );
    append(&form, &filters_btn);

    append(&form, &submit_button(doc, "btn-primary btn-sm", "Search"));
    append(&form, &button(doc, "btn-sm", "Copy CLI", "copy-cli"));
    append(toolbar, &form);

    let validation_host = el_class(doc, "div", "");
    set_attr(&validation_host, "data-slot", "search-validation-host");
    render_validation_into(doc, &validation_host, state, now);
    append(toolbar, &validation_host);

    if state.search_form.filters_expanded {
        append(toolbar, &render_filters_panel(doc, state));
    }
}

fn render_search_split(doc: &Document, state: &AppState, time_fmt: &LocalTimeFormatter) -> Element {
    let split = el_class(doc, "div", "split-pane");
    set_attr(&split, "data-slot", "search-split");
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
    set_attr(&left, "data-slot", "hits-pane");
    render_hits_into(doc, &left, state, time_fmt);
    append(&split, &left);

    let divider = el_class(doc, "div", "split-divider");
    set_attr(&divider, "role", "separator");
    set_attr(&divider, "aria-orientation", "vertical");
    set_attr(&divider, "aria-label", "Resize search and show panes");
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
    set_attr(&right, "data-slot", "show-pane");
    render_show_into(
        doc,
        &right,
        state.show.as_ref(),
        true,
        state.active_pane == ActivePane::Right,
        &state.prefs.timezone,
        time_fmt,
    );
    append(&split, &right);
    split
}

fn render_search_terms_input(doc: &Document, state: &AppState) -> Element {
    let input_wrap = el_class(doc, "div", "search-input-wrap");
    match state.search_form.input_mode {
        TermInputMode::Parsed => {
            let query_in = input(doc, "search", "search-query-input", "query");
            set_attr(&query_in, "data-role", "search-query-input");
            set_attr(&query_in, "data-action-input", "search-query-input");
            set_attr(
                &query_in,
                "placeholder",
                r#"Search terms or "quoted phrases" (/)"#,
            );
            set_attr(&query_in, "aria-label", "Search terms");
            set_attr(&query_in, "spellcheck", "false");
            query_in.set_value(&state.search_form.query_input);
            append(&input_wrap, &query_in);
        }
        TermInputMode::LiteralChips => {
            let chips = el_class(doc, "div", "chips-list");
            for (idx, chip_text) in state.search_form.literal_chips.iter().enumerate() {
                append(
                    &chips,
                    &build_chip(doc, chip_text, false, "search-remove-chip", idx),
                );
            }
            append(&input_wrap, &chips);

            let draft = input(doc, "text", "search-query-input", "chip_draft");
            set_attr(&draft, "data-role", "search-query-input");
            set_attr(&draft, "data-action-input", "search-chip-draft");
            set_attr(&draft, "placeholder", "Add literal term chip...");
            set_attr(&draft, "aria-label", "Literal search term");
            set_attr(&draft, "spellcheck", "false");
            draft.set_value(&state.search_form.chip_draft);
            append(&input_wrap, &draft);

            append(
                &input_wrap,
                &button(doc, "btn-sm", "Add chip", "search-add-chip"),
            );
        }
    }
    input_wrap
}

fn build_chip(
    doc: &Document,
    text: &str,
    excluded: bool,
    remove_action: &str,
    index: usize,
) -> Element {
    let chip = el_class(
        doc,
        "span",
        if excluded {
            "chip chip-exclude"
        } else {
            "chip"
        },
    );
    append(&chip, &el_text(doc, "span", "", &escape(text, false)));
    let rm = button(doc, "chip-remove", "\u{00d7}", remove_action);
    set_attr(&rm, "data-index", &index.to_string());
    set_attr(&rm, "aria-label", &format!("Remove {text}"));
    append(&chip, &rm);
    chip
}

fn render_filters_panel(doc: &Document, state: &AppState) -> Element {
    let panel = el_class(doc, "div", "filters-panel");
    set_attr(&panel, "data-slot", "search-filters-panel");

    let not_group = el_class(doc, "div", "filter-group");
    append(
        &not_group,
        &el_text(doc, "span", "filter-group-label", "Not"),
    );
    for (idx, term) in state.search_form.exclude.iter().enumerate() {
        append(
            &not_group,
            &build_chip(doc, term, true, "search-remove-exclude", idx),
        );
    }
    let not_in = input(doc, "text", "filter-input-sm", "filter_exclude");
    set_attr(&not_in, "placeholder", "Exclude term...");
    set_attr(&not_in, "data-enter-action", "search-add-exclude");
    append(&not_group, &not_in);
    append(
        &not_group,
        &button(doc, "btn-sm", "+", "search-add-exclude"),
    );
    append(&panel, &not_group);

    let kinds_group = el_class(doc, "div", "filter-group");
    append(
        &kinds_group,
        &el_text(doc, "span", "filter-group-label", "Kinds"),
    );
    for &kind in Kind::VARIANTS {
        let active = state.search_form.kinds.contains(&kind);
        let btn = button(doc, "btn-sm", kind.name(), "search-toggle-kind");
        set_attr(&btn, "data-kind", kind.name());
        set_attr(&btn, "aria-pressed", if active { "true" } else { "false" });
        toggle_class(&btn, "is-active", active);
        append(&kinds_group, &btn);
    }
    append(&panel, &kinds_group);

    let time_group = el_class(doc, "div", "filter-group");
    append(
        &time_group,
        &el_text(doc, "span", "filter-group-label", "Time"),
    );
    for (label, value) in TIME_PRESETS {
        let active =
            state.search_form.since.trim() == value && state.search_form.until.trim().is_empty();
        let btn = button(doc, "btn-sm", label, "search-time-preset");
        set_attr(&btn, "data-since", value);
        toggle_class(&btn, "is-active", active && !value.is_empty());
        append(&time_group, &btn);
    }
    let since_in = input(doc, "text", "filter-input-sm", "since");
    set_attr(&since_in, "placeholder", "Since (7d / date)");
    set_attr(&since_in, "data-action-input", "search-since-input");
    since_in.set_value(&state.search_form.since);
    append(&time_group, &since_in);

    let until_in = input(doc, "text", "filter-input-sm", "until");
    set_attr(&until_in, "placeholder", "Until (date)");
    set_attr(&until_in, "data-action-input", "search-until-input");
    until_in.set_value(&state.search_form.until);
    append(&time_group, &until_in);
    append(&panel, &time_group);

    let tool_group = el_class(doc, "div", "filter-group");
    append(
        &tool_group,
        &el_text(doc, "span", "filter-group-label", "Tool"),
    );
    for (idx, tool) in state.search_form.tools.iter().enumerate() {
        append(
            &tool_group,
            &build_chip(doc, tool, false, "search-remove-tool", idx),
        );
    }
    let tool_in = input(doc, "text", "filter-input-sm", "filter_tool");
    set_attr(&tool_in, "placeholder", "Tool name...");
    set_attr(&tool_in, "data-enter-action", "search-add-tool");
    append(&tool_group, &tool_in);
    append(&tool_group, &button(doc, "btn-sm", "+", "search-add-tool"));
    append(&panel, &tool_group);

    append(&panel, &render_session_filter_group(doc, state));
    panel
}

fn render_session_filter_group(doc: &Document, state: &AppState) -> Element {
    let sess_group = el_class(doc, "div", "filter-group");
    append(
        &sess_group,
        &el_text(doc, "span", "filter-group-label", "Session"),
    );
    for (idx, s) in state.search_form.sessions.iter().enumerate() {
        append(
            &sess_group,
            &build_chip(doc, &format!("+{s}"), false, "search-remove-session", idx),
        );
    }
    for (idx, s) in state.search_form.exclude_sessions.iter().enumerate() {
        append(
            &sess_group,
            &build_chip(
                doc,
                &format!("-{s}"),
                true,
                "search-remove-exclude-session",
                idx,
            ),
        );
    }
    let sess_in = input(doc, "text", "filter-input-sm", "filter_session");
    set_attr(&sess_in, "placeholder", "Session hex...");
    set_attr(&sess_in, "data-enter-action", "search-add-session");
    append(&sess_group, &sess_in);
    append(
        &sess_group,
        &button(doc, "btn-sm", "+Include", "search-add-session"),
    );
    append(
        &sess_group,
        &button(doc, "btn-sm", "-Exclude", "search-add-exclude-session"),
    );
    sess_group
}

pub fn render_validation_into(
    doc: &Document,
    host: &Element,
    state: &AppState,
    now: JiffTimestamp,
) {
    clear_children(host);
    let has_any = !state.search_form.query_input.trim().is_empty()
        || !state.search_form.literal_chips.is_empty()
        || !state.search_form.chip_draft.is_empty()
        || state.search_form.active_filter_count() > 0;
    if !has_any {
        return;
    }
    if let Err(err) = state.search_form.validate(now, None) {
        let banner = el_text(doc, "div", "validation-banner", &err.to_string());
        set_attr(&banner, "role", "alert");
        set_attr(&banner, "data-validation-error", "true");
        append(host, &banner);
    }
}

pub fn render_hits_into(
    doc: &Document,
    pane: &Element,
    state: &AppState,
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(pane);

    if let Some(ambiguous) = &state.hits.ambiguous {
        append(
            pane,
            &render_ambiguous_picker(
                doc,
                ambiguous,
                AmbiguousTarget::Search,
                &state.prefs.timezone,
                time_fmt,
            ),
        );
    }

    if let Some(err) = &state.hits.error {
        append(
            pane,
            &render_error_banner(doc, err, "search-retry", Some("search-restart")),
        );
    }

    if state.hits.loading && state.hits.hits.is_empty() {
        append(pane, &el_text(doc, "div", "empty-state", "Searching..."));
        return;
    }

    if state.hits.hits.is_empty() {
        let msg = if state.hits.active_query.is_some() {
            "No matching hits."
        } else {
            "Enter search terms or filters to search this topic."
        };
        append(pane, &el_text(doc, "div", "empty-state", msg));
        return;
    }

    let list = el_class(doc, "div", "hits-list");
    set_attr(&list, "data-slot", "hits-list");
    for (idx, hit) in state.hits.hits.iter().enumerate() {
        let selected = state.hits.selected_index == Some(idx);
        append(
            &list,
            &build_hit_card(doc, idx, hit, selected, &state.prefs.timezone, time_fmt),
        );
    }
    append(pane, &list);

    let footer = el_class(doc, "div", "pane-footer");
    set_attr(&footer, "data-slot", "hits-footer");
    render_hits_footer_into(doc, &footer, state);
    append(pane, &footer);
}

pub fn append_hits_page(
    doc: &Document,
    pane: &Element,
    state: &AppState,
    prev_len: usize,
    time_fmt: &LocalTimeFormatter,
) {
    if let Ok(Some(list)) = pane.query_selector("[data-slot=\"hits-list\"]") {
        for (idx, hit) in state.hits.hits.iter().enumerate().skip(prev_len) {
            let selected = state.hits.selected_index == Some(idx);
            append(
                &list,
                &build_hit_card(doc, idx, hit, selected, &state.prefs.timezone, time_fmt),
            );
        }
    }
    if let Ok(Some(footer)) = pane.query_selector("[data-slot=\"hits-footer\"]") {
        render_hits_footer_into(doc, &footer, state);
    }
}

pub fn patch_selected_hit(pane: &Element, selected_index: Option<usize>) {
    let Ok(nodes) = pane.query_selector_all(".hit-card[data-hit-index]") else {
        return;
    };
    let target = selected_index.map(|i| i.to_string());
    for i in 0..nodes.length() {
        let Some(node) = nodes.item(i) else {
            continue;
        };
        let Ok(card) = node.dyn_into::<Element>() else {
            continue;
        };
        let is_selected = target.as_deref() == card.get_attribute("data-hit-index").as_deref();
        toggle_class(&card, "is-selected", is_selected);
        if is_selected {
            scroll_into_view_nearest(&card);
        }
    }
}

pub fn render_hits_footer_into(doc: &Document, footer: &Element, state: &AppState) {
    clear_children(footer);
    if state.hits.next_cursor.is_some() {
        let btn = button(
            doc,
            "btn-sm",
            if state.hits.loading_more {
                "Loading more..."
            } else {
                "Load more"
            },
            "search-load-more",
        );
        btn.set_disabled(state.hits.loading_more);
        append(footer, &btn);
    }
}

fn build_hit_card(
    doc: &Document,
    index: usize,
    hit: &Hit,
    selected: bool,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let card = el_class(
        doc,
        "article",
        if selected {
            "hit-card is-selected"
        } else {
            "hit-card"
        },
    );
    set_attr(&card, "data-action", "select-hit");
    set_attr(&card, "data-hit-index", &index.to_string());
    set_attr(&card, "tabindex", "0");

    let meta = el_class(doc, "div", "card-meta");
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
    append(&meta, &el_text(doc, "span", "mono", &hit.reference.0));
    if let Some(session) = &hit.session {
        append(&meta, &el_text(doc, "span", "mono muted", &session.0));
    }
    if hit.truncated {
        append(
            &meta,
            &el_text(doc, "span", "badge badge-warn", "(cut at ingest)"),
        );
    }
    append(&card, &meta);

    let snippet_el = el_class(doc, "p", "hit-snippet");
    render_snippet_into(doc, &snippet_el, &hit.snippet);
    append(&card, &snippet_el);

    if let Some(session) = &hit.session {
        let actions = el_class(doc, "div", "hit-actions");
        let inc = button(doc, "btn-sm btn-ghost", "+session", "hit-include-session");
        set_attr(&inc, "data-session-handle", &session.0);
        append(&actions, &inc);

        let exc = button(doc, "btn-sm btn-ghost", "-session", "hit-exclude-session");
        set_attr(&exc, "data-session-handle", &session.0);
        append(&actions, &exc);

        let open = button(doc, "btn-sm btn-ghost", "open session", "hit-open-session");
        set_attr(&open, "data-session-handle", &session.0);
        append(&actions, &open);

        append(&card, &actions);
    }

    card
}
