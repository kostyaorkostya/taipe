use wasm_bindgen::JsCast;
use web_sys::{Document, Element, HtmlButtonElement};

use crate::dom::el::{
    append, button, clear_children, el_class, el_text, scroll_into_view_nearest, set_attr,
    toggle_class,
};
use crate::dom::time::LocalTimeFormatter;
use crate::dom::views::common::{
    kind_badge, render_ambiguous_picker, render_error_banner, timestamp_span,
};
use crate::format::{TimezoneMode, escape};
use crate::state::{AmbiguousTarget, ShowDocState, ShowEntryState, ShowState};

pub fn render_show_into(
    doc: &Document,
    container: &Element,
    show: Option<&ShowState>,
    in_split: bool,
    show_focus: bool,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(container);
    let Some(show) = show else {
        append(
            container,
            &el_text(
                doc,
                "div",
                "empty-state",
                "Select a hit to inspect its entry.",
            ),
        );
        return;
    };

    let header = el_class(doc, "div", "reader-header");
    let title_row = el_class(doc, "div", "reader-title-row");
    append(
        &title_row,
        &el_text(
            doc,
            "span",
            "mono",
            &format!("Entry {}", show.requested_ref),
        ),
    );
    append(&header, &title_row);

    let actions = el_class(doc, "div", "reader-actions");
    if in_split {
        append(
            &actions,
            &button(doc, "btn-sm", "Full view", "show-open-full"),
        );
    }
    append(
        &actions,
        &button(doc, "btn-sm", "Copy CLI", "show-copy-cli"),
    );
    append(
        &actions,
        &button(doc, "btn-sm", "Copy link", "show-copy-link"),
    );
    append(
        &actions,
        &button(doc, "btn-sm", "Copy ref", "show-copy-ref"),
    );
    append(&header, &actions);
    append(container, &header);

    if let Some(ambiguous) = &show.ambiguous {
        append(
            container,
            &render_ambiguous_picker(doc, ambiguous, AmbiguousTarget::Show, tz, time_fmt),
        );
    }

    if let Some(err) = &show.error {
        append(
            container,
            &render_error_banner(doc, err, "show-retry", None),
        );
    }

    if show.loading && show.entries.is_empty() {
        append(
            container,
            &el_text(doc, "div", "empty-state", "Loading entry..."),
        );
        return;
    }

    let earlier_host = el_class(doc, "div", "pane-footer");
    set_attr(&earlier_host, "data-slot", "show-earlier-host");
    render_context_button_into(
        doc,
        &earlier_host,
        true,
        show.more_before,
        show.loading_earlier,
    );
    append(container, &earlier_host);

    let entries_host = el_class(doc, "div", "show-entries");
    set_attr(&entries_host, "data-slot", "show-entries");
    let focused = show_focus
        .then_some(show.focused_doc.as_ref())
        .flatten()
        .map(|(r, idx)| (r.as_str(), *idx));
    for entry in &show.entries {
        append(
            &entries_host,
            &build_entry_element(doc, entry, focused, tz, time_fmt),
        );
    }
    append(container, &entries_host);

    let later_host = el_class(doc, "div", "pane-footer");
    set_attr(&later_host, "data-slot", "show-later-host");
    render_context_button_into(doc, &later_host, false, show.more_after, show.loading_later);
    append(container, &later_host);
}

pub fn render_context_button_into(
    doc: &Document,
    host: &Element,
    earlier: bool,
    visible: bool,
    loading: bool,
) {
    clear_children(host);
    if !visible {
        set_attr(host, "hidden", "");
        return;
    }
    let _ = host.remove_attribute("hidden");
    let (label, action) = if earlier {
        (
            if loading {
                "Loading earlier..."
            } else {
                "\u{2191} Load 10 earlier"
            },
            "show-load-earlier",
        )
    } else {
        (
            if loading {
                "Loading later..."
            } else {
                "\u{2193} Load 10 later"
            },
            "show-load-later",
        )
    };
    let btn = button(doc, "btn-sm", label, action);
    btn.set_disabled(loading);
    append(host, &btn);
}

pub fn build_entry_element(
    doc: &Document,
    entry: &ShowEntryState,
    focused: Option<(&str, u32)>,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let wrap = el_class(
        doc,
        "article",
        if entry.named {
            "show-entry is-named"
        } else {
            "show-entry"
        },
    );
    set_attr(&wrap, "data-entry-ref", &entry.reference);

    let header = el_class(doc, "div", "show-entry-header");
    let left = el_class(doc, "div", "card-meta");
    set_attr(&left, "data-slot", "entry-badges");
    let ref_label = el_text(doc, "span", "mono", &entry.reference);
    set_attr(&ref_label, "data-slot", "entry-ref-label");
    append(&left, &ref_label);
    if entry.named {
        append(&left, &el_text(doc, "span", "badge badge-accent", "named"));
    }
    if entry.redacted {
        append(&left, &el_text(doc, "span", "badge badge-warn", "redacted"));
    }
    append(&header, &left);

    let copy_ref = button(doc, "btn-sm btn-ghost", "Copy ref", "entry-copy-ref");
    set_attr(&copy_ref, "data-entry-ref", &entry.reference);
    append(&header, &copy_ref);
    append(&wrap, &header);

    let docs_el = el_class(doc, "div", "entry-docs");
    for doc_state in &entry.docs {
        let is_focused = focused.is_some_and(|(r, idx)| {
            entry.reference.eq_ignore_ascii_case(r) && doc_state.doc_index == idx
        });
        append(
            &docs_el,
            &build_doc_card(doc, &entry.reference, doc_state, is_focused, tz, time_fmt),
        );
    }
    append(&wrap, &docs_el);

    let footer = el_class(doc, "div", "entry-footer");
    render_entry_footer_into(doc, &footer, entry);
    append(&wrap, &footer);

    wrap
}

pub fn build_doc_card(
    doc: &Document,
    entry_ref: &str,
    doc_state: &ShowDocState,
    focused: bool,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let class = match (doc_state.collapsed, focused) {
        (true, true) => "doc-card is-collapsed is-focused",
        (true, false) => "doc-card is-collapsed",
        (false, true) => "doc-card is-focused",
        (false, false) => "doc-card",
    };
    let card = el_class(doc, "section", class);
    set_attr(&card, "data-entry-ref", entry_ref);
    set_attr(&card, "data-doc-index", &doc_state.doc_index.to_string());

    let doc_idx = doc_state.doc_index.to_string();
    let header = el_class(doc, "div", "doc-card-header");
    set_attr(&header, "data-action", "show-toggle-collapse");
    set_attr(&header, "data-entry-ref", entry_ref);
    set_attr(&header, "data-doc-index", &doc_idx);

    let meta = el_class(doc, "div", "card-meta");
    let collapse_btn = button(
        doc,
        "btn-sm btn-ghost disclosure-btn",
        if doc_state.collapsed {
            "\u{25b8}"
        } else {
            "\u{25be}"
        },
        "show-toggle-collapse",
    );
    set_attr(&collapse_btn, "data-entry-ref", entry_ref);
    set_attr(&collapse_btn, "data-doc-index", &doc_idx);
    set_attr(
        &collapse_btn,
        "aria-expanded",
        if doc_state.collapsed { "false" } else { "true" },
    );
    set_attr(
        &collapse_btn,
        "aria-label",
        if doc_state.collapsed {
            "Expand doc"
        } else {
            "Collapse doc"
        },
    );
    append(&meta, &collapse_btn);
    append(&meta, &kind_badge(doc, doc_state.kind));
    if let Some(tool) = &doc_state.tool {
        append(
            &meta,
            &el_text(doc, "span", "badge badge-tool", &escape(tool, false)),
        );
    }
    if let Some(session) = &doc_state.session {
        let sess_btn = button(doc, "btn-sm btn-ghost mono", session, "open-session");
        set_attr(&sess_btn, "data-session-handle", session);
        append(&meta, &sess_btn);
    }
    if let Some(ts) = doc_state.ts {
        append(&meta, &timestamp_span(doc, ts.0, tz, time_fmt));
    }

    let size_span = el_text(doc, "span", "mono muted", &doc_state.format_bytes());
    set_attr(&size_span, "data-slot", "doc-bytes");
    append(&meta, &size_span);

    let cut_badge = el_text(doc, "span", "badge badge-warn", "(cut at ingest)");
    set_attr(&cut_badge, "data-slot", "cut-badge");
    if !doc_state.cut_at_ingest {
        set_attr(&cut_badge, "hidden", "");
    }
    append(&meta, &cut_badge);
    append(&header, &meta);

    append(&header, &build_doc_controls(doc, entry_ref, doc_state));
    append(&card, &header);

    let body = el_class(
        doc,
        "pre",
        if doc_state.wrap {
            "doc-body"
        } else {
            "doc-body is-nowrap"
        },
    );
    let rendered = doc_state.rendered_text();
    body.set_text_content(Some(&escape(&rendered.text, true)));
    append(&card, &body);

    card
}

fn build_doc_controls(doc: &Document, entry_ref: &str, doc_state: &ShowDocState) -> Element {
    let controls = el_class(doc, "div", "doc-controls");
    let doc_idx = doc_state.doc_index.to_string();

    let pretty_btn = button(
        doc,
        "btn-sm",
        if doc_state.pretty_json {
            "Raw"
        } else {
            "Pretty"
        },
        "show-toggle-pretty",
    );
    set_attr(&pretty_btn, "data-entry-ref", entry_ref);
    set_attr(&pretty_btn, "data-doc-index", &doc_idx);
    set_attr(
        &pretty_btn,
        "aria-pressed",
        if doc_state.pretty_json {
            "true"
        } else {
            "false"
        },
    );
    if !doc_state.can_pretty_print() {
        set_attr(&pretty_btn, "hidden", "");
    }
    append(&controls, &pretty_btn);

    let wrap_btn = button(
        doc,
        "btn-sm",
        if doc_state.wrap { "No wrap" } else { "Wrap" },
        "show-toggle-wrap",
    );
    set_attr(&wrap_btn, "data-entry-ref", entry_ref);
    set_attr(&wrap_btn, "data-doc-index", &doc_idx);
    set_attr(
        &wrap_btn,
        "aria-pressed",
        if doc_state.wrap { "true" } else { "false" },
    );
    append(&controls, &wrap_btn);

    let copy_btn = button(doc, "btn-sm", "Copy text", "show-copy-text");
    set_attr(&copy_btn, "data-entry-ref", entry_ref);
    set_attr(&copy_btn, "data-doc-index", &doc_idx);
    append(&controls, &copy_btn);
    controls
}

fn render_entry_footer_into(doc: &Document, footer: &Element, entry: &ShowEntryState) {
    clear_children(footer);
    if entry.has_more_text() {
        let more_btn = button(
            doc,
            "btn-sm",
            if entry.loading_more {
                "Loading..."
            } else {
                "Load next 32 KiB"
            },
            "show-load-more",
        );
        set_attr(&more_btn, "data-entry-ref", &entry.reference);
        more_btn.set_disabled(entry.loading_more);
        append(footer, &more_btn);
    }
    if let Some(err) = &entry.load_more_error {
        append(footer, &el_text(doc, "span", "jump-error", err));
    }
}

fn find_entry_element(container: &Element, entry_ref: &str) -> Option<Element> {
    let list = container
        .query_selector_all(".show-entry[data-entry-ref]")
        .ok()?;
    for i in 0..list.length() {
        let node = list.item(i)?;
        let elem = node.dyn_into::<Element>().ok()?;
        if elem
            .get_attribute("data-entry-ref")
            .is_some_and(|r| r.eq_ignore_ascii_case(entry_ref))
        {
            return Some(elem);
        }
    }
    None
}

fn find_doc_card(container: &Element, entry_ref: &str, doc_index: u32) -> Option<Element> {
    let entry_el = find_entry_element(container, entry_ref)?;
    let target = doc_index.to_string();
    let list = entry_el
        .query_selector_all(".doc-card[data-doc-index]")
        .ok()?;
    for i in 0..list.length() {
        let node = list.item(i)?;
        let elem = node.dyn_into::<Element>().ok()?;
        if elem.get_attribute("data-doc-index").as_deref() == Some(target.as_str()) {
            return Some(elem);
        }
    }
    None
}

pub fn patch_focused_show_doc(container: &Element, focused: Option<(&str, u32)>) {
    let Ok(nodes) = container.query_selector_all(".doc-card[data-entry-ref][data-doc-index]")
    else {
        return;
    };
    let target_idx = focused.map(|(_, idx)| idx.to_string());
    for i in 0..nodes.length() {
        let Some(node) = nodes.item(i) else {
            continue;
        };
        let Ok(card) = node.dyn_into::<Element>() else {
            continue;
        };
        let is_focused = focused.is_some_and(|(target_ref, _)| {
            card.get_attribute("data-entry-ref")
                .is_some_and(|r| r.eq_ignore_ascii_case(target_ref))
                && card.get_attribute("data-doc-index").as_deref() == target_idx.as_deref()
        });
        toggle_class(&card, "is-focused", is_focused);
        if is_focused {
            scroll_into_view_nearest(&card);
        }
    }
}

pub fn patch_doc_collapse(container: &Element, entry_ref: &str, doc_index: u32, collapsed: bool) {
    let Some(card) = find_doc_card(container, entry_ref, doc_index) else {
        return;
    };
    toggle_class(&card, "is-collapsed", collapsed);
    if let Ok(Some(btn)) = card.query_selector("button[data-action=\"show-toggle-collapse\"]") {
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
                "Expand doc"
            } else {
                "Collapse doc"
            },
        );
    }
}

pub fn patch_doc_pretty(
    container: &Element,
    entry_ref: &str,
    doc_index: u32,
    doc_state: &ShowDocState,
) {
    let Some(card) = find_doc_card(container, entry_ref, doc_index) else {
        return;
    };
    if let Ok(Some(body)) = card.query_selector(".doc-body") {
        let rendered = doc_state.rendered_text();
        body.set_text_content(Some(&escape(&rendered.text, true)));
    }
    if let Ok(Some(btn)) = card.query_selector("[data-action=\"show-toggle-pretty\"]") {
        btn.set_text_content(Some(if doc_state.pretty_json {
            "Raw"
        } else {
            "Pretty"
        }));
        set_attr(
            &btn,
            "aria-pressed",
            if doc_state.pretty_json {
                "true"
            } else {
                "false"
            },
        );
    }
}

pub fn patch_doc_wrap(container: &Element, entry_ref: &str, doc_index: u32, wrap: bool) {
    let Some(card) = find_doc_card(container, entry_ref, doc_index) else {
        return;
    };
    if let Ok(Some(body)) = card.query_selector(".doc-body") {
        toggle_class(&body, "is-nowrap", !wrap);
    }
    if let Ok(Some(btn)) = card.query_selector("[data-action=\"show-toggle-wrap\"]") {
        btn.set_text_content(Some(if wrap { "No wrap" } else { "Wrap" }));
        set_attr(&btn, "aria-pressed", if wrap { "true" } else { "false" });
    }
}

pub fn patch_entry_loading_more(container: &Element, entry_ref: &str, loading: bool) {
    let Some(entry_el) = find_entry_element(container, entry_ref) else {
        return;
    };
    if let Ok(Some(btn_el)) = entry_el.query_selector("[data-action=\"show-load-more\"]") {
        btn_el.set_text_content(Some(if loading {
            "Loading..."
        } else {
            "Load next 32 KiB"
        }));
        if let Ok(btn) = btn_el.dyn_into::<HtmlButtonElement>() {
            btn.set_disabled(loading);
        }
    }
}

pub fn patch_entry_continuation(
    doc: &Document,
    container: &Element,
    previous_ref: &str,
    entry: &ShowEntryState,
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) {
    let Some(entry_el) = find_entry_element(container, previous_ref)
        .or_else(|| find_entry_element(container, &entry.reference))
    else {
        return;
    };
    set_attr(&entry_el, "data-entry-ref", &entry.reference);
    if let Ok(Some(label)) = entry_el.query_selector("[data-slot=\"entry-ref-label\"]") {
        label.set_text_content(Some(&entry.reference));
    }
    if let Ok(nodes) = entry_el.query_selector_all("[data-entry-ref]") {
        for idx in 0..nodes.length() {
            if let Some(node) = nodes.item(idx)
                && let Ok(elem) = node.dyn_into::<Element>()
            {
                set_attr(&elem, "data-entry-ref", &entry.reference);
            }
        }
    }
    if entry.redacted
        && let Ok(Some(badges)) = entry_el.query_selector("[data-slot=\"entry-badges\"]")
        && badges
            .query_selector(".badge-warn")
            .ok()
            .flatten()
            .is_none()
    {
        append(
            &badges,
            &el_text(doc, "span", "badge badge-warn", "redacted"),
        );
    }

    if let Ok(Some(docs_el)) = entry_el.query_selector(".entry-docs") {
        for doc_state in &entry.docs {
            if let Some(card) = find_doc_card(container, &entry.reference, doc_state.doc_index) {
                set_attr(&card, "data-entry-ref", &entry.reference);
                if let Ok(Some(body)) = card.query_selector(".doc-body") {
                    let rendered = doc_state.rendered_text();
                    body.set_text_content(Some(&escape(&rendered.text, true)));
                }
                if let Ok(Some(size)) = card.query_selector("[data-slot=\"doc-bytes\"]") {
                    size.set_text_content(Some(&doc_state.format_bytes()));
                }
                if let Ok(Some(cut)) = card.query_selector("[data-slot=\"cut-badge\"]") {
                    if doc_state.cut_at_ingest {
                        let _ = cut.remove_attribute("hidden");
                    } else {
                        set_attr(&cut, "hidden", "");
                    }
                }
                if let Ok(Some(pretty_btn)) =
                    card.query_selector("[data-action=\"show-toggle-pretty\"]")
                {
                    if doc_state.can_pretty_print() {
                        let _ = pretty_btn.remove_attribute("hidden");
                    } else {
                        set_attr(&pretty_btn, "hidden", "");
                    }
                    pretty_btn.set_text_content(Some(if doc_state.pretty_json {
                        "Raw"
                    } else {
                        "Pretty"
                    }));
                    set_attr(
                        &pretty_btn,
                        "aria-pressed",
                        if doc_state.pretty_json {
                            "true"
                        } else {
                            "false"
                        },
                    );
                }
            } else {
                append(
                    &docs_el,
                    &build_doc_card(doc, &entry.reference, doc_state, false, tz, time_fmt),
                );
            }
        }
    }

    if let Ok(Some(footer)) = entry_el.query_selector(".entry-footer") {
        render_entry_footer_into(doc, &footer, entry);
    }
}

pub fn patch_earlier_entries(
    doc: &Document,
    container: &Element,
    show: &ShowState,
    existing_refs: &[String],
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) {
    let old_scroll_height = container.scroll_height();
    let old_scroll_top = container.scroll_top();

    if let Ok(Some(entries_host)) = container.query_selector("[data-slot=\"show-entries\"]") {
        let first_existing = entries_host.first_child();
        for entry in &show.entries {
            if existing_refs
                .iter()
                .any(|r| r.eq_ignore_ascii_case(&entry.reference))
            {
                break;
            }
            let node = build_entry_element(doc, entry, None, tz, time_fmt);
            let _ = entries_host.insert_before(&node, first_existing.as_ref());
        }
    }

    if let Ok(Some(earlier_host)) = container.query_selector("[data-slot=\"show-earlier-host\"]") {
        render_context_button_into(
            doc,
            &earlier_host,
            true,
            show.more_before,
            show.loading_earlier,
        );
    }

    let delta = container.scroll_height() - old_scroll_height;
    if delta > 0 && old_scroll_top > 0 {
        container.set_scroll_top(old_scroll_top + delta);
    }
}

pub fn patch_later_entries(
    doc: &Document,
    container: &Element,
    show: &ShowState,
    existing_refs: &[String],
    tz: &TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) {
    if let Ok(Some(entries_host)) = container.query_selector("[data-slot=\"show-entries\"]") {
        for entry in &show.entries {
            if existing_refs
                .iter()
                .any(|r| r.eq_ignore_ascii_case(&entry.reference))
            {
                continue;
            }
            append(
                &entries_host,
                &build_entry_element(doc, entry, None, tz, time_fmt),
            );
        }
    }

    if let Ok(Some(later_host)) = container.query_selector("[data-slot=\"show-later-host\"]") {
        render_context_button_into(doc, &later_host, false, show.more_after, show.loading_later);
    }
}

pub fn patch_context_loading(doc: &Document, container: &Element, show: &ShowState) {
    if let Ok(Some(earlier_host)) = container.query_selector("[data-slot=\"show-earlier-host\"]") {
        render_context_button_into(
            doc,
            &earlier_host,
            true,
            show.more_before,
            show.loading_earlier,
        );
    }
    if let Ok(Some(later_host)) = container.query_selector("[data-slot=\"show-later-host\"]") {
        render_context_button_into(doc, &later_host, false, show.more_after, show.loading_later);
    }
}
