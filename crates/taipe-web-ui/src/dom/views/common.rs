use taipe_core::index::Kind;
use taipe_core::search::Snippet;
use web_sys::{Document, Element, HtmlElement};

use crate::dom::el::{append, button, clear_children, el, el_class, el_text, set_attr};
use crate::dom::time::LocalTimeFormatter;
use crate::format::{SnippetSegment, TimezoneMode, escape};
use crate::queue::{RetryReason, RetryStatus};
use crate::state::{AmbiguousState, AmbiguousTarget, ViewError, ViewErrorKind};

pub const ALL_KINDS: [Kind; 6] = [
    Kind::Prompt,
    Kind::Response,
    Kind::ToolCall,
    Kind::ToolOutput,
    Kind::Thinking,
    Kind::Other,
];

pub const TIME_PRESETS: [(&str, &str); 5] = [
    ("1h", "1h"),
    ("24h", "24h"),
    ("7d", "7d"),
    ("30d", "30d"),
    ("All", ""),
];

pub fn kind_badge(doc: &Document, kind: Kind) -> Element {
    let name = kind.name();
    el_text(doc, "span", &format!("badge badge-kind-{name}"), name)
}

pub fn timestamp_span(
    doc: &Document,
    ts_ms: i64,
    tz: TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let span = el_text(doc, "span", "mono muted", &time_fmt.format(tz, ts_ms));
    set_attr(&span, "data-ts-ms", &ts_ms.to_string());
    span
}

pub fn update_all_timestamps(root: &Element, tz: TimezoneMode, time_fmt: &LocalTimeFormatter) {
    let Ok(nodes) = root.query_selector_all("[data-ts-ms]") else {
        return;
    };
    for idx in 0..nodes.length() {
        let Some(node) = nodes.item(idx) else {
            continue;
        };
        let Ok(elem) = wasm_bindgen::JsCast::dyn_into::<Element>(node) else {
            continue;
        };
        if let Some(raw) = elem.get_attribute("data-ts-ms")
            && let Ok(ts_ms) = raw.parse::<i64>()
        {
            elem.set_text_content(Some(&time_fmt.format(tz, ts_ms)));
        }
    }
}

pub fn render_snippet_into(doc: &Document, container: &Element, snippet: &Snippet) {
    clear_children(container);
    let segments = SnippetSegment::split(&snippet.text, &snippet.matches);
    for seg in segments {
        let safe = escape(seg.text, true);
        if seg.matched {
            let mark = el(doc, "mark");
            mark.set_text_content(Some(&safe));
            append(container, &mark);
        } else {
            let text_node = doc.create_text_node(&safe);
            append(container, &text_node);
        }
    }
}

pub fn render_retry_banner(doc: &Document, host: &Element, retry: Option<RetryStatus>) {
    let Some(retry) = retry else {
        clear_children(host);
        return;
    };
    let tenths = retry.remaining_ms.div_ceil(100);
    let secs = tenths / 10;
    let frac = tenths % 10;
    let reason_label = match retry.reason {
        RetryReason::Busy => "Server busy",
        RetryReason::Unavailable => "Server temporarily unavailable",
    };
    let msg = format!("{reason_label} — retrying in {secs}.{frac}s");

    if let Ok(Some(existing_text)) = host.query_selector(".retry-banner-text") {
        existing_text.set_text_content(Some(&msg));
        return;
    }

    clear_children(host);
    let banner = el_class(doc, "div", "banner banner-warn");
    set_attr(&banner, "role", "status");
    set_attr(&banner, "data-retry-banner", "active");
    let text = el_text(doc, "span", "retry-banner-text", &msg);
    append(&banner, &text);

    let actions = el_class(doc, "div", "banner-actions");
    let cancel_btn = button(doc, "btn-sm", "Cancel", "cancel-retry");
    append(&actions, &cancel_btn);
    append(&banner, &actions);
    append(host, &banner);
}

pub fn render_error_banner(
    doc: &Document,
    err: &ViewError,
    retry_action: &str,
    restart_action: Option<&str>,
) -> Element {
    let severity = match err.kind {
        ViewErrorKind::Denied | ViewErrorKind::Invalid | ViewErrorKind::Connection => {
            "banner banner-danger"
        }
        ViewErrorKind::NotIndexed
        | ViewErrorKind::Stale
        | ViewErrorKind::Deadline
        | ViewErrorKind::Busy
        | ViewErrorKind::Unavailable
        | ViewErrorKind::Unsupported
        | ViewErrorKind::Cancelled
        | ViewErrorKind::Unknown => "banner banner-warn",
    };
    let banner = el_class(doc, "div", severity);
    set_attr(&banner, "role", "alert");
    set_attr(&banner, "data-error-kind", error_kind_slug(err.kind));

    let msg = el_text(doc, "span", "", &err.message);
    append(&banner, &msg);

    let actions = el_class(doc, "div", "banner-actions");
    if err.can_retry {
        let retry_btn = button(doc, "btn-sm", "Retry", retry_action);
        append(&actions, &retry_btn);
    }
    if err.can_restart_from_first_page
        && let Some(action) = restart_action
    {
        let restart_btn = button(doc, "btn-sm", "Start from page 1", action);
        append(&actions, &restart_btn);
    }
    if actions.child_element_count() > 0 {
        append(&banner, &actions);
    }
    banner
}

fn error_kind_slug(kind: ViewErrorKind) -> &'static str {
    match kind {
        ViewErrorKind::Denied => "denied",
        ViewErrorKind::NotIndexed => "not_indexed",
        ViewErrorKind::Stale => "stale",
        ViewErrorKind::Deadline => "deadline",
        ViewErrorKind::Busy => "busy",
        ViewErrorKind::Unavailable => "unavailable",
        ViewErrorKind::Invalid => "invalid",
        ViewErrorKind::Unsupported => "unsupported",
        ViewErrorKind::Connection => "connection",
        ViewErrorKind::Cancelled => "cancelled",
        ViewErrorKind::Unknown => "unknown",
    }
}

pub fn render_ambiguous_picker(
    doc: &Document,
    ambiguous: &AmbiguousState,
    target: AmbiguousTarget,
    tz: TimezoneMode,
    time_fmt: &LocalTimeFormatter,
) -> Element {
    let target_name = match target {
        AmbiguousTarget::Search => "search",
        AmbiguousTarget::Session => "session",
        AmbiguousTarget::Show => "show",
    };
    let picker = el_class(doc, "div", "ambiguous-picker");
    set_attr(&picker, "data-ambiguous-target", target_name);

    let heading = if ambiguous.given.is_empty() {
        "Prefix matches multiple items. Choose one:".to_owned()
    } else {
        format!(
            "Prefix `{}` matches multiple items. Choose one:",
            escape(&ambiguous.given, false)
        )
    };
    append(&picker, &el_text(doc, "p", "ambiguous-title", &heading));

    let list = el_class(doc, "div", "ambiguous-list");
    for (idx, candidate) in ambiguous.candidates.iter().enumerate() {
        let btn = el_class(doc, "button", "ambiguous-candidate");
        set_attr(&btn, "type", "button");
        set_attr(&btn, "data-action", "select-ambiguous");
        set_attr(&btn, "data-ambiguous-target", target_name);
        set_attr(&btn, "data-candidate-index", &idx.to_string());

        let meta = el_class(doc, "div", "card-meta");
        append(&meta, &el_text(doc, "span", "mono", &candidate.handle.0));
        append(&meta, &kind_badge(doc, candidate.kind));
        if let Some(tool) = &candidate.tool {
            append(
                &meta,
                &el_text(doc, "span", "badge badge-tool", &escape(tool, false)),
            );
        }
        if let Some(ts) = candidate.ts {
            append(&meta, &timestamp_span(doc, ts.0, tz, time_fmt));
        }
        if candidate.opens_cursor {
            append(
                &meta,
                &el_text(doc, "span", "badge badge-accent", "continues current page"),
            );
        }
        append(&btn, &meta);

        let snippet = el_text(
            doc,
            "div",
            "ambiguous-snippet",
            &escape(&candidate.text, true),
        );
        append(&btn, &snippet);
        append(&list, &btn);
    }
    append(&picker, &list);

    if ambiguous.more {
        append(
            &picker,
            &el_text(
                doc,
                "span",
                "muted",
                "More matches exist; type a longer prefix if yours is not listed.",
            ),
        );
    }
    picker
}

pub fn apply_split_width_cssom(split: &HtmlElement, ratio: f64, default_ratio: f64) {
    if (ratio - default_ratio).abs() < 1e-6 {
        let _ = split.style().remove_property("--split-width");
    } else {
        let pct = format!("{:.2}%", ratio * 100.0);
        let _ = split.style().set_property("--split-width", &pct);
    }
}
