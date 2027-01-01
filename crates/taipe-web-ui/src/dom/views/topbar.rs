use taipe_query_cli::HexTopicId;
use web_sys::{Document, Element};

use crate::dom::el::{
    append, button, clear_children, el_class, el_text, input, set_attr, submit_button, toggle_class,
};
use crate::dom::time::LocalTimeFormatter;
use crate::format::{TimezoneMode, escape, matches_timezone_filter};
use crate::route::{Route, RouteTopic};
use crate::state::{AppState, AuthState, ConnectionStatus, TopicsState};

pub struct TzPickerView<'a> {
    pub open: bool,
    pub filter: &'a str,
    pub error: Option<&'a str>,
    pub supported_zones: &'a [String],
    pub time_fmt: &'a LocalTimeFormatter,
    pub now_ms: i64,
}

pub fn render_top_bar(
    doc: &Document,
    state: &AppState,
    topic_menu_open: bool,
    tz_picker: &TzPickerView<'_>,
    jump_value: &str,
    jump_error: Option<&str>,
    manual_topic_error: Option<&str>,
) -> Element {
    let header = el_class(doc, "header", "top-bar");
    let brand = button(doc, "btn-ghost brand", "taipe", "go-home");
    set_attr(&brand, "title", "Go to clean search");
    append(&header, &brand);

    let topic_host = el_class(doc, "div", "topic-selector");
    set_attr(&topic_host, "data-slot", "topic-selector");
    render_topic_selector_into(doc, &topic_host, state, topic_menu_open, manual_topic_error);
    append(&header, &topic_host);

    let tabs = el_class(doc, "nav", "mode-tabs");
    set_attr(&tabs, "aria-label", "Primary views");
    let is_search = matches!(state.route, Route::Search(_) | Route::Show(_));
    let is_sessions = matches!(state.route, Route::Sessions(_) | Route::Session(_));

    let search_tab = button(doc, "", "Search", "tab-search");
    toggle_class(&search_tab, "is-active", is_search);
    set_attr(
        &search_tab,
        "aria-pressed",
        if is_search { "true" } else { "false" },
    );
    append(&tabs, &search_tab);

    let sessions_tab = button(doc, "", "Sessions", "tab-sessions");
    toggle_class(&sessions_tab, "is-active", is_sessions);
    set_attr(
        &sessions_tab,
        "aria-pressed",
        if is_sessions { "true" } else { "false" },
    );
    append(&tabs, &sessions_tab);
    append(&header, &tabs);

    let jump_form = el_class(doc, "form", "jump-form");
    set_attr(&jump_form, "data-action", "jump-submit");
    let jump_input = input(doc, "text", "jump-input", "jump");
    set_attr(&jump_input, "data-role", "jump-input");
    set_attr(
        &jump_input,
        "placeholder",
        "g: jump ref, session, or paste `taipe ...`",
    );
    set_attr(
        &jump_input,
        "aria-label",
        "Jump to ref or session, or paste taipe CLI command",
    );
    set_attr(&jump_input, "spellcheck", "false");
    jump_input.set_value(jump_value);
    append(&jump_form, &jump_input);
    let jump_err = el_text(doc, "span", "jump-error", jump_error.unwrap_or(""));
    set_attr(&jump_err, "data-slot", "jump-error");
    append(&jump_form, &jump_err);
    append(&header, &jump_form);

    append(&header, &el_class(doc, "div", "top-bar-spacer"));

    let controls = el_class(doc, "div", "top-bar-controls");
    let status = match state.auth {
        AuthState::Authenticated { status } => status,
        AuthState::Authenticating => ConnectionStatus::Connecting,
        AuthState::SignedOut { .. } => ConnectionStatus::Disconnected,
    };
    let conn = el_class(doc, "span", "conn-status");
    set_attr(&conn, "data-slot", "conn-status");
    set_attr(&conn, "data-conn-status", status.slug());
    append(&conn, &el_class(doc, "span", "conn-dot"));
    let conn_label = el_text(doc, "span", "conn-status-label", status.label());
    append(&conn, &conn_label);
    append(&controls, &conn);

    let tz_host = el_class(doc, "div", "tz-selector");
    set_attr(&tz_host, "data-slot", "tz-selector");
    render_tz_selector_into(doc, &tz_host, &state.prefs.timezone, tz_picker);
    append(&controls, &tz_host);

    let theme_btn = button(doc, "btn-sm", state.prefs.theme.label(), "cycle-theme");
    set_attr(&theme_btn, "data-slot", "theme-toggle");
    set_attr(&theme_btn, "title", "Cycle theme (System / Light / Dark)");
    append(&controls, &theme_btn);

    let help_btn = button(doc, "btn-sm", "?", "toggle-shortcuts");
    set_attr(&help_btn, "title", "Keyboard shortcuts (?)");
    set_attr(&help_btn, "aria-label", "Keyboard shortcuts");
    append(&controls, &help_btn);

    let disconnect_btn = button(doc, "btn-sm", "Disconnect", "disconnect");
    append(&controls, &disconnect_btn);

    append(&header, &controls);
    header
}

pub fn render_tz_selector_into(
    doc: &Document,
    host: &Element,
    tz: &TimezoneMode,
    picker: &TzPickerView<'_>,
) {
    clear_children(host);
    let short = picker.time_fmt.short_label(tz, picker.now_ms);
    let trigger = button(
        doc,
        "btn-sm tz-trigger",
        &format!("{short} \u{25be}"),
        "toggle-tz-menu",
    );
    set_attr(&trigger, "data-slot", "tz-toggle");
    set_attr(&trigger, "aria-haspopup", "listbox");
    set_attr(
        &trigger,
        "aria-expanded",
        if picker.open { "true" } else { "false" },
    );
    let title = match tz {
        TimezoneMode::Local => picker.time_fmt.local_zone_name().map_or_else(
            || "Display timezone: Local".to_owned(),
            |name| format!("Display timezone: Local ({name})"),
        ),
        TimezoneMode::Utc => "Display timezone: UTC".to_owned(),
        TimezoneMode::Named(zone) => format!("Display timezone: {zone}"),
    };
    set_attr(&trigger, "title", &title);
    append(host, &trigger);

    if picker.open {
        let menu = el_class(doc, "div", "tz-menu");
        set_attr(&menu, "role", "listbox");

        let form = el_class(doc, "form", "tz-filter-form");
        set_attr(&form, "data-action", "tz-filter-submit");
        let filter_in = input(doc, "text", "tz-filter-input", "tz_filter");
        set_attr(&filter_in, "data-role", "tz-filter-input");
        set_attr(&filter_in, "data-action-input", "tz-filter-input");
        set_attr(
            &filter_in,
            "placeholder",
            "Filter timezone (e.g. Tokyo, Berlin)...",
        );
        set_attr(&filter_in, "aria-label", "Filter timezones");
        set_attr(&filter_in, "spellcheck", "false");
        filter_in.set_value(picker.filter);
        append(&form, &filter_in);
        let err_el = el_text(doc, "span", "jump-error", picker.error.unwrap_or(""));
        set_attr(&err_el, "data-slot", "tz-error");
        append(&form, &err_el);
        append(&menu, &form);

        let options = el_class(doc, "div", "tz-options");
        set_attr(&options, "data-slot", "tz-options");
        render_tz_options_into(
            doc,
            &options,
            tz,
            picker.filter,
            picker.supported_zones,
            picker.time_fmt,
        );
        append(&menu, &options);
        append(host, &menu);
    }
}

pub fn render_tz_options_into(
    doc: &Document,
    host: &Element,
    selected: &TimezoneMode,
    filter: &str,
    supported_zones: &[String],
    time_fmt: &LocalTimeFormatter,
) {
    clear_children(host);
    let local_name = time_fmt.local_zone_name().unwrap_or_default();
    let mut count = 0usize;

    if matches_timezone_filter("Local", &local_name, filter) {
        append(
            host,
            &build_tz_option(
                doc,
                "local",
                "Local",
                &local_name,
                *selected == TimezoneMode::Local,
            ),
        );
        count += 1;
    }

    if matches_timezone_filter("UTC", "+00:00", filter) {
        append(
            host,
            &build_tz_option(doc, "utc", "UTC", "+00:00", *selected == TimezoneMode::Utc),
        );
        count += 1;
    }

    for zone in supported_zones {
        if zone.eq_ignore_ascii_case("UTC") {
            continue;
        }
        if !matches_timezone_filter(zone, "", filter) {
            continue;
        }
        let is_selected = matches!(selected, TimezoneMode::Named(active) if active == zone);
        append(host, &build_tz_option(doc, zone, zone, "", is_selected));
        count += 1;
    }

    if count == 0 {
        append(
            host,
            &el_text(
                doc,
                "div",
                "muted tz-empty",
                "No matching timezones. Press Enter to try an IANA name.",
            ),
        );
    }
}

fn build_tz_option(
    doc: &Document,
    value: &str,
    label: &str,
    detail: &str,
    is_selected: bool,
) -> Element {
    let opt = el_class(doc, "button", "topic-option");
    set_attr(&opt, "type", "button");
    set_attr(&opt, "role", "option");
    set_attr(&opt, "data-action", "select-tz");
    set_attr(&opt, "data-tz", value);
    toggle_class(&opt, "is-selected", is_selected);
    append(&opt, &el_text(doc, "span", "topic-option-name", label));
    if !detail.is_empty() {
        append(&opt, &el_text(doc, "span", "topic-option-caps", detail));
    }
    opt
}

pub fn update_connection_status_in(root: &Element, status: ConnectionStatus) {
    let Ok(Some(conn)) = root.query_selector("[data-slot=\"conn-status\"]") else {
        return;
    };
    set_attr(&conn, "data-conn-status", status.slug());
    if let Ok(Some(label)) = conn.query_selector(".conn-status-label") {
        label.set_text_content(Some(status.label()));
    }
}

pub fn render_topic_selector_into(
    doc: &Document,
    host: &Element,
    state: &AppState,
    menu_open: bool,
    manual_error: Option<&str>,
) {
    clear_children(host);
    if state.topics.list_denied {
        let default_btn = button(doc, "btn-sm", "Default", "select-topic-default");
        toggle_class(
            &default_btn,
            "is-active",
            state.topics.selected == RouteTopic::Default,
        );
        append(host, &default_btn);

        let form = el_class(doc, "form", "manual-topic-form");
        set_attr(&form, "data-action", "manual-topic-submit");
        let inp = input(doc, "text", "manual-topic-input", "manual_topic");
        set_attr(&inp, "placeholder", "32-hex topic id or default");
        set_attr(&inp, "aria-label", "Manual topic ID");
        set_attr(&inp, "spellcheck", "false");
        inp.set_value(&state.topics.manual_topic_input);
        append(&form, &inp);
        append(&form, &submit_button(doc, "btn-sm", "Go"));
        append(host, &form);

        if let Some(err) = manual_error {
            append(host, &el_text(doc, "span", "jump-error", err));
        }
        return;
    }

    let current_label = current_topic_trigger_label(&state.topics);
    let trigger = button(
        doc,
        "topic-trigger",
        &format!("{current_label} \u{25be}"),
        "toggle-topic-menu",
    );
    set_attr(&trigger, "aria-haspopup", "listbox");
    set_attr(
        &trigger,
        "aria-expanded",
        if menu_open { "true" } else { "false" },
    );
    append(host, &trigger);

    if let Some(err) = &state.topics.error {
        let retry = button(doc, "btn-sm", "Retry topics", "retry-topics");
        set_attr(&retry, "title", &err.message);
        append(host, &retry);
    }

    if menu_open {
        append(host, &render_topic_menu(doc, state));
    }
}

fn render_topic_menu(doc: &Document, state: &AppState) -> Element {
    let menu = el_class(doc, "div", "topic-menu");
    set_attr(&menu, "role", "listbox");

    for topic in &state.topics.topics {
        let hex_id = HexTopicId(topic.id).to_string();
        let is_selected = state.topics.selected == RouteTopic::Id(HexTopicId(topic.id));
        let opt = el_class(doc, "button", "topic-option");
        set_attr(&opt, "type", "button");
        set_attr(&opt, "role", "option");
        set_attr(&opt, "data-action", "select-topic-item");
        set_attr(&opt, "data-topic-id", &hex_id);
        toggle_class(&opt, "is-selected", is_selected);

        let raw_label = TopicsState::topic_label(topic);
        let label = escape(&raw_label, false);
        append(&opt, &el_text(doc, "span", "topic-option-name", &label));
        append(
            &opt,
            &el_text(
                doc,
                "span",
                "topic-option-caps",
                TopicsState::capability_summary(topic),
            ),
        );
        append(&menu, &opt);
    }

    if state.topics.topics.is_empty() && !state.topics.loading {
        append(&menu, &el_text(doc, "div", "muted", "No topics returned."));
    }

    if state.topics.more {
        let more_btn = button(
            doc,
            "btn-sm",
            if state.topics.loading {
                "Loading..."
            } else {
                "Load more topics"
            },
            "topics-load-more",
        );
        more_btn.set_disabled(state.topics.loading);
        append(&menu, &more_btn);
    }

    let default_opt = el_class(doc, "button", "topic-option");
    set_attr(&default_opt, "type", "button");
    set_attr(&default_opt, "role", "option");
    set_attr(&default_opt, "data-action", "select-topic-default");
    toggle_class(
        &default_opt,
        "is-selected",
        state.topics.selected == RouteTopic::Default,
    );
    append(
        &default_opt,
        &el_text(doc, "span", "topic-option-name", "default"),
    );
    append(
        &default_opt,
        &el_text(doc, "span", "topic-option-caps", "single allowed topic"),
    );
    append(&menu, &default_opt);
    menu
}

fn current_topic_trigger_label(topics: &TopicsState) -> String {
    match topics.selected {
        RouteTopic::Default => {
            if topics.loading {
                "Loading topics...".to_owned()
            } else {
                "default".to_owned()
            }
        }
        RouteTopic::Id(id) => {
            if let Some(found) = topics.topics.iter().find(|t| t.id == id.0) {
                escape(&TopicsState::topic_label(found), false).into_owned()
            } else {
                let hex = id.to_string();
                hex[..hex.len().min(12)].to_owned()
            }
        }
    }
}

pub fn render_shortcuts_modal(doc: &Document, open: bool) -> Element {
    let backdrop = el_class(doc, "div", "modal-backdrop");
    set_attr(&backdrop, "data-slot", "shortcuts-modal");
    set_attr(&backdrop, "data-action", "close-shortcuts");
    if !open {
        set_attr(&backdrop, "hidden", "");
    }

    let dialog = el_class(doc, "dialog", "shortcuts-modal");
    set_attr(&dialog, "role", "dialog");
    set_attr(&dialog, "aria-modal", "true");
    set_attr(&dialog, "aria-label", "Keyboard shortcuts");
    set_attr(&dialog, "data-stop-backdrop", "true");
    if open {
        set_attr(&dialog, "open", "");
    }

    let header = el_class(doc, "div", "shortcuts-header");
    append(
        &header,
        &el_text(doc, "h2", "shortcuts-title", "Keyboard shortcuts"),
    );
    let close_btn = button(doc, "btn-sm", "Close", "close-shortcuts");
    append(&header, &close_btn);
    append(&dialog, &header);

    let table = el_class(doc, "table", "shortcuts-table");
    let tbody = el_class(doc, "tbody", "");
    let rows = [
        ("/", "Focus search (or search in session from reader)"),
        ("g", "Focus Jump / Paste CLI box"),
        ("f", "Toggle search filters"),
        ("1 / 2", "Switch between Search and Sessions"),
        ("h / l", "Focus left list / right reader pane"),
        ("j / k", "Select next / previous item in active pane"),
        ("G", "Jump to last item in active pane"),
        ("Enter / Space", "Expand / collapse focused card"),
        ("[ / ]", "Load 10 earlier / later entries in Show"),
        ("c", "Copy current view as taipe CLI command"),
        ("?", "Toggle this shortcuts modal"),
        ("Esc", "Close modal or blur active input"),
    ];
    for (keys, desc) in rows {
        let tr = el_class(doc, "tr", "");
        let td_key = el_class(doc, "td", "");
        append(&td_key, &el_text(doc, "kbd", "", keys));
        let td_desc = el_text(doc, "td", "", desc);
        append(&tr, &td_key);
        append(&tr, &td_desc);
        append(&tbody, &tr);
    }
    append(&table, &tbody);
    append(&dialog, &table);
    append(&backdrop, &dialog);
    backdrop
}
