use taipe_query_cli::HexTopicId;
use web_sys::{Document, Element};

use crate::dom::el::{
    append, button, clear_children, el_class, el_text, input, set_attr, submit_button, toggle_class,
};
use crate::format::escape;
use crate::route::{Route, RouteTopic};
use crate::state::{AppState, AuthState, ConnectionStatus, TopicsState};

pub fn render_top_bar(
    doc: &Document,
    state: &AppState,
    topic_menu_open: bool,
    jump_value: &str,
    jump_error: Option<&str>,
    manual_topic_error: Option<&str>,
) -> Element {
    let header = el_class(doc, "header", "top-bar");
    append(&header, &el_text(doc, "span", "brand", "taipe"));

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
    set_attr(&conn, "data-conn-status", conn_status_slug(status));
    append(&conn, &el_class(doc, "span", "conn-dot"));
    let conn_label = el_text(doc, "span", "conn-status-label", status.label());
    append(&conn, &conn_label);
    append(&controls, &conn);

    let tz_btn = button(
        doc,
        "btn-sm",
        state.prefs.timezone.label(),
        "toggle-timezone",
    );
    set_attr(&tz_btn, "data-slot", "tz-toggle");
    set_attr(&tz_btn, "title", "Toggle Local / UTC timestamps");
    append(&controls, &tz_btn);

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

pub fn update_connection_status_in(root: &Element, status: ConnectionStatus) {
    let Ok(Some(conn)) = root.query_selector("[data-slot=\"conn-status\"]") else {
        return;
    };
    set_attr(&conn, "data-conn-status", conn_status_slug(status));
    if let Ok(Some(label)) = conn.query_selector(".conn-status-label") {
        label.set_text_content(Some(status.label()));
    }
}

fn conn_status_slug(status: ConnectionStatus) -> &'static str {
    match status {
        ConnectionStatus::Ready => "ready",
        ConnectionStatus::Connecting => "connecting",
        ConnectionStatus::Retrying => "retrying",
        ConnectionStatus::Disconnected => "disconnected",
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
        ("/", "Focus search input"),
        ("g", "Focus Jump / Paste CLI box"),
        ("f", "Toggle search filters"),
        ("1 / 2", "Switch between Search and Sessions"),
        ("j / k", "Select next / previous search hit"),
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
