use std::rc::Rc;

use taipe_core::index::Kind;
use taipe_core::search::Order;
use taipe_query_cli::HexTopicId;
use wasm_bindgen::JsCast;
use web_sys::{
    Element, Event, HtmlElement, HtmlFormElement, HtmlInputElement, HtmlSelectElement,
    KeyboardEvent, PointerEvent, WheelEvent,
};
use zeroize::Zeroizing;

use crate::credential::WebCredential;
use crate::dom::el::{
    CallbackTimerGuard, closest_with_attr, has_selection_inside, is_editable_target,
    is_interactive_focus_target, set_attr, toggle_class,
};
use crate::dom::views::common::apply_split_width_cssom;
use crate::dom::views::search::{patch_selected_hit, render_hits_footer_into};
use crate::dom::views::sessions::{
    patch_focused_session_entry, patch_selected_session, patch_session_entry_collapse,
    patch_session_entry_inline, render_session_reader_footer_into, render_session_reader_into,
    render_sessions_footer_into, render_sessions_list_into,
};
use crate::dom::views::show::{
    patch_context_loading, patch_doc_collapse, patch_doc_pretty, patch_doc_wrap,
    patch_entry_loading_more, patch_focused_show_doc, render_show_into,
};
use crate::dom::{AppInner, AuxContext};
use crate::format::{TimezoneMode, matches_timezone_filter};
use crate::queue::{QueryPayload, RequestSlot};
use crate::route::{Route, RouteTopic, SearchRoute, SessionRoute, SessionsRoute, ShowRoute};
use crate::state::{
    ActivePane, AmbiguousTarget, AuthState, KeyInput, OverscrollTarget, OverscrollTracker,
    OverscrollUpdate, SessionEntryToggle, ShortcutAction, TermInputMode, UiPrefs,
};

impl AppInner {
    pub(crate) fn on_click(self: &Rc<Self>, ev: &Event) {
        if self.runtime.borrow().topic_menu_open {
            let inside_selector = ev
                .target()
                .and_then(|t| t.dyn_into::<web_sys::Node>().ok())
                .and_then(|n| {
                    n.clone()
                        .dyn_into::<Element>()
                        .ok()
                        .or_else(|| n.parent_element())
                })
                .and_then(|el| el.closest("[data-slot=\"topic-selector\"]").ok().flatten())
                .is_some();
            if !inside_selector {
                self.runtime.borrow_mut().topic_menu_open = false;
                self.refresh_topic_selector_only();
            }
        }
        if self.runtime.borrow().tz_menu_open {
            let inside_tz = ev
                .target()
                .and_then(|t| t.dyn_into::<web_sys::Node>().ok())
                .and_then(|n| {
                    n.clone()
                        .dyn_into::<Element>()
                        .ok()
                        .or_else(|| n.parent_element())
                })
                .and_then(|el| el.closest("[data-slot=\"tz-selector\"]").ok().flatten())
                .is_some();
            if !inside_tz {
                let mut rt = self.runtime.borrow_mut();
                rt.tz_menu_open = false;
                rt.tz_filter.clear();
                rt.tz_error = None;
                drop(rt);
                self.refresh_tz_selector_only();
            }
        }

        self.sync_pane_focus_from_click(ev.target());

        let Some(action_el) = closest_with_attr(ev.target(), "data-action") else {
            return;
        };
        let Some(action) = action_el.get_attribute("data-action") else {
            return;
        };

        if action == "close-shortcuts"
            && let Some(target_el) = closest_with_attr(ev.target(), "data-stop-backdrop")
            && target_el != action_el
            && !action_el.tag_name().eq_ignore_ascii_case("BUTTON")
        {
            return;
        }

        if self.dispatch_chrome_click(&action, &action_el)
            || self.dispatch_search_click(&action, &action_el)
            || self.dispatch_sessions_click(&action, &action_el)
        {
            return;
        }
        self.dispatch_show_click(&action, &action_el);
    }

    fn dispatch_chrome_click(&self, action: &str, action_el: &Element) -> bool {
        match action {
            "go-home" => self.go_home(),
            "toggle-topic-menu" => {
                let mut rt = self.runtime.borrow_mut();
                rt.topic_menu_open = !rt.topic_menu_open;
                drop(rt);
                self.refresh_topic_selector_only();
            }
            "select-topic-item" => {
                if let Some(hex) = action_el.get_attribute("data-topic-id")
                    && let Ok(id) = hex.parse::<HexTopicId>()
                {
                    self.select_topic(RouteTopic::Id(id));
                }
            }
            "select-topic-default" => {
                self.select_topic(RouteTopic::Default);
            }
            "topics-load-more" => self.load_more_topics(),
            "retry-topics" => self.retry_topics(),
            "tab-search" => self.switch_tab(false),
            "tab-sessions" => self.switch_tab(true),
            "toggle-tz-menu" => {
                let now_open = {
                    let mut rt = self.runtime.borrow_mut();
                    rt.tz_menu_open = !rt.tz_menu_open;
                    rt.tz_filter.clear();
                    rt.tz_error = None;
                    rt.tz_menu_open
                };
                self.refresh_tz_selector_only();
                if now_open
                    && let Ok(Some(el)) =
                        self.root.query_selector("[data-role=\"tz-filter-input\"]")
                    && let Ok(html) = el.dyn_into::<HtmlElement>()
                {
                    let _ = html.focus();
                }
            }
            "select-tz" => {
                if let Some(raw) = action_el.get_attribute("data-tz")
                    && let Some(mode) = self
                        .time_fmt
                        .canonicalize_mode(TimezoneMode::from_stored(&raw))
                {
                    self.select_timezone_surgically(mode);
                }
            }
            "cycle-theme" => self.cycle_theme_surgically(),
            "toggle-shortcuts" => {
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.state.shortcuts_modal_open = !rt.state.shortcuts_modal_open;
                }
                self.refresh_shortcuts_modal_only();
            }
            "close-shortcuts" => {
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.state.shortcuts_modal_open = false;
                }
                self.refresh_shortcuts_modal_only();
            }
            "disconnect" => {
                let effects = {
                    let mut rt = self.runtime.borrow_mut();
                    rt.reset_session_ephemeral();
                    rt.state.disconnect()
                };
                self.execute_effects(effects, false);
                self.render_full();
            }
            "cancel-retry" => {
                if let Some(transport) = self.transport.borrow().as_ref() {
                    transport.cancel_retry(None);
                }
            }
            "copy-cli" => {
                let cli = self.runtime.borrow().state.copy_cli();
                self.copy_text(&cli, "Copied CLI command");
            }
            "select-ambiguous" => self.select_ambiguous(action_el),
            _ => return false,
        }
        true
    }

    fn dispatch_search_click(&self, action: &str, action_el: &Element) -> bool {
        match action {
            "search-toggle-mode" => self.toggle_search_input_mode(),
            "search-add-chip" => self.add_search_chip(),
            "search-remove-chip" => {
                if let Some(idx) = parse_usize_attr(action_el, "data-index") {
                    self.runtime.borrow_mut().state.search_form.remove_chip(idx);
                    self.refresh_search_toolbar_only(None);
                }
            }
            "search-toggle-filters" => {
                self.runtime.borrow_mut().state.search_form.toggle_filters();
                self.refresh_search_toolbar_only(None);
            }
            "search-add-exclude" => {
                self.add_filter_list_item("filter_exclude", FilterList::Exclude);
            }
            "search-remove-exclude" => {
                self.remove_filter_list_item(action_el, FilterList::Exclude);
            }
            "search-toggle-kind" => {
                if let Some(name) = action_el.get_attribute("data-kind")
                    && let Ok(kind) = name.parse::<Kind>()
                {
                    self.runtime
                        .borrow_mut()
                        .state
                        .search_form
                        .toggle_kind(kind);
                    self.refresh_search_toolbar_only(None);
                }
            }
            "search-time-preset" => {
                let since = action_el.get_attribute("data-since").unwrap_or_default();
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.state.search_form.since = since;
                    rt.state.search_form.until.clear();
                }
                self.refresh_search_toolbar_only(None);
            }
            "search-add-tool" => self.add_filter_list_item("filter_tool", FilterList::Tool),
            "search-remove-tool" => self.remove_filter_list_item(action_el, FilterList::Tool),
            "search-add-session" => {
                self.add_filter_list_item("filter_session", FilterList::IncludeSession);
            }
            "search-remove-session" => {
                self.remove_filter_list_item(action_el, FilterList::IncludeSession);
            }
            "search-add-exclude-session" => {
                self.add_filter_list_item("filter_session", FilterList::ExcludeSession);
            }
            "search-remove-exclude-session" => {
                self.remove_filter_list_item(action_el, FilterList::ExcludeSession);
            }
            "select-hit" => {
                if let Some(idx) = parse_usize_attr(action_el, "data-hit-index") {
                    self.select_hit_index(idx);
                }
            }
            "hit-include-session" => {
                if let Some(handle) = action_el.get_attribute("data-session-handle") {
                    {
                        let mut rt = self.runtime.borrow_mut();
                        rt.state.search_form.include_session(&handle);
                        rt.state.search_form.filters_expanded = true;
                    }
                    self.submit_search_form();
                }
            }
            "hit-exclude-session" => {
                if let Some(handle) = action_el.get_attribute("data-session-handle") {
                    {
                        let mut rt = self.runtime.borrow_mut();
                        rt.state.search_form.exclude_session(&handle);
                        rt.state.search_form.filters_expanded = true;
                    }
                    self.submit_search_form();
                }
            }
            "hit-open-session" | "open-session" => {
                if let Some(handle) = action_el.get_attribute("data-session-handle")
                    && !handle.is_empty()
                {
                    let topic = self.runtime.borrow().state.topics.selected;
                    self.navigate_to(Route::Session(SessionRoute::new(topic, handle)), true);
                }
            }
            "search-load-more" => self.search_load_more(),
            "search-retry" | "search-restart" => self.submit_search_form(),
            _ => return false,
        }
        true
    }

    fn dispatch_sessions_click(&self, action: &str, action_el: &Element) -> bool {
        match action {
            "sessions-time-preset" => {
                let since = action_el.get_attribute("data-since").unwrap_or_default();
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.state.sessions.since = since;
                    rt.state.sessions.until.clear();
                }
                self.submit_sessions_filter();
            }
            "sessions-load-more" => self.sessions_load_more(),
            "sessions-retry" | "sessions-restart" => self.submit_sessions_filter(),
            "session-search-in" => {
                if let Some(handle) = action_el.get_attribute("data-session-handle") {
                    let now = self.now();
                    self.cancel_aux_contexts();
                    let effects = {
                        let mut rt = self.runtime.borrow_mut();
                        rt.reset_view_ephemeral();
                        rt.full_session_reader = false;
                        rt.state.search_in_session(&handle, now)
                    };
                    self.execute_effects(effects, true);
                    self.refresh_tz_selector_only();
                    self.render_authenticated_workspace();
                }
            }
            "session-toggle-full" => {
                let full = {
                    let mut rt = self.runtime.borrow_mut();
                    rt.full_session_reader = !rt.full_session_reader;
                    if rt.full_session_reader {
                        rt.state.focus_pane(ActivePane::Right);
                    }
                    rt.full_session_reader
                };
                if let Ok(Some(split)) = self.root.query_selector("[data-slot=\"sessions-split\"]")
                {
                    toggle_class(&split, "is-full-reader", full);
                }
                action_el.set_text_content(Some(if full { "Split" } else { "Full" }));
                self.patch_pane_and_card_focus();
            }
            "session-toggle-kind" => {
                if let Some(name) = action_el.get_attribute("data-kind")
                    && let Ok(kind) = name.parse::<Kind>()
                {
                    self.toggle_session_kind(kind);
                }
            }
            "session-toggle-collapse" => {
                if !action_el.tag_name().eq_ignore_ascii_case("BUTTON")
                    && has_selection_inside(&self.window, action_el)
                {
                    return true;
                }
                if let Some(idx) = parse_usize_attr(action_el, "data-session-entry-idx") {
                    self.cycle_session_entry(idx);
                }
            }
            "session-inline-expand" => {
                if let Some(idx) = parse_usize_attr(action_el, "data-session-entry-idx") {
                    self.trigger_session_inline_expand(idx);
                }
            }
            "session-inline-toggle-pretty" => {
                self.toggle_session_inline_flag(action_el, false);
            }
            "session-inline-toggle-wrap" => {
                self.toggle_session_inline_flag(action_el, true);
            }
            "session-load-more" => self.session_load_more(),
            "session-retry" | "session-restart" => self.reload_session_reader(),
            _ => return false,
        }
        true
    }

    fn dispatch_show_click(&self, action: &str, action_el: &Element) {
        match action {
            "open-show" => {
                if let Some(entry_ref) = action_el.get_attribute("data-entry-ref") {
                    let topic = self.runtime.borrow().state.topics.selected;
                    self.navigate_to(Route::Show(ShowRoute::new(topic, entry_ref)), true);
                }
            }
            "show-open-full" => {
                let route = self
                    .runtime
                    .borrow()
                    .state
                    .show
                    .as_ref()
                    .map(|show| Route::Show(show.to_route()));
                if let Some(route) = route {
                    self.navigate_to(route, true);
                }
            }
            "show-copy-cli" => {
                let cli = {
                    let rt = self.runtime.borrow();
                    rt.state
                        .copy_show_cli()
                        .unwrap_or_else(|| rt.state.copy_cli())
                };
                self.copy_text(&cli, "Copied CLI command");
            }
            "show-copy-link" => {
                let hash = {
                    let rt = self.runtime.borrow();
                    rt.state.show.as_ref().map_or_else(
                        || rt.state.route.to_hash(),
                        |show| Route::Show(show.to_route()).to_hash(),
                    )
                };
                let link = match (
                    self.window.location().origin(),
                    self.window.location().pathname(),
                ) {
                    (Ok(origin), Ok(path)) if !origin.is_empty() && origin != "null" => {
                        format!("{origin}{path}{hash}")
                    }
                    _ => hash,
                };
                self.copy_text(&link, "Copied link");
            }
            "show-copy-ref" => {
                let reference = self
                    .runtime
                    .borrow()
                    .state
                    .show
                    .as_ref()
                    .map(|s| s.requested_ref.clone());
                if let Some(reference) = reference {
                    self.copy_text(&reference, "Copied entry ref");
                }
            }
            "entry-copy-ref" => {
                if let Some(reference) = action_el.get_attribute("data-entry-ref") {
                    self.copy_text(&reference, "Copied entry ref");
                }
            }
            "show-toggle-collapse" => {
                if !action_el.tag_name().eq_ignore_ascii_case("BUTTON")
                    && has_selection_inside(&self.window, action_el)
                {
                    return;
                }
                self.toggle_show_doc(action_el, ShowDocToggle::Collapse);
            }
            "show-toggle-pretty" => self.toggle_show_doc(action_el, ShowDocToggle::Pretty),
            "show-toggle-wrap" => self.toggle_show_doc(action_el, ShowDocToggle::Wrap),
            "show-copy-text" => self.copy_show_doc_text(action_el),
            "show-load-more" => {
                if let Some(entry_ref) = action_el.get_attribute("data-entry-ref") {
                    self.trigger_show_continuation(&entry_ref);
                }
            }
            "show-load-earlier" => self.trigger_show_context(true),
            "show-load-later" => self.trigger_show_context(false),
            "show-retry" => self.retry_show(),
            _ => {}
        }
    }

    fn toggle_session_inline_flag(&self, action_el: &Element, toggle_wrap: bool) {
        let Some(idx) = parse_usize_attr(action_el, "data-session-entry-idx") else {
            return;
        };
        let item = {
            let mut rt = self.runtime.borrow_mut();
            rt.state.sessions.reader.as_mut().and_then(|reader| {
                let entry = reader.entries.get_mut(idx)?;
                if let Some(exp) = &mut entry.inline_expansion {
                    if toggle_wrap {
                        exp.wrap = !exp.wrap;
                    } else {
                        exp.pretty_json = !exp.pretty_json;
                    }
                }
                Some(entry.clone())
            })
        };
        if let Some(item) = item
            && let Ok(Some(pane)) = self
                .root
                .query_selector("[data-slot=\"session-reader-pane\"]")
        {
            patch_session_entry_inline(&self.document, &pane, idx, &item);
        }
    }

    fn remove_filter_list_item(&self, action_el: &Element, list: FilterList) {
        let Some(idx) = parse_usize_attr(action_el, "data-index") else {
            return;
        };
        {
            let mut rt = self.runtime.borrow_mut();
            let target = match list {
                FilterList::Exclude => &mut rt.state.search_form.exclude,
                FilterList::Tool => &mut rt.state.search_form.tools,
                FilterList::IncludeSession => &mut rt.state.search_form.sessions,
                FilterList::ExcludeSession => &mut rt.state.search_form.exclude_sessions,
            };
            if idx < target.len() {
                target.remove(idx);
            }
        }
        self.refresh_search_toolbar_only(None);
    }

    pub(crate) fn on_submit(self: &Rc<Self>, ev: &Event) {
        let Some(form_el) = closest_with_attr(ev.target(), "data-action") else {
            return;
        };
        let Some(action) = form_el.get_attribute("data-action") else {
            return;
        };
        ev.prevent_default();

        match action.as_str() {
            "login-submit" => self.handle_login_submit(&form_el),
            "manual-topic-submit" => self.handle_manual_topic_submit(&form_el),
            "jump-submit" => self.handle_jump_submit(&form_el),
            "tz-filter-submit" => self.handle_tz_filter_submit(),
            "search-submit" => self.submit_search_form(),
            "sessions-filter-submit" => self.submit_sessions_filter(),
            _ => {}
        }
    }

    pub(crate) fn on_input(self: &Rc<Self>, ev: &Event) {
        let Some(target) = ev.target() else {
            return;
        };
        let Ok(input_el) = target.dyn_into::<HtmlInputElement>() else {
            return;
        };
        if input_el.get_attribute("data-role").as_deref() == Some("jump-input") {
            let mut rt = self.runtime.borrow_mut();
            rt.jump_input = input_el.value();
            rt.jump_error = None;
            drop(rt);
            if let Ok(Some(err)) = self.root.query_selector("[data-slot=\"jump-error\"]") {
                err.set_text_content(Some(""));
            }
            return;
        }
        let Some(action) = input_el.get_attribute("data-action-input") else {
            return;
        };
        let val = input_el.value();
        match action.as_str() {
            "search-query-input" => {
                self.runtime.borrow_mut().state.search_form.query_input = val;
                self.refresh_validation_only();
            }
            "search-chip-draft" => {
                self.runtime.borrow_mut().state.search_form.chip_draft = val;
                self.refresh_validation_only();
            }
            "search-since-input" => {
                self.runtime.borrow_mut().state.search_form.since = val;
                self.refresh_validation_only();
            }
            "search-until-input" => {
                self.runtime.borrow_mut().state.search_form.until = val;
                self.refresh_validation_only();
            }
            "sessions-since-input" => {
                self.runtime.borrow_mut().state.sessions.since = val;
            }
            "sessions-until-input" => {
                self.runtime.borrow_mut().state.sessions.until = val;
            }
            "tz-filter-input" => {
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.tz_filter = val;
                    rt.tz_error = None;
                }
                self.refresh_tz_options_only();
            }
            _ => {}
        }
    }

    pub(crate) fn on_change(self: &Rc<Self>, ev: &Event) {
        let Some(target) = ev.target() else {
            return;
        };
        let Ok(elem) = target.dyn_into::<Element>() else {
            return;
        };
        let Some(action) = elem.get_attribute("data-action-change") else {
            return;
        };
        match action.as_str() {
            "search-order" => {
                if let Ok(sel) = elem.dyn_into::<HtmlSelectElement>()
                    && let Ok(order) = sel.value().parse::<Order>()
                {
                    self.runtime.borrow_mut().state.search_form.order = order;
                    self.refresh_validation_only();
                }
            }
            "search-toggle-collapse" => {
                if let Ok(cb) = elem.dyn_into::<HtmlInputElement>() {
                    self.runtime.borrow_mut().state.search_form.collapse = cb.checked();
                    self.refresh_validation_only();
                }
            }
            _ => {}
        }
    }

    pub(crate) fn on_keydown(self: &Rc<Self>, ev: &Event) {
        let Ok(kev) = ev.clone().dyn_into::<KeyboardEvent>() else {
            return;
        };
        let key = kev.key();

        if key == "Enter"
            && let Some(el) = closest_with_attr(ev.target(), "data-enter-action")
            && let Some(action) = el.get_attribute("data-enter-action")
        {
            ev.prevent_default();
            match action.as_str() {
                "search-add-exclude" => {
                    self.add_filter_list_item("filter_exclude", FilterList::Exclude);
                }
                "search-add-tool" => {
                    self.add_filter_list_item("filter_tool", FilterList::Tool);
                }
                "search-add-session" => {
                    self.add_filter_list_item("filter_session", FilterList::IncludeSession);
                }
                _ => {}
            }
            return;
        }

        if (key == "ArrowLeft" || key == "ArrowRight")
            && let Some(el) = closest_with_attr(ev.target(), "data-role")
            && el.get_attribute("data-role").as_deref() == Some("split-divider")
        {
            ev.prevent_default();
            let delta = if key == "ArrowLeft" { -0.05 } else { 0.05 };
            let next = self.runtime.borrow().state.prefs.split_ratio + delta;
            self.apply_split_ratio(next, true);
            return;
        }

        let input_focused = is_editable_target(ev.target(), &self.document);
        let key_input = KeyInput {
            key: &key,
            ctrl: kev.ctrl_key(),
            alt: kev.alt_key(),
            meta: kev.meta_key(),
            input_focused,
        };
        let Some(action) = ShortcutAction::from_key(key_input) else {
            return;
        };

        if action == ShortcutAction::Escape {
            self.handle_escape(ev, input_focused);
            return;
        }

        let (authed, modal_open, full_reader) = {
            let rt = self.runtime.borrow();
            (
                rt.state.auth.is_authenticated(),
                rt.state.shortcuts_modal_open,
                rt.full_session_reader,
            )
        };
        if !authed {
            return;
        }
        if modal_open && action != ShortcutAction::ToggleShortcutsHelp {
            ev.prevent_default();
            return;
        }
        if action == ShortcutAction::FocusLeftPane && full_reader {
            ev.prevent_default();
            return;
        }
        if action == ShortcutAction::ToggleFocusedCard {
            if is_interactive_focus_target(ev.target(), &self.document) {
                return;
            }
            if !self.try_toggle_focused_card() {
                return;
            }
            ev.prevent_default();
            return;
        }
        ev.prevent_default();

        let now = self.now();
        let (prev_route, prev_filters, prev_selected, effects) = {
            let mut rt = self.runtime.borrow_mut();
            let prev_route = rt.state.route.clone();
            let prev_filters = rt.state.search_form.filters_expanded;
            let prev_selected = rt.state.hits.selected_index;
            let effects = rt.state.handle_key(key_input, now);
            (prev_route, prev_filters, prev_selected, effects)
        };
        self.apply_shortcut_ui(action, &prev_route, prev_filters, prev_selected, effects);
    }

    fn handle_escape(&self, ev: &Event, input_focused: bool) {
        let (modal_open, topic_open, tz_open) = {
            let rt = self.runtime.borrow();
            (
                rt.state.shortcuts_modal_open,
                rt.topic_menu_open,
                rt.tz_menu_open,
            )
        };
        if modal_open {
            ev.prevent_default();
            self.runtime.borrow_mut().state.shortcuts_modal_open = false;
            self.refresh_shortcuts_modal_only();
            return;
        }
        if topic_open {
            ev.prevent_default();
            self.runtime.borrow_mut().topic_menu_open = false;
            self.refresh_topic_selector_only();
            return;
        }
        if tz_open {
            ev.prevent_default();
            {
                let mut rt = self.runtime.borrow_mut();
                rt.tz_menu_open = false;
                rt.tz_filter.clear();
                rt.tz_error = None;
            }
            self.refresh_tz_selector_only();
            return;
        }
        if input_focused
            && let Some(active) = self.document.active_element()
            && let Ok(html) = active.dyn_into::<HtmlElement>()
        {
            let _ = html.blur();
        }
    }

    fn sync_pane_focus_from_click(&self, target: Option<web_sys::EventTarget>) {
        let Some((_pane, slot)) = closest_scroll_pane(target.clone()) else {
            return;
        };
        let mut changed = false;
        match slot {
            "hits-pane" | "sessions-list-pane" => {
                let mut rt = self.runtime.borrow_mut();
                if rt.state.auth.is_authenticated() && rt.state.active_pane != ActivePane::Left {
                    rt.state.focus_pane(ActivePane::Left);
                    changed = true;
                }
            }
            "show-pane" => {
                if let Some(el) = closest_with_attr(target, "data-doc-index")
                    && let Some(entry_ref) = el.get_attribute("data-entry-ref")
                    && let Some(doc_idx) = el
                        .get_attribute("data-doc-index")
                        .and_then(|s| s.parse::<u32>().ok())
                {
                    let mut rt = self.runtime.borrow_mut();
                    if rt.state.active_pane == ActivePane::Right
                        && let Some(show) = &mut rt.state.show
                    {
                        show.focused_doc = Some((entry_ref, doc_idx));
                        changed = true;
                    }
                }
            }
            "session-reader-pane" => {
                if let Some(el) = closest_with_attr(target, "data-session-entry-idx")
                    && let Some(idx) = parse_usize_attr(&el, "data-session-entry-idx")
                {
                    let mut rt = self.runtime.borrow_mut();
                    if rt.state.active_pane == ActivePane::Right
                        && let Some(reader) = &mut rt.state.sessions.reader
                    {
                        reader.focused_entry = Some(idx);
                        changed = true;
                    }
                }
            }
            _ => {}
        }
        if changed {
            self.patch_pane_and_card_focus();
        }
    }

    fn patch_pane_and_card_focus(&self) {
        let (active_pane, focused_doc, focused_entry) = {
            let rt = self.runtime.borrow();
            let pane = rt.state.active_pane;
            let doc = (pane == ActivePane::Right)
                .then(|| rt.state.show.as_ref().and_then(|s| s.focused_doc.clone()))
                .flatten();
            let entry = (pane == ActivePane::Right)
                .then(|| {
                    rt.state
                        .sessions
                        .reader
                        .as_ref()
                        .and_then(|r| r.focused_entry)
                })
                .flatten();
            (pane, doc, entry)
        };
        if let Ok(Some(left)) = self.root.query_selector(".split-left") {
            toggle_class(&left, "is-pane-active", active_pane == ActivePane::Left);
        }
        if let Ok(Some(right)) = self.root.query_selector(".split-right") {
            toggle_class(&right, "is-pane-active", active_pane == ActivePane::Right);
        }
        if let Ok(Some(show_pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            let focused_ref = focused_doc.as_ref().map(|(r, idx)| (r.as_str(), *idx));
            patch_focused_show_doc(&show_pane, focused_ref);
        }
        if let Ok(Some(reader_pane)) = self
            .root
            .query_selector("[data-slot=\"session-reader-pane\"]")
        {
            patch_focused_session_entry(&reader_pane, focused_entry);
        }
    }

    fn try_toggle_focused_card(&self) -> bool {
        enum CardAction {
            ShowDoc(String, u32, bool),
            SessionEntry(usize),
            None,
        }
        let action = {
            let mut rt = self.runtime.borrow_mut();
            if rt.state.shortcuts_modal_open || rt.state.active_pane != ActivePane::Right {
                return false;
            }
            match rt.state.route {
                Route::Search(_) | Route::Show(_) => rt
                    .state
                    .show
                    .as_mut()
                    .and_then(crate::state::ShowState::toggle_focused_doc_collapse)
                    .map_or(CardAction::None, |(r, idx, collapsed)| {
                        CardAction::ShowDoc(r, idx, collapsed)
                    }),
                Route::Session(_) => rt
                    .state
                    .sessions
                    .reader
                    .as_ref()
                    .and_then(|r| r.focused_entry)
                    .map_or(CardAction::None, CardAction::SessionEntry),
                Route::Sessions(_) => CardAction::None,
            }
        };
        match action {
            CardAction::ShowDoc(entry_ref, doc_index, collapsed) => {
                if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
                    patch_doc_collapse(&pane, &entry_ref, doc_index, collapsed);
                }
                true
            }
            CardAction::SessionEntry(idx) => {
                self.cycle_session_entry(idx);
                true
            }
            CardAction::None => false,
        }
    }

    fn apply_shortcut_ui(
        &self,
        action: ShortcutAction,
        prev_route: &Route,
        prev_filters: bool,
        prev_selected: Option<usize>,
        effects: Vec<crate::state::AppEffect>,
    ) {
        match action {
            ShortcutAction::ToggleShortcutsHelp => self.refresh_shortcuts_modal_only(),
            ShortcutAction::ToggleFilters => {
                if self.runtime.borrow().state.search_form.filters_expanded != prev_filters {
                    self.refresh_search_toolbar_only(None);
                }
            }
            ShortcutAction::FocusLeftPane | ShortcutAction::FocusRightPane => {
                self.patch_pane_and_card_focus();
            }
            ShortcutAction::SelectNext
            | ShortcutAction::SelectPrev
            | ShortcutAction::SelectLast => {
                self.apply_selection_shortcut_ui(
                    prev_route,
                    prev_selected,
                    action == ShortcutAction::SelectLast,
                    effects,
                );
            }
            ShortcutAction::LoadEarlier | ShortcutAction::LoadLater => {
                self.clear_active_overscroll();
                if let Ok(Some(show_pane)) = self.root.query_selector("[data-slot=\"show-pane\"]")
                    && let Some(show) = &self.runtime.borrow().state.show
                {
                    patch_context_loading(&self.document, &show_pane, show);
                }
                self.execute_effects(effects, true);
            }
            ShortcutAction::SwitchToSearch | ShortcutAction::SwitchToSessions => {
                let route_changed = &self.runtime.borrow().state.route != prev_route;
                if route_changed {
                    self.cancel_aux_contexts();
                    let mut rt = self.runtime.borrow_mut();
                    rt.reset_view_ephemeral();
                    if !matches!(rt.state.route, Route::Session(_)) {
                        rt.full_session_reader = false;
                    }
                    drop(rt);
                    self.refresh_tz_selector_only();
                }
                self.execute_effects(effects, true);
                if route_changed {
                    self.render_authenticated_workspace();
                }
            }
            ShortcutAction::FocusSearch => {
                let (route_changed, closed_topic, closed_tz) = {
                    let mut rt = self.runtime.borrow_mut();
                    let route_changed = &rt.state.route != prev_route;
                    let closed_topic = std::mem::replace(&mut rt.topic_menu_open, false);
                    let closed_tz = std::mem::replace(&mut rt.tz_menu_open, false);
                    if closed_tz {
                        rt.tz_filter.clear();
                        rt.tz_error = None;
                    }
                    if route_changed {
                        rt.full_session_reader = false;
                        rt.overscroll = OverscrollTracker::default();
                        rt.overscroll_timer = None;
                    }
                    (route_changed, closed_topic, closed_tz)
                };
                if closed_topic {
                    self.refresh_topic_selector_only();
                }
                if closed_tz {
                    self.refresh_tz_selector_only();
                }
                if route_changed {
                    self.cancel_aux_contexts();
                    self.render_authenticated_workspace();
                }
                self.execute_effects(effects, true);
            }
            ShortcutAction::FocusJump
            | ShortcutAction::CopyCli
            | ShortcutAction::ToggleFocusedCard
            | ShortcutAction::Escape => {
                self.execute_effects(effects, true);
            }
        }
    }

    fn apply_selection_shortcut_ui(
        &self,
        prev_route: &Route,
        prev_selected: Option<usize>,
        scroll_to_bottom: bool,
        effects: Vec<crate::state::AppEffect>,
    ) {
        let (route, active_pane, selected_hit, active_session) = {
            let rt = self.runtime.borrow();
            (
                rt.state.route.clone(),
                rt.state.active_pane,
                rt.state.hits.selected_index,
                rt.state.sessions.reader.as_ref().map(|r| r.handle.clone()),
            )
        };
        let active_pane_slot = match route {
            Route::Search(_) if active_pane == ActivePane::Left => {
                if !effects.is_empty() {
                    self.cancel_aux_contexts();
                }
                if selected_hit != prev_selected {
                    if let Ok(Some(hits_pane)) =
                        self.root.query_selector("[data-slot=\"hits-pane\"]")
                    {
                        patch_selected_hit(&hits_pane, selected_hit);
                    }
                    if let Ok(Some(show_pane)) =
                        self.root.query_selector("[data-slot=\"show-pane\"]")
                    {
                        let rt = self.runtime.borrow();
                        render_show_into(
                            &self.document,
                            &show_pane,
                            rt.state.show.as_ref(),
                            true,
                            false,
                            &rt.state.prefs.timezone,
                            &self.time_fmt,
                        );
                    }
                }
                self.execute_effects(effects, true);
                Some("hits-pane")
            }
            Route::Session(_) if active_pane == ActivePane::Left => {
                if &route != prev_route {
                    self.cancel_aux_contexts();
                    if let Ok(Some(list_pane)) = self
                        .root
                        .query_selector("[data-slot=\"sessions-list-pane\"]")
                    {
                        patch_selected_session(&list_pane, active_session.as_deref());
                    }
                    if let Ok(Some(reader_pane)) = self
                        .root
                        .query_selector("[data-slot=\"session-reader-pane\"]")
                    {
                        let rt = self.runtime.borrow();
                        render_session_reader_into(
                            &self.document,
                            &reader_pane,
                            &rt.state,
                            rt.full_session_reader,
                            &self.time_fmt,
                        );
                    }
                }
                self.execute_effects(effects, true);
                Some("sessions-list-pane")
            }
            Route::Search(_) | Route::Show(_) => {
                self.patch_pane_and_card_focus();
                Some("show-pane")
            }
            Route::Session(_) => {
                self.patch_pane_and_card_focus();
                Some("session-reader-pane")
            }
            Route::Sessions(_) => None,
        };
        if scroll_to_bottom
            && let Some(slot) = active_pane_slot
            && let Ok(Some(pane)) = self.root.query_selector(&format!("[data-slot=\"{slot}\"]"))
        {
            pane.set_scroll_top(pane.scroll_height());
        }
    }

    pub(crate) fn on_pointer_down(self: &Rc<Self>, ev: &Event) {
        let Some(divider) = closest_with_attr(ev.target(), "data-role") else {
            return;
        };
        if divider.get_attribute("data-role").as_deref() != Some("split-divider") {
            return;
        }
        if let Ok(pev) = ev.clone().dyn_into::<PointerEvent>() {
            let _ = divider.set_pointer_capture(pev.pointer_id());
        }
        toggle_class(&divider, "is-dragging", true);
        self.runtime.borrow_mut().dragging_split = true;
    }

    pub(crate) fn on_pointer_move(self: &Rc<Self>, ev: &Event) {
        if !self.runtime.borrow().dragging_split {
            return;
        }
        let Ok(pev) = ev.clone().dyn_into::<PointerEvent>() else {
            return;
        };
        let Ok(Some(split)) = self.root.query_selector(".split-pane") else {
            return;
        };
        let rect = split.get_bounding_client_rect();
        if rect.width() <= 0.0 {
            return;
        }
        let ratio = (f64::from(pev.client_x()) - rect.left()) / rect.width();
        self.apply_split_ratio(ratio, false);
    }

    pub(crate) fn on_pointer_up(self: &Rc<Self>, _ev: &Event) {
        if !self.runtime.borrow().dragging_split {
            return;
        }
        self.runtime.borrow_mut().dragging_split = false;
        if let Ok(Some(divider)) = self.root.query_selector("[data-role=\"split-divider\"]") {
            toggle_class(&divider, "is-dragging", false);
        }
        let ratio = self.runtime.borrow().state.prefs.split_ratio;
        let effects = self.runtime.borrow_mut().state.set_split_ratio(ratio);
        self.execute_effects(effects, false);
    }

    pub(crate) fn on_scroll(self: &Rc<Self>, ev: &Event) {
        let Some(target) = ev.target() else {
            return;
        };
        let Ok(el) = target.dyn_into::<Element>() else {
            return;
        };
        let Some(slot) = el.get_attribute("data-slot") else {
            return;
        };
        if !matches!(
            slot.as_str(),
            "show-pane" | "hits-pane" | "sessions-list-pane" | "session-reader-pane"
        ) {
            return;
        }
        let (at_top, at_bottom) = pane_scroll_edges(&el);
        let active = self.runtime.borrow().overscroll.active_target();
        let still_at_active_edge = match active {
            Some(OverscrollTarget::ShowEarlier) if slot == "show-pane" => at_top,
            Some(OverscrollTarget::ShowLater) if slot == "show-pane" => at_bottom,
            Some(OverscrollTarget::SearchMore) if slot == "hits-pane" => at_bottom,
            Some(OverscrollTarget::SessionsMore) if slot == "sessions-list-pane" => at_bottom,
            Some(OverscrollTarget::SessionMore) if slot == "session-reader-pane" => at_bottom,
            _ => false,
        };
        if still_at_active_edge {
            return;
        }
        let now_ms = self.now_ms_u64();
        let update = self.runtime.borrow_mut().overscroll.on_scroll_move(now_ms);
        if let OverscrollUpdate::Cleared(prev) = update {
            self.runtime.borrow_mut().overscroll_timer = None;
            self.clear_overscroll_visual(prev);
        }
    }

    pub(crate) fn on_wheel(self: &Rc<Self>, ev: &Event) {
        let Ok(wev) = ev.clone().dyn_into::<WheelEvent>() else {
            return;
        };
        if wev.ctrl_key() {
            return;
        }
        let raw_dy = wev.delta_y();
        if !raw_dy.is_finite() || raw_dy == 0.0 || wev.delta_x().abs() > raw_dy.abs() {
            return;
        }
        let delta_y = match wev.delta_mode() {
            WheelEvent::DOM_DELTA_LINE => raw_dy * 24.0,
            WheelEvent::DOM_DELTA_PAGE => raw_dy * 200.0,
            _ => raw_dy,
        };
        let Some((pane, slot)) = closest_scroll_pane(ev.target()) else {
            return;
        };

        let (at_top, at_bottom) = pane_scroll_edges(&pane);
        let now_ms = self.now_ms_u64();

        let Some(target) = self.resolve_overscroll_target(slot, delta_y, at_top, at_bottom) else {
            let moving_inside = (delta_y < 0.0 && !at_top) || (delta_y > 0.0 && !at_bottom);
            let cleared = {
                let mut rt = self.runtime.borrow_mut();
                if moving_inside {
                    match rt.overscroll.on_scroll_move(now_ms) {
                        OverscrollUpdate::Cleared(prev) => Some(prev),
                        _ => None,
                    }
                } else {
                    rt.overscroll.reset()
                }
            };
            if let Some(prev) = cleared {
                self.runtime.borrow_mut().overscroll_timer = None;
                self.clear_overscroll_visual(prev);
            }
            return;
        };

        let (prev_target, update) = {
            let mut rt = self.runtime.borrow_mut();
            let prev = rt.overscroll.active_target();
            let update = rt.overscroll.on_edge_wheel(target, delta_y.abs(), now_ms);
            (prev, update)
        };
        if let Some(prev) = prev_target
            && prev != target
        {
            self.clear_overscroll_visual(prev);
        }

        match update {
            OverscrollUpdate::None => {}
            OverscrollUpdate::Progress { target, ratio } => {
                self.apply_overscroll_visual(target, ratio);
                self.schedule_overscroll_idle_reset();
            }
            OverscrollUpdate::Cleared(target) => {
                self.runtime.borrow_mut().overscroll_timer = None;
                self.clear_overscroll_visual(target);
            }
            OverscrollUpdate::Trigger(target) => {
                self.runtime.borrow_mut().overscroll_timer = None;
                self.clear_overscroll_visual(target);
                match target {
                    OverscrollTarget::ShowEarlier => self.trigger_show_context(true),
                    OverscrollTarget::ShowLater => self.trigger_show_context(false),
                    OverscrollTarget::SearchMore => self.search_load_more(),
                    OverscrollTarget::SessionsMore => self.sessions_load_more(),
                    OverscrollTarget::SessionMore => self.session_load_more(),
                }
            }
        }
    }

    fn resolve_overscroll_target(
        &self,
        slot: &str,
        delta_y: f64,
        at_top: bool,
        at_bottom: bool,
    ) -> Option<OverscrollTarget> {
        let rt = self.runtime.borrow();
        if !rt.state.auth.is_authenticated() {
            return None;
        }
        match slot {
            "show-pane" => rt.state.show.as_ref().and_then(|show| {
                if delta_y < 0.0
                    && at_top
                    && show.more_before
                    && !show.loading_earlier
                    && !show.loading
                {
                    Some(OverscrollTarget::ShowEarlier)
                } else if delta_y > 0.0
                    && at_bottom
                    && show.more_after
                    && !show.loading_later
                    && !show.loading
                {
                    Some(OverscrollTarget::ShowLater)
                } else {
                    None
                }
            }),
            "hits-pane" => (delta_y > 0.0
                && at_bottom
                && rt.state.hits.next_cursor.is_some()
                && !rt.state.hits.loading_more
                && !rt.state.hits.loading)
                .then_some(OverscrollTarget::SearchMore),
            "sessions-list-pane" => (delta_y > 0.0
                && at_bottom
                && rt.state.sessions.next_cursor.is_some()
                && !rt.state.sessions.loading_more
                && !rt.state.sessions.loading)
                .then_some(OverscrollTarget::SessionsMore),
            "session-reader-pane" => rt.state.sessions.reader.as_ref().and_then(|reader| {
                (delta_y > 0.0
                    && at_bottom
                    && reader.next_cursor.is_some()
                    && !reader.loading_more
                    && !reader.loading)
                    .then_some(OverscrollTarget::SessionMore)
            }),
            _ => None,
        }
    }

    fn now_ms_u64(&self) -> u64 {
        u64::try_from(self.now().as_millisecond()).unwrap_or(0)
    }

    fn clear_active_overscroll(&self) {
        let prev = {
            let mut rt = self.runtime.borrow_mut();
            rt.overscroll_timer = None;
            rt.overscroll.reset()
        };
        if let Some(target) = prev {
            self.clear_overscroll_visual(target);
        }
    }

    fn apply_overscroll_visual(&self, target: OverscrollTarget, ratio: f64) {
        let selector = format!("[data-slot=\"{}\"]", target.footer_slot());
        let Ok(Some(footer)) = self.root.query_selector(&selector) else {
            return;
        };
        toggle_class(&footer, "is-overscrolling", true);
        if let Ok(html) = footer.clone().dyn_into::<HtmlElement>() {
            let pct = format!("{:.1}%", ratio.clamp(0.0, 1.0) * 100.0);
            let _ = html.style().set_property("--overscroll-progress", &pct);
        }
        if let Ok(Some(btn)) = footer.query_selector("button") {
            if btn.get_attribute("data-idle-label").is_none() {
                let idle = btn.text_content().unwrap_or_default();
                set_attr(&btn, "data-idle-label", &idle);
            }
            btn.set_text_content(Some(target.prompt_label()));
        }
    }

    fn clear_overscroll_visual(&self, target: OverscrollTarget) {
        let selector = format!("[data-slot=\"{}\"]", target.footer_slot());
        let Ok(Some(footer)) = self.root.query_selector(&selector) else {
            return;
        };
        toggle_class(&footer, "is-overscrolling", false);
        if let Ok(html) = footer.clone().dyn_into::<HtmlElement>() {
            let _ = html.style().remove_property("--overscroll-progress");
        }
        if let Ok(Some(btn)) = footer.query_selector("button")
            && let Some(idle) = btn.get_attribute("data-idle-label")
        {
            btn.set_text_content(Some(&idle));
            let _ = btn.remove_attribute("data-idle-label");
        }
    }

    fn schedule_overscroll_idle_reset(&self) {
        let weak = std::rc::Weak::clone(&self.self_weak);
        let delay =
            i32::try_from(OverscrollTracker::IDLE_RESET_MS.saturating_add(20)).unwrap_or(370);
        let guard = CallbackTimerGuard::schedule(&self.window, delay, move || {
            let Some(app) = weak.upgrade() else {
                return;
            };
            if app.unmounted.get() {
                return;
            }
            let now_ms = app.now_ms_u64();
            let update = app.runtime.borrow_mut().overscroll.on_idle_check(now_ms);
            if let OverscrollUpdate::Cleared(target) = update {
                app.clear_overscroll_visual(target);
            }
        });
        self.runtime.borrow_mut().overscroll_timer = Some(guard);
    }

    fn apply_split_ratio(&self, raw_ratio: f64, persist: bool) {
        let clamped = UiPrefs::clamp_split_ratio(raw_ratio);
        let effects = if persist {
            self.runtime.borrow_mut().state.set_split_ratio(clamped)
        } else {
            self.runtime.borrow_mut().state.prefs.split_ratio = clamped;
            Vec::new()
        };
        if let Ok(Some(split)) = self.root.query_selector(".split-pane")
            && let Ok(split_html) = split.dyn_into::<HtmlElement>()
        {
            apply_split_width_cssom(&split_html, clamped, UiPrefs::DEFAULT_SPLIT_RATIO);
        }
        self.execute_effects(effects, false);
    }

    fn handle_login_submit(&self, form_el: &Element) {
        if matches!(self.runtime.borrow().state.auth, AuthState::Authenticating) {
            return;
        }
        let server_input = form_el
            .query_selector("input[name=\"server_key\"]")
            .ok()
            .flatten()
            .and_then(|el| el.dyn_into::<HtmlInputElement>().ok());
        let secret_input = form_el
            .query_selector("input[name=\"secret\"]")
            .ok()
            .flatten()
            .and_then(|el| el.dyn_into::<HtmlInputElement>().ok());

        let server_val = server_input
            .as_ref()
            .map_or_default(HtmlInputElement::value);
        let secret_val = Zeroizing::new(
            secret_input
                .as_ref()
                .map_or_default(HtmlInputElement::value),
        );

        // Wipe DOM inputs before validation so failed submits never leave credentials in the DOM.
        if let Some(inp) = &server_input {
            inp.set_value("");
        }
        if let Some(inp) = &secret_input {
            inp.set_value("");
        }
        if let Ok(form) = form_el.clone().dyn_into::<HtmlFormElement>() {
            form.reset();
        }

        match WebCredential::parse_login(&server_val, &secret_val) {
            Ok(cred) => {
                self.runtime.borrow_mut().state.begin_sign_in();
                self.render_full();
                if let Some(transport) = self.transport.borrow().as_ref() {
                    transport.authenticate(cred);
                }
            }
            Err(err) => {
                self.runtime
                    .borrow_mut()
                    .state
                    .on_sign_in_failed(err.to_string());
                self.render_full();
            }
        }
    }

    fn handle_manual_topic_submit(&self, form_el: &Element) {
        let raw = form_el
            .query_selector("input[name=\"manual_topic\"]")
            .ok()
            .flatten()
            .and_then(|el| el.dyn_into::<HtmlInputElement>().ok())
            .map_or_default(|i| i.value());

        let resolved = {
            let mut rt = self.runtime.borrow_mut();
            let prev_topic = rt.state.topics.selected;
            match rt.state.topics.select_manual_topic(&raw) {
                Ok(topic) => {
                    rt.state.topics.selected = prev_topic;
                    rt.manual_topic_error = None;
                    Ok(topic)
                }
                Err(err) => {
                    rt.manual_topic_error = Some(err);
                    Err(())
                }
            }
        };
        match resolved {
            Ok(topic) => self.select_topic(topic),
            Err(()) => self.refresh_topic_selector_only(),
        }
    }

    fn go_home(&self) {
        let now = self.now();
        self.cancel_aux_contexts();
        let effects = {
            let mut rt = self.runtime.borrow_mut();
            rt.reset_view_ephemeral();
            rt.full_session_reader = false;
            rt.state.go_home(now)
        };
        self.execute_effects(effects, true);
        self.refresh_tz_selector_only();
        self.render_authenticated_workspace();
    }

    fn handle_tz_filter_submit(&self) {
        let query = self.runtime.borrow().tz_filter.trim().to_owned();
        if query.is_empty() {
            return;
        }
        let direct = TimezoneMode::from_stored(&query);
        let resolved = self.time_fmt.canonicalize_mode(direct).or_else(|| {
            let local_name = self.time_fmt.local_zone_name().unwrap_or_default();
            if matches_timezone_filter("Local", &local_name, &query) {
                Some(TimezoneMode::Local)
            } else if matches_timezone_filter("UTC", "+00:00", &query) {
                Some(TimezoneMode::Utc)
            } else {
                self.supported_time_zones
                    .iter()
                    .find(|z| {
                        !z.eq_ignore_ascii_case("UTC") && matches_timezone_filter(z, "", &query)
                    })
                    .map(|z| TimezoneMode::Named(z.clone()))
            }
        });
        if let Some(mode) = resolved {
            self.select_timezone_surgically(mode);
        } else {
            self.runtime.borrow_mut().tz_error = Some("Unknown timezone".to_owned());
            self.refresh_tz_options_only();
        }
    }

    fn handle_jump_submit(&self, form_el: &Element) {
        let input_el = form_el
            .query_selector("input[name=\"jump\"]")
            .ok()
            .flatten()
            .and_then(|el| el.dyn_into::<HtmlInputElement>().ok());
        let raw = input_el.as_ref().map_or_default(HtmlInputElement::value);
        let now = self.now();
        let result = {
            let mut rt = self.runtime.borrow_mut();
            rt.jump_input.clone_from(&raw);
            match rt.state.apply_jump(&raw, now) {
                Ok(effects) => {
                    rt.reset_view_ephemeral();
                    rt.jump_error = None;
                    rt.jump_input.clear();
                    if !matches!(rt.state.route, Route::Session(_)) {
                        rt.full_session_reader = false;
                    }
                    Ok(effects)
                }
                Err(err) => {
                    let msg = err.to_string();
                    rt.jump_error = Some(msg.clone());
                    Err(msg)
                }
            }
        };
        match result {
            Ok(effects) => {
                if effects
                    .iter()
                    .any(|e| matches!(e, crate::state::AppEffect::SetHash(_)))
                {
                    self.cancel_aux_contexts();
                }
                if let Some(inp) = &input_el {
                    inp.set_value("");
                }
                if let Ok(Some(err_el)) = self.root.query_selector("[data-slot=\"jump-error\"]") {
                    err_el.set_text_content(Some(""));
                }
                self.execute_effects(effects, true);
                self.refresh_tz_selector_only();
                self.render_authenticated_workspace();
            }
            Err(msg) => {
                if let Ok(Some(err_el)) = self.root.query_selector("[data-slot=\"jump-error\"]") {
                    err_el.set_text_content(Some(&msg));
                }
            }
        }
    }

    fn select_topic(&self, topic: RouteTopic) {
        let now = self.now();
        self.cancel_aux_contexts();
        let effects = {
            let mut rt = self.runtime.borrow_mut();
            rt.reset_view_ephemeral();
            rt.full_session_reader = false;
            rt.state.select_topic(topic, now)
        };
        self.execute_effects(effects, true);
        self.refresh_tz_selector_only();
        self.render_authenticated_workspace();
    }

    fn load_more_topics(&self) {
        let args = {
            let mut rt = self.runtime.borrow_mut();
            let Some(args) = rt.state.topics.next_page_args() else {
                return;
            };
            rt.state.topics.loading = true;
            rt.topics_loading_more = true;
            args
        };
        self.refresh_topic_selector_only();
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(RequestSlot::Topics, QueryPayload::List(args));
        }
    }

    fn retry_topics(&self) {
        {
            let mut rt = self.runtime.borrow_mut();
            rt.state.topics.loading = true;
            rt.state.topics.error = None;
            rt.topics_loading_more = false;
        }
        self.refresh_topic_selector_only();
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(
                RequestSlot::Topics,
                QueryPayload::List(taipe_wire::query::ListArgs { after: None }),
            );
        }
    }

    fn switch_tab(&self, to_sessions: bool) {
        let next = {
            let rt = self.runtime.borrow();
            let topic = rt.state.topics.selected;
            if to_sessions {
                if matches!(rt.state.route, Route::Sessions(_)) {
                    return;
                }
                Route::Sessions(rt.state.sessions.to_route(topic, None).unwrap_or_else(|_| {
                    SessionsRoute {
                        topic,
                        ..SessionsRoute::default()
                    }
                }))
            } else {
                if matches!(rt.state.route, Route::Search(_)) {
                    return;
                }
                Route::Search(
                    rt.state
                        .search_form
                        .to_route(topic, None, None)
                        .unwrap_or_else(|_| SearchRoute {
                            topic,
                            ..SearchRoute::default()
                        }),
                )
            }
        };
        self.navigate_to(next, true);
    }

    fn toggle_search_input_mode(&self) {
        let res = {
            let mut rt = self.runtime.borrow_mut();
            let next = match rt.state.search_form.input_mode {
                TermInputMode::Parsed => TermInputMode::LiteralChips,
                TermInputMode::LiteralChips => TermInputMode::Parsed,
            };
            rt.state.search_form.set_input_mode(next)
        };
        if res.is_ok() {
            self.refresh_search_toolbar_only(None);
        } else {
            self.refresh_validation_only();
        }
    }

    fn add_search_chip(&self) {
        self.runtime
            .borrow_mut()
            .state
            .search_form
            .commit_chip_draft();
        self.refresh_search_toolbar_only(None);
    }

    fn add_filter_list_item(&self, input_name: &str, list: FilterList) {
        let selector = format!("input[name=\"{input_name}\"]");
        let input_el = self
            .root
            .query_selector(&selector)
            .ok()
            .flatten()
            .and_then(|el| el.dyn_into::<HtmlInputElement>().ok());
        let val = input_el.as_ref().map_or_default(HtmlInputElement::value);
        let trimmed = val.trim();
        if trimmed.is_empty() {
            return;
        }
        {
            let mut rt = self.runtime.borrow_mut();
            let form = &mut rt.state.search_form;
            match list {
                FilterList::Exclude => {
                    if !form.exclude.iter().any(|item| item == trimmed) {
                        form.exclude.push(trimmed.to_owned());
                    }
                }
                FilterList::Tool => {
                    if !form.tools.iter().any(|item| item == trimmed) {
                        form.tools.push(trimmed.to_owned());
                    }
                }
                FilterList::IncludeSession => form.include_session(trimmed),
                FilterList::ExcludeSession => form.exclude_session(trimmed),
            }
        }
        self.refresh_search_toolbar_only(Some(input_name));
    }

    fn submit_search_form(&self) {
        let now = self.now();
        let (committed_draft, result) = {
            let mut rt = self.runtime.borrow_mut();
            let committed = rt.state.search_form.input_mode == TermInputMode::LiteralChips
                && !rt.state.search_form.chip_draft.is_empty();
            if committed {
                rt.state.search_form.commit_chip_draft();
            }
            (committed, rt.state.submit_search(now))
        };
        match result {
            Ok(effects) => {
                self.cancel_aux_contexts();
                self.clear_active_overscroll();
                self.render_authenticated_workspace();
                self.execute_effects(effects, true);
            }
            Err(_) => {
                if committed_draft {
                    self.refresh_search_toolbar_only(Some("chip_draft"));
                } else {
                    self.refresh_validation_only();
                }
            }
        }
    }

    fn select_hit_index(&self, index: usize) {
        let effects = self.runtime.borrow_mut().state.select_hit(index);
        if !effects.is_empty() {
            self.cancel_aux_contexts();
        }
        if let Ok(Some(hits_pane)) = self.root.query_selector("[data-slot=\"hits-pane\"]") {
            let selected = self.runtime.borrow().state.hits.selected_index;
            patch_selected_hit(&hits_pane, selected);
        }
        if let Ok(Some(show_pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            let rt = self.runtime.borrow();
            render_show_into(
                &self.document,
                &show_pane,
                rt.state.show.as_ref(),
                true,
                rt.state.active_pane == ActivePane::Right,
                &rt.state.prefs.timezone,
                &self.time_fmt,
            );
        }
        self.execute_effects(effects, true);
    }

    fn search_load_more(&self) {
        self.clear_active_overscroll();
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected.topic_id();
            rt.state.hits.begin_load_more().map(|args| (topic, args))
        };
        let Some((topic, args)) = req else {
            return;
        };
        if let Ok(Some(footer)) = self.root.query_selector("[data-slot=\"hits-footer\"]") {
            let rt = self.runtime.borrow();
            render_hits_footer_into(&self.document, &footer, &rt.state);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(RequestSlot::Search, QueryPayload::Search { topic, args });
        }
    }

    fn submit_sessions_filter(&self) {
        let next_route = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected;
            match rt.state.sessions.to_route(topic, None) {
                Ok(route) => Ok(Route::Sessions(route)),
                Err(err) => {
                    rt.state.sessions.error = Some(crate::state::ViewError {
                        kind: crate::state::ViewErrorKind::Invalid,
                        message: err.to_string(),
                        can_retry: false,
                        can_restart_from_first_page: false,
                    });
                    Err(())
                }
            }
        };
        match next_route {
            Ok(route) => self.navigate_to(route, true),
            Err(()) => {
                if let Ok(Some(pane)) = self
                    .root
                    .query_selector("[data-slot=\"sessions-list-pane\"]")
                {
                    let rt = self.runtime.borrow();
                    render_sessions_list_into(&self.document, &pane, &rt.state, &self.time_fmt);
                }
            }
        }
    }

    fn sessions_load_more(&self) {
        self.clear_active_overscroll();
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected.topic_id();
            rt.state
                .sessions
                .begin_list_more()
                .map(|args| (topic, args))
        };
        let Some((topic, args)) = req else {
            return;
        };
        if let Ok(Some(footer)) = self.root.query_selector("[data-slot=\"sessions-footer\"]") {
            let rt = self.runtime.borrow();
            render_sessions_footer_into(&self.document, &footer, &rt.state);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(RequestSlot::Sessions, QueryPayload::Search { topic, args });
        }
    }

    fn toggle_session_kind(&self, kind: Kind) {
        let next_route = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected;
            let Some(reader) = &mut rt.state.sessions.reader else {
                return;
            };
            reader.toggle_kind(kind);
            Route::Session(reader.to_route(topic, None))
        };
        self.navigate_to(next_route, true);
    }

    fn session_load_more(&self) {
        self.clear_active_overscroll();
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected.topic_id();
            rt.state
                .sessions
                .reader
                .as_mut()
                .and_then(crate::state::SessionReaderState::begin_load_more)
                .map(|args| (topic, args))
        };
        let Some((topic, args)) = req else {
            return;
        };
        if let Ok(Some(footer)) = self
            .root
            .query_selector("[data-slot=\"session-reader-footer\"]")
            && let Some(reader) = &self.runtime.borrow().state.sessions.reader
        {
            render_session_reader_footer_into(&self.document, &footer, reader);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(RequestSlot::Session, QueryPayload::Search { topic, args });
        }
    }

    fn reload_session_reader(&self) {
        let route = {
            let rt = self.runtime.borrow();
            let topic = rt.state.topics.selected;
            rt.state
                .sessions
                .reader
                .as_ref()
                .map(|r| Route::Session(r.to_route(topic, None)))
        };
        if let Some(route) = route {
            self.navigate_to(route, true);
        }
    }

    pub(crate) fn cycle_session_entry(&self, entry_index: usize) {
        enum Outcome {
            Collapsed(bool),
            ExpandFull(
                Box<(
                    RequestSlot,
                    Option<taipe_core::log::TopicId>,
                    taipe_wire::query::ShowArgs,
                    Option<crate::state::SessionEntryItem>,
                )>,
            ),
            NoOp,
        }
        let outcome = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected;
            let Some(reader) = &mut rt.state.sessions.reader else {
                return;
            };
            let handle = reader.handle.clone();
            match reader.cycle_entry(entry_index) {
                SessionEntryToggle::Collapsed(collapsed) => Outcome::Collapsed(collapsed),
                SessionEntryToggle::ExpandFull(args) => {
                    let item = reader.entries.get(entry_index).cloned();
                    let slot = rt.state.alloc_auxiliary_slot();
                    rt.aux_contexts.insert(
                        slot,
                        AuxContext::SessionInlineExpand {
                            topic,
                            session_handle: handle,
                            entry_index,
                        },
                    );
                    Outcome::ExpandFull(Box::new((slot, topic.topic_id(), args, item)))
                }
                SessionEntryToggle::NoOp => Outcome::NoOp,
            }
        };
        match outcome {
            Outcome::Collapsed(collapsed) => {
                if let Ok(Some(pane)) = self
                    .root
                    .query_selector("[data-slot=\"session-reader-pane\"]")
                {
                    patch_session_entry_collapse(&pane, entry_index, collapsed);
                }
            }
            Outcome::ExpandFull(boxed) => {
                let (slot, topic, args, item) = *boxed;
                if let Some(item) = item
                    && let Ok(Some(pane)) = self
                        .root
                        .query_selector("[data-slot=\"session-reader-pane\"]")
                {
                    patch_session_entry_inline(&self.document, &pane, entry_index, &item);
                }
                if let Some(transport) = self.transport.borrow().as_ref() {
                    let _ = transport.enqueue(slot, QueryPayload::Show { topic, args });
                }
            }
            Outcome::NoOp => {}
        }
    }

    fn trigger_session_inline_expand(&self, entry_index: usize) {
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let topic = rt.state.topics.selected;
            let Some(reader) = &mut rt.state.sessions.reader else {
                return;
            };
            let handle = reader.handle.clone();
            let Some(args) = reader.begin_inline_expand(entry_index) else {
                return;
            };
            let item = reader.entries.get(entry_index).cloned();
            let slot = rt.state.alloc_auxiliary_slot();
            rt.aux_contexts.insert(
                slot,
                AuxContext::SessionInlineExpand {
                    topic,
                    session_handle: handle,
                    entry_index,
                },
            );
            (slot, topic.topic_id(), args, item)
        };
        let (slot, topic, args, item) = req;
        if let Some(item) = item
            && let Ok(Some(pane)) = self
                .root
                .query_selector("[data-slot=\"session-reader-pane\"]")
        {
            patch_session_entry_inline(&self.document, &pane, entry_index, &item);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(slot, QueryPayload::Show { topic, args });
        }
    }

    fn toggle_show_doc(&self, action_el: &Element, toggle: ShowDocToggle) {
        let Some(entry_ref) = action_el.get_attribute("data-entry-ref") else {
            return;
        };
        let Some(doc_index) = action_el
            .get_attribute("data-doc-index")
            .and_then(|s| s.parse::<u32>().ok())
        else {
            return;
        };
        let updated = {
            let mut rt = self.runtime.borrow_mut();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            let Some(entry) = show
                .entries
                .iter_mut()
                .find(|e| e.reference.eq_ignore_ascii_case(&entry_ref))
            else {
                return;
            };
            let Some(doc_state) = entry.docs.iter_mut().find(|d| d.doc_index == doc_index) else {
                return;
            };
            match toggle {
                ShowDocToggle::Collapse => doc_state.toggle_collapse(),
                ShowDocToggle::Pretty => doc_state.toggle_pretty_json(),
                ShowDocToggle::Wrap => doc_state.toggle_wrap(),
            }
            doc_state.clone()
        };
        if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            match toggle {
                ShowDocToggle::Collapse => {
                    patch_doc_collapse(&pane, &entry_ref, doc_index, updated.collapsed);
                }
                ShowDocToggle::Pretty => {
                    patch_doc_pretty(&pane, &entry_ref, doc_index, &updated);
                }
                ShowDocToggle::Wrap => {
                    patch_doc_wrap(&pane, &entry_ref, doc_index, updated.wrap);
                }
            }
        }
    }

    fn copy_show_doc_text(&self, action_el: &Element) {
        let Some(entry_ref) = action_el.get_attribute("data-entry-ref") else {
            return;
        };
        let Some(doc_index) = action_el
            .get_attribute("data-doc-index")
            .and_then(|s| s.parse::<u32>().ok())
        else {
            return;
        };
        let text = {
            let rt = self.runtime.borrow();
            rt.state
                .show
                .as_ref()
                .and_then(|show| {
                    show.entries
                        .iter()
                        .find(|e| e.reference.eq_ignore_ascii_case(&entry_ref))
                })
                .and_then(|entry| entry.docs.iter().find(|d| d.doc_index == doc_index))
                .map(|doc| doc.rendered_text().text.into_owned())
        };
        if let Some(text) = text {
            self.copy_text(&text, "Copied doc text");
        }
    }

    fn trigger_show_continuation(&self, entry_ref: &str) {
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            let topic = show.topic;
            let show_ref = show.requested_ref.clone();
            let Some(args) = show.begin_load_more_entry(entry_ref) else {
                return;
            };
            let Some(requested_from) = args.from else {
                return;
            };
            let canonical_ref = args.entry.clone();
            let slot = rt.state.alloc_auxiliary_slot();
            rt.aux_contexts.insert(
                slot,
                AuxContext::ShowContinuation {
                    topic,
                    show_ref,
                    entry_ref: canonical_ref.clone(),
                    requested_from,
                },
            );
            (slot, topic.topic_id(), args, canonical_ref)
        };
        let (slot, topic, args, canonical_ref) = req;
        if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            patch_entry_loading_more(&pane, &canonical_ref, true);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(slot, QueryPayload::Show { topic, args });
        }
    }

    fn trigger_show_context(&self, earlier: bool) {
        self.clear_active_overscroll();
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            let topic = show.topic;
            let show_ref = show.requested_ref.clone();
            let args = if earlier {
                show.begin_load_earlier()
            } else {
                show.begin_load_later()
            };
            let Some(args) = args else {
                return;
            };
            let slot = rt.state.alloc_auxiliary_slot();
            rt.aux_contexts.insert(
                slot,
                if earlier {
                    AuxContext::ShowEarlier { topic, show_ref }
                } else {
                    AuxContext::ShowLater { topic, show_ref }
                },
            );
            (slot, topic.topic_id(), args)
        };
        let (slot, topic, args) = req;
        if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]")
            && let Some(show) = &self.runtime.borrow().state.show
        {
            patch_context_loading(&self.document, &pane, show);
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(slot, QueryPayload::Show { topic, args });
        }
    }

    fn retry_show(&self) {
        let req = {
            let mut rt = self.runtime.borrow_mut();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            let topic = show.topic.topic_id();
            let args = show.initial_request();
            let in_split = matches!(rt.state.route, Route::Search(_));
            (topic, args, in_split)
        };
        self.cancel_aux_contexts();
        let (topic, args, in_split) = req;
        if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            let rt = self.runtime.borrow();
            render_show_into(
                &self.document,
                &pane,
                rt.state.show.as_ref(),
                in_split,
                rt.state.active_pane == ActivePane::Right,
                &rt.state.prefs.timezone,
                &self.time_fmt,
            );
        }
        if let Some(transport) = self.transport.borrow().as_ref() {
            let _ = transport.enqueue(RequestSlot::Show, QueryPayload::Show { topic, args });
        }
    }

    fn select_ambiguous(&self, action_el: &Element) {
        let target = match action_el.get_attribute("data-ambiguous-target").as_deref() {
            Some("search") => AmbiguousTarget::Search,
            Some("session") => AmbiguousTarget::Session,
            Some("show") => AmbiguousTarget::Show,
            _ => return,
        };
        let Some(idx) = parse_usize_attr(action_el, "data-candidate-index") else {
            return;
        };
        let now = self.now();
        let res = self
            .runtime
            .borrow_mut()
            .state
            .select_ambiguous_candidate(target, idx, now);
        if let Ok(effects) = res {
            if !effects.is_empty() {
                self.cancel_aux_contexts();
            }
            match target {
                AmbiguousTarget::Search => {
                    self.render_authenticated_workspace();
                }
                AmbiguousTarget::Session => {
                    if let Ok(Some(pane)) = self
                        .root
                        .query_selector("[data-slot=\"session-reader-pane\"]")
                    {
                        let rt = self.runtime.borrow();
                        render_session_reader_into(
                            &self.document,
                            &pane,
                            &rt.state,
                            rt.full_session_reader,
                            &self.time_fmt,
                        );
                    }
                }
                AmbiguousTarget::Show => {
                    let in_split = matches!(self.runtime.borrow().state.route, Route::Search(_));
                    if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
                        let rt = self.runtime.borrow();
                        render_show_into(
                            &self.document,
                            &pane,
                            rt.state.show.as_ref(),
                            in_split,
                            rt.state.active_pane == ActivePane::Right,
                            &rt.state.prefs.timezone,
                            &self.time_fmt,
                        );
                    }
                }
            }
            self.execute_effects(effects, true);
        }
    }
}

#[derive(Clone, Copy)]
enum FilterList {
    Exclude,
    Tool,
    IncludeSession,
    ExcludeSession,
}

#[derive(Clone, Copy)]
enum ShowDocToggle {
    Collapse,
    Pretty,
    Wrap,
}

fn pane_scroll_edges(pane: &Element) -> (bool, bool) {
    let scroll_top = js_sys::Reflect::get(pane, &wasm_bindgen::JsValue::from_str("scrollTop"))
        .ok()
        .and_then(|v| v.as_f64())
        .unwrap_or_else(|| f64::from(pane.scroll_top()));
    let client_h = f64::from(pane.client_height());
    let scroll_h = f64::from(pane.scroll_height());
    let at_top = scroll_top <= 2.0;
    let at_bottom = scroll_top + client_h >= scroll_h - 4.0;
    (at_top, at_bottom)
}

fn closest_scroll_pane(target: Option<web_sys::EventTarget>) -> Option<(Element, &'static str)> {
    let el = closest_with_attr(target, "data-slot")?;
    let mut cur = Some(el);
    while let Some(node) = cur {
        if let Some(slot) = node.get_attribute("data-slot") {
            let matched = match slot.as_str() {
                "show-pane" => Some("show-pane"),
                "hits-pane" => Some("hits-pane"),
                "sessions-list-pane" => Some("sessions-list-pane"),
                "session-reader-pane" => Some("session-reader-pane"),
                _ => None,
            };
            if let Some(found) = matched {
                return Some((node, found));
            }
        }
        cur = node
            .parent_element()
            .and_then(|p| p.closest("[data-slot]").ok().flatten());
    }
    None
}

fn parse_usize_attr(el: &Element, name: &str) -> Option<usize> {
    el.get_attribute(name)?.parse::<usize>().ok()
}
