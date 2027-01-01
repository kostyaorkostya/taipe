//! Thin `web-sys` DOM renderer, delegated event dispatch, surgical DOM
//! updates, and `#[wasm_bindgen]` browser bootstrap.

mod actions;
mod el;
pub mod time;
mod views;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::{Rc, Weak};

use jiff::Timestamp as JiffTimestamp;
use taipe_core::search::TextPosition;
use wasm_bindgen::prelude::*;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::{Document, EventTarget, HtmlElement, HtmlInputElement, Window};

use crate::dom::el::{
    CallbackTimerGuard, ListenerGuard, MediaQueryGuard, ToastTimerGuard, append, clear_children,
    el_class, el_text, load_prefs_from_storage, save_prefs_to_storage, set_attr,
    write_to_clipboard,
};
use crate::dom::time::LocalTimeFormatter;
use crate::dom::views::common::{render_retry_banner, update_all_timestamps};
use crate::dom::views::login::render_login;
use crate::dom::views::search::{
    append_hits_page, render_hits_into, render_search_into, render_search_toolbar_into,
    render_validation_into,
};
use crate::dom::views::sessions::{
    append_session_entries, append_sessions_page, patch_session_entry_inline,
    render_session_reader_into, render_sessions_into, render_sessions_list_into,
};
use crate::dom::views::show::{
    patch_context_loading, patch_earlier_entries, patch_entry_continuation, patch_later_entries,
    render_show_into,
};
use crate::dom::views::topbar::{
    TzPickerView, render_shortcuts_modal, render_top_bar, render_topic_selector_into,
    render_tz_options_into, render_tz_selector_into, update_connection_status_in,
};
use crate::format::TimezoneMode;
use crate::queue::{
    ConnectionPhase, DeliverError, QueryAnswer, QueryPayload, RequestSlot, RetryStatus,
};
use crate::route::{Route, RouteTopic};
use crate::state::{ActivePane, AppEffect, AppState, AuthState, OverscrollTracker};
use crate::transport::{QueryTransport, TransportError, TransportEvent};

thread_local! {
    static MOUNTED_APP: RefCell<Option<WebUiApp>> = const { RefCell::new(None) };
}

/// Mounts the Web UI onto `#taipe-app` (or `document.body`) using the browser
/// [`QueryTransport`].
///
/// # Errors
///
/// Returns a [`JsValue`] error if the browser window, document, mount element,
/// or same-origin WebSocket transport cannot be initialized.
#[wasm_bindgen]
pub fn boot() -> Result<(), JsValue> {
    let window = web_sys::window().ok_or_else(|| JsValue::from_str("window is unavailable"))?;
    let document = window
        .document()
        .ok_or_else(|| JsValue::from_str("document is unavailable"))?;
    let root = document
        .get_element_by_id("taipe-app")
        .and_then(|el| el.dyn_into::<HtmlElement>().ok())
        .or_else(|| document.body())
        .ok_or_else(|| JsValue::from_str("mount element #taipe-app is missing"))?;

    let app = WebUiApp::mount_browser(&root)?;
    MOUNTED_APP.with(|slot| {
        *slot.borrow_mut() = Some(app);
    });
    Ok(())
}

pub struct MountOptions {
    pub time_formatter: LocalTimeFormatter,
    pub now_fn: Box<dyn Fn() -> JiffTimestamp>,
    pub sync_location_hash: bool,
    pub initial_hash: Option<String>,
    pub apply_document_theme: bool,
}

impl Default for MountOptions {
    fn default() -> Self {
        Self {
            time_formatter: LocalTimeFormatter::browser(),
            now_fn: Box::new(browser_now),
            sync_location_hash: true,
            initial_hash: None,
            apply_document_theme: true,
        }
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "JS Date::now() epoch milliseconds fit i64"
)]
fn browser_now() -> JiffTimestamp {
    let ms = js_sys::Date::now();
    let millis = if ms.is_finite() { ms as i64 } else { 0 };
    JiffTimestamp::from_millisecond(millis).unwrap_or(JiffTimestamp::UNIX_EPOCH)
}

#[derive(Clone, Debug)]
pub(crate) enum AuxContext {
    ShowContinuation {
        topic: RouteTopic,
        show_ref: String,
        entry_ref: String,
        requested_from: TextPosition,
    },
    ShowEarlier {
        topic: RouteTopic,
        show_ref: String,
    },
    ShowLater {
        topic: RouteTopic,
        show_ref: String,
    },
    SessionInlineExpand {
        topic: RouteTopic,
        session_handle: String,
        entry_index: usize,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RenderedScreen {
    Login,
    Search,
    Sessions,
    Show,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "independent ephemeral UI toggle and pointer-drag flags"
)]
pub(crate) struct UiRuntime {
    pub state: AppState,
    pub system_prefers_dark: bool,
    pub topic_menu_open: bool,
    pub tz_menu_open: bool,
    pub tz_filter: String,
    pub tz_error: Option<String>,
    pub full_session_reader: bool,
    pub jump_input: String,
    pub jump_error: Option<String>,
    pub manual_topic_error: Option<String>,
    pub active_retry: Option<RetryStatus>,
    pub last_copied: Option<String>,
    pub last_written_hash: String,
    pub rendered_screen: Option<RenderedScreen>,
    pub topics_loading_more: bool,
    pub aux_contexts: BTreeMap<RequestSlot, AuxContext>,
    pub dragging_split: bool,
    pub overscroll: OverscrollTracker,
    pub overscroll_timer: Option<CallbackTimerGuard>,
    pub toast_timer: Option<ToastTimerGuard>,
    pub toast_seq: u64,
}

impl UiRuntime {
    pub(crate) fn reset_session_ephemeral(&mut self) {
        self.active_retry = None;
        self.aux_contexts.clear();
        self.topic_menu_open = false;
        self.tz_menu_open = false;
        self.tz_filter.clear();
        self.tz_error = None;
        self.full_session_reader = false;
        self.jump_input.clear();
        self.jump_error = None;
        self.manual_topic_error = None;
        self.last_copied = None;
        self.topics_loading_more = false;
        self.dragging_split = false;
        self.overscroll = OverscrollTracker::default();
        self.overscroll_timer = None;
        self.toast_timer = None;
        self.toast_seq = self.toast_seq.wrapping_add(1);
    }
}

pub(crate) struct AppInner {
    pub self_weak: Weak<AppInner>,
    pub window: Window,
    pub document: Document,
    pub root: HtmlElement,
    pub time_fmt: LocalTimeFormatter,
    pub supported_time_zones: Vec<String>,
    pub now_fn: Box<dyn Fn() -> JiffTimestamp>,
    pub sync_location_hash: bool,
    pub apply_document_theme: bool,
    pub transport: RefCell<Option<QueryTransport>>,
    pub runtime: RefCell<UiRuntime>,
    pub unmounted: Cell<bool>,
}

/// Mounted Web UI application handle owning all DOM and window listeners and
/// detaching them cleanly on `Drop`.
pub struct WebUiApp {
    inner: Rc<AppInner>,
    _listeners: Vec<ListenerGuard>,
    _media_query: Option<MediaQueryGuard>,
}

impl WebUiApp {
    /// Mounts the Web UI onto `root` using the browser WebSocket transport.
    ///
    /// # Errors
    ///
    /// Returns a [`JsValue`] error if the browser environment or transport
    /// cannot be initialized.
    pub fn mount_browser(root: &HtmlElement) -> Result<Self, JsValue> {
        Self::mount(root, QueryTransport::browser, MountOptions::default())
    }

    /// Mounts the Web UI onto `root` with a custom transport factory and
    /// [`MountOptions`].
    ///
    /// # Errors
    ///
    /// Returns a [`JsValue`] error if `window`, `document`, event listeners, or
    /// the transport fail to initialize.
    pub fn mount<F>(
        root: &HtmlElement,
        make_transport: F,
        options: MountOptions,
    ) -> Result<Self, JsValue>
    where
        F: FnOnce(Box<dyn Fn(TransportEvent)>) -> Result<QueryTransport, TransportError>,
    {
        let window = web_sys::window().ok_or_else(|| JsValue::from_str("window is unavailable"))?;
        let document = window
            .document()
            .ok_or_else(|| JsValue::from_str("document is unavailable"))?;

        let mut prefs = load_prefs_from_storage(&window);
        if let TimezoneMode::Named(zone) = &prefs.timezone
            && !options.time_formatter.is_valid_time_zone(zone)
        {
            prefs.timezone = TimezoneMode::Local;
        }
        let supported_time_zones = LocalTimeFormatter::supported_time_zones();
        let initial_hash = options.initial_hash.unwrap_or_else(|| {
            if options.sync_location_hash {
                window.location().hash().unwrap_or_default()
            } else {
                String::new()
            }
        });
        let initial_route = Route::from_hash(&initial_hash).unwrap_or_default();
        let initial_written_hash = initial_route.to_hash();
        let state = AppState::new(prefs, initial_route);

        let media_query_list = window
            .match_media("(prefers-color-scheme: dark)")
            .ok()
            .flatten();
        let system_prefers_dark = media_query_list
            .as_ref()
            .is_some_and(web_sys::MediaQueryList::matches);

        let inner = Rc::new_cyclic(|weak| AppInner {
            self_weak: Weak::clone(weak),
            window: window.clone(),
            document,
            root: root.clone(),
            time_fmt: options.time_formatter,
            supported_time_zones,
            now_fn: options.now_fn,
            sync_location_hash: options.sync_location_hash,
            apply_document_theme: options.apply_document_theme,
            transport: RefCell::new(None),
            runtime: RefCell::new(UiRuntime {
                state,
                system_prefers_dark,
                topic_menu_open: false,
                tz_menu_open: false,
                tz_filter: String::new(),
                tz_error: None,
                full_session_reader: false,
                jump_input: String::new(),
                jump_error: None,
                manual_topic_error: None,
                active_retry: None,
                last_copied: None,
                last_written_hash: initial_written_hash,
                rendered_screen: None,
                topics_loading_more: false,
                aux_contexts: BTreeMap::new(),
                dragging_split: false,
                overscroll: OverscrollTracker::default(),
                overscroll_timer: None,
                toast_timer: None,
                toast_seq: 0,
            }),
            unmounted: Cell::new(false),
        });

        let weak_for_transport = Rc::downgrade(&inner);
        let transport = make_transport(Box::new(move |ev| {
            if let Some(app) = weak_for_transport.upgrade()
                && !app.unmounted.get()
            {
                app.on_transport_event(ev);
            }
        }))
        .map_err(|err| JsValue::from_str(&err.to_string()))?;
        *inner.transport.borrow_mut() = Some(transport);

        let listeners = Self::attach_listeners(&inner, &window, root)?;

        let media_query = if let Some(mql) = media_query_list {
            let weak = Rc::downgrade(&inner);
            MediaQueryGuard::attach(mql, move |matches| {
                if let Some(app) = weak.upgrade()
                    && !app.unmounted.get()
                {
                    app.on_system_theme_changed(matches);
                }
            })
            .ok()
        } else {
            None
        };

        inner.render_full();

        Ok(Self {
            inner,
            _listeners: listeners,
            _media_query: media_query,
        })
    }

    fn attach_listeners(
        inner: &Rc<AppInner>,
        window: &Window,
        root: &HtmlElement,
    ) -> Result<Vec<ListenerGuard>, JsValue> {
        let root_target: &EventTarget = root.as_ref();
        let win_target: &EventTarget = window.as_ref();
        let mut guards = Vec::with_capacity(9);

        guards.push(Self::bind_root(inner, root_target, "click", |app, ev| {
            app.on_click(&ev);
        })?);
        guards.push(Self::bind_root(inner, root_target, "submit", |app, ev| {
            app.on_submit(&ev);
        })?);
        guards.push(Self::bind_root(inner, root_target, "input", |app, ev| {
            app.on_input(&ev);
        })?);
        guards.push(Self::bind_root(inner, root_target, "change", |app, ev| {
            app.on_change(&ev);
        })?);
        guards.push(Self::bind_root(
            inner,
            root_target,
            "pointerdown",
            |app, ev| {
                app.on_pointer_down(&ev);
            },
        )?);
        guards.push(Self::bind_root(
            inner,
            root_target,
            "pointermove",
            |app, ev| {
                app.on_pointer_move(&ev);
            },
        )?);
        guards.push(Self::bind_root(
            inner,
            root_target,
            "pointerup",
            |app, ev| {
                app.on_pointer_up(&ev);
            },
        )?);
        guards.push(Self::bind_root(
            inner,
            root_target,
            "pointercancel",
            |app, ev| {
                app.on_pointer_up(&ev);
            },
        )?);
        guards.push(Self::bind_passive(
            inner,
            root_target,
            "wheel",
            false,
            |app, ev| {
                app.on_wheel(&ev);
            },
        )?);
        guards.push(Self::bind_passive(
            inner,
            root_target,
            "scroll",
            true,
            |app, ev| {
                app.on_scroll(&ev);
            },
        )?);

        guards.push(Self::bind_root(inner, win_target, "keydown", |app, ev| {
            app.on_keydown(&ev);
        })?);

        if inner.sync_location_hash {
            guards.push(Self::bind_root(
                inner,
                win_target,
                "hashchange",
                |app, _ev| {
                    app.on_hash_change();
                },
            )?);
        }

        Ok(guards)
    }

    fn bind_root<F>(
        inner: &Rc<AppInner>,
        target: &EventTarget,
        event_type: &'static str,
        mut cb: F,
    ) -> Result<ListenerGuard, JsValue>
    where
        F: FnMut(&Rc<AppInner>, web_sys::Event) + 'static,
    {
        let weak: Weak<AppInner> = Rc::downgrade(inner);
        ListenerGuard::attach(target, event_type, move |ev| {
            if let Some(app) = weak.upgrade()
                && !app.unmounted.get()
            {
                cb(&app, ev);
            }
        })
    }

    fn bind_passive<F>(
        inner: &Rc<AppInner>,
        target: &EventTarget,
        event_type: &'static str,
        capture: bool,
        mut cb: F,
    ) -> Result<ListenerGuard, JsValue>
    where
        F: FnMut(&Rc<AppInner>, web_sys::Event) + 'static,
    {
        let weak: Weak<AppInner> = Rc::downgrade(inner);
        ListenerGuard::attach_passive(target, event_type, capture, move |ev| {
            if let Some(app) = weak.upgrade()
                && !app.unmounted.get()
            {
                cb(&app, ev);
            }
        })
    }

    pub fn last_copied_text(&self) -> Option<String> {
        self.inner.runtime.borrow().last_copied.clone()
    }

    pub fn current_hash(&self) -> String {
        self.inner.runtime.borrow().state.route.to_hash()
    }

    pub fn is_authenticated(&self) -> bool {
        self.inner.runtime.borrow().state.auth.is_authenticated()
    }
}

impl Drop for WebUiApp {
    fn drop(&mut self) {
        self.inner.unmounted.set(true);
        let mut rt = self.inner.runtime.borrow_mut();
        rt.toast_timer = None;
        rt.overscroll_timer = None;
        drop(rt);
        let _ = self.inner.transport.borrow_mut().take();
    }
}

impl AppInner {
    pub(crate) fn now(&self) -> JiffTimestamp {
        (self.now_fn)()
    }

    pub(crate) fn apply_theme_attrs(&self) {
        let (theme, system_dark) = {
            let rt = self.runtime.borrow();
            (rt.state.prefs.theme, rt.system_prefers_dark)
        };
        let resolved = if theme.is_dark(system_dark) {
            "dark"
        } else {
            "light"
        };
        if let Ok(Some(shell)) = self.root.query_selector(".taipe-shell") {
            set_attr(&shell, "data-theme", resolved);
        }
        if self.apply_document_theme
            && let Some(doc_el) = self.document.document_element()
        {
            set_attr(&doc_el, "data-theme", resolved);
        }
    }

    fn on_system_theme_changed(&self, prefers_dark: bool) {
        self.runtime.borrow_mut().system_prefers_dark = prefers_dark;
        self.apply_theme_attrs();
    }

    fn on_hash_change(&self) {
        let hash = self.window.location().hash().unwrap_or_default();
        if hash == self.runtime.borrow().last_written_hash {
            return;
        }
        if let Ok(route) = Route::from_hash(&hash) {
            self.navigate_to(route, false);
        }
    }

    pub(crate) fn navigate_to(&self, route: Route, write_hash: bool) {
        let now = self.now();
        self.cancel_aux_contexts();
        let effects = {
            let mut rt = self.runtime.borrow_mut();
            rt.topic_menu_open = false;
            rt.tz_menu_open = false;
            rt.tz_filter.clear();
            rt.tz_error = None;
            rt.overscroll = OverscrollTracker::default();
            rt.overscroll_timer = None;
            if !matches!(route, Route::Session(_)) {
                rt.full_session_reader = false;
            }
            rt.state.navigate(route, now)
        };
        self.execute_effects(effects, write_hash);
        self.refresh_tz_selector_only();
        self.render_authenticated_workspace();
    }

    pub(crate) fn render_full(&self) {
        clear_children(&self.root);
        let shell = el_class(&self.document, "div", "taipe-shell");
        let authed = self.runtime.borrow().state.auth.is_authenticated();

        if !authed {
            let auth = self.runtime.borrow().state.auth.clone();
            append(&shell, &render_login(&self.document, &auth));
            append(&self.root, &shell);
            self.runtime.borrow_mut().rendered_screen = Some(RenderedScreen::Login);
            self.apply_theme_attrs();
            return;
        }

        let top_host = el_class(&self.document, "div", "");
        set_attr(&top_host, "data-slot", "top-bar-host");
        {
            let rt = self.runtime.borrow();
            let now_ms = self.now().as_millisecond();
            let tz_picker = TzPickerView {
                open: rt.tz_menu_open,
                filter: &rt.tz_filter,
                error: rt.tz_error.as_deref(),
                supported_zones: &self.supported_time_zones,
                time_fmt: &self.time_fmt,
                now_ms,
            };
            append(
                &top_host,
                &render_top_bar(
                    &self.document,
                    &rt.state,
                    rt.topic_menu_open,
                    &tz_picker,
                    &rt.jump_input,
                    rt.jump_error.as_deref(),
                    rt.manual_topic_error.as_deref(),
                ),
            );
        }
        append(&shell, &top_host);

        let retry_host = el_class(&self.document, "div", "retry-banner-host");
        set_attr(&retry_host, "data-slot", "retry-banner-host");
        let retry = self.runtime.borrow().active_retry;
        render_retry_banner(&self.document, &retry_host, retry);
        append(&shell, &retry_host);

        let workspace = el_class(&self.document, "main", "workspace");
        set_attr(&workspace, "data-slot", "workspace");
        append(&shell, &workspace);

        let modal_open = self.runtime.borrow().state.shortcuts_modal_open;
        append(&shell, &render_shortcuts_modal(&self.document, modal_open));

        let toast_host = el_class(&self.document, "div", "toast-host");
        set_attr(&toast_host, "data-slot", "toast-host");
        append(&shell, &toast_host);

        append(&self.root, &shell);
        self.runtime.borrow_mut().rendered_screen = None;
        self.apply_theme_attrs();
        self.render_authenticated_workspace();
    }

    pub(crate) fn render_authenticated_workspace(&self) {
        if !self.runtime.borrow().state.auth.is_authenticated() {
            self.render_full();
            return;
        }
        if self.runtime.borrow().rendered_screen == Some(RenderedScreen::Login)
            || self
                .root
                .query_selector("[data-slot=\"workspace\"]")
                .ok()
                .flatten()
                .is_none()
        {
            self.render_full();
            return;
        }

        self.refresh_top_bar_tabs_and_topics();

        let Ok(Some(workspace)) = self.root.query_selector("[data-slot=\"workspace\"]") else {
            return;
        };
        let now = self.now();
        let (screen, full_reader) = {
            let rt = self.runtime.borrow();
            let screen = match rt.state.route {
                Route::Search(_) => RenderedScreen::Search,
                Route::Sessions(_) | Route::Session(_) => RenderedScreen::Sessions,
                Route::Show(_) => RenderedScreen::Show,
            };
            (screen, rt.full_session_reader)
        };

        {
            let rt = self.runtime.borrow();
            match screen {
                RenderedScreen::Search => {
                    render_search_into(&self.document, &workspace, &rt.state, &self.time_fmt, now);
                }
                RenderedScreen::Sessions => {
                    render_sessions_into(
                        &self.document,
                        &workspace,
                        &rt.state,
                        full_reader,
                        &self.time_fmt,
                    );
                }
                RenderedScreen::Show => {
                    clear_children(&workspace);
                    let pane = el_class(&self.document, "div", "full-show-pane");
                    set_attr(&pane, "data-slot", "show-pane");
                    render_show_into(
                        &self.document,
                        &pane,
                        rt.state.show.as_ref(),
                        false,
                        rt.state.active_pane == ActivePane::Right,
                        &rt.state.prefs.timezone,
                        &self.time_fmt,
                    );
                    append(&workspace, &pane);
                }
                RenderedScreen::Login => {}
            }
        }
        self.runtime.borrow_mut().rendered_screen = Some(screen);
    }

    pub(crate) fn refresh_top_bar_tabs_and_topics(&self) {
        let Ok(Some(top_host)) = self.root.query_selector("[data-slot=\"top-bar-host\"]") else {
            return;
        };
        let rt = self.runtime.borrow();
        let is_search = matches!(rt.state.route, Route::Search(_) | Route::Show(_));
        let is_sessions = matches!(rt.state.route, Route::Sessions(_) | Route::Session(_));

        if let Ok(Some(btn)) = top_host.query_selector("[data-action=\"tab-search\"]") {
            el::toggle_class(&btn, "is-active", is_search);
            set_attr(
                &btn,
                "aria-pressed",
                if is_search { "true" } else { "false" },
            );
        }
        if let Ok(Some(btn)) = top_host.query_selector("[data-action=\"tab-sessions\"]") {
            el::toggle_class(&btn, "is-active", is_sessions);
            set_attr(
                &btn,
                "aria-pressed",
                if is_sessions { "true" } else { "false" },
            );
        }
        if let Ok(Some(topic_host)) = top_host.query_selector("[data-slot=\"topic-selector\"]") {
            render_topic_selector_into(
                &self.document,
                &topic_host,
                &rt.state,
                rt.topic_menu_open,
                rt.manual_topic_error.as_deref(),
            );
        }
    }

    pub(crate) fn refresh_topic_selector_only(&self) {
        if let Ok(Some(topic_host)) = self.root.query_selector("[data-slot=\"topic-selector\"]") {
            let rt = self.runtime.borrow();
            render_topic_selector_into(
                &self.document,
                &topic_host,
                &rt.state,
                rt.topic_menu_open,
                rt.manual_topic_error.as_deref(),
            );
        }
    }

    pub(crate) fn refresh_tz_selector_only(&self) {
        if let Ok(Some(tz_host)) = self.root.query_selector("[data-slot=\"tz-selector\"]") {
            let rt = self.runtime.borrow();
            let now_ms = self.now().as_millisecond();
            let picker = TzPickerView {
                open: rt.tz_menu_open,
                filter: &rt.tz_filter,
                error: rt.tz_error.as_deref(),
                supported_zones: &self.supported_time_zones,
                time_fmt: &self.time_fmt,
                now_ms,
            };
            render_tz_selector_into(&self.document, &tz_host, &rt.state.prefs.timezone, &picker);
        }
    }

    pub(crate) fn refresh_tz_options_only(&self) {
        if let Ok(Some(opts_host)) = self.root.query_selector("[data-slot=\"tz-options\"]") {
            let rt = self.runtime.borrow();
            render_tz_options_into(
                &self.document,
                &opts_host,
                &rt.state.prefs.timezone,
                &rt.tz_filter,
                &self.supported_time_zones,
                &self.time_fmt,
            );
        }
        if let Ok(Some(err_el)) = self.root.query_selector("[data-slot=\"tz-error\"]") {
            let rt = self.runtime.borrow();
            err_el.set_text_content(Some(rt.tz_error.as_deref().unwrap_or("")));
        }
    }

    pub(crate) fn refresh_shortcuts_modal_only(&self) {
        let open = self.runtime.borrow().state.shortcuts_modal_open;
        if let Ok(Some(backdrop)) = self.root.query_selector("[data-slot=\"shortcuts-modal\"]") {
            if open {
                let _ = backdrop.remove_attribute("hidden");
            } else {
                set_attr(&backdrop, "hidden", "");
            }
            if let Ok(Some(dialog)) = backdrop.query_selector("dialog") {
                if open {
                    set_attr(&dialog, "open", "");
                } else {
                    let _ = dialog.remove_attribute("open");
                }
            }
        }
    }

    pub(crate) fn refresh_validation_only(&self) {
        if let Ok(Some(host)) = self
            .root
            .query_selector("[data-slot=\"search-validation-host\"]")
        {
            let rt = self.runtime.borrow();
            render_validation_into(&self.document, &host, &rt.state, self.now());
        }
    }

    pub(crate) fn refresh_search_toolbar_only(&self, clear_input: Option<&str>) {
        let Ok(Some(toolbar)) = self.root.query_selector("[data-slot=\"search-toolbar\"]") else {
            return;
        };
        let preserved_names = ["filter_exclude", "filter_tool", "filter_session"];
        let mut preserved = Vec::new();
        for name in preserved_names {
            if clear_input == Some(name) {
                continue;
            }
            if let Ok(Some(el)) = toolbar.query_selector(&format!("input[name=\"{name}\"]"))
                && let Ok(inp) = el.dyn_into::<HtmlInputElement>()
            {
                let val = inp.value();
                if !val.is_empty() {
                    preserved.push((name, val));
                }
            }
        }
        {
            let rt = self.runtime.borrow();
            render_search_toolbar_into(&self.document, &toolbar, &rt.state, self.now());
        }
        for (name, val) in preserved {
            if let Ok(Some(el)) = toolbar.query_selector(&format!("input[name=\"{name}\"]"))
                && let Ok(inp) = el.dyn_into::<HtmlInputElement>()
            {
                inp.set_value(&val);
            }
        }
    }

    pub(crate) fn show_toast(&self, label: &str) {
        const TOAST_DISMISS_MS: i32 = 3_000;
        {
            let mut rt = self.runtime.borrow_mut();
            rt.toast_seq = rt.toast_seq.wrapping_add(1);
        }
        if let Ok(Some(host)) = self.root.query_selector("[data-slot=\"toast-host\"]") {
            clear_children(&host);
            let pill = el_text(&self.document, "div", "toast-pill", label);
            set_attr(&pill, "role", "status");
            append(&host, &pill);
            let timer = ToastTimerGuard::schedule(&self.window, TOAST_DISMISS_MS, host);
            self.runtime.borrow_mut().toast_timer = Some(timer);
        }
    }

    pub(crate) fn copy_text(&self, text: &str, label: &str) {
        let seq = {
            let mut rt = self.runtime.borrow_mut();
            rt.last_copied = Some(text.to_owned());
            rt.toast_seq = rt.toast_seq.wrapping_add(1);
            rt.toast_seq
        };
        let Some(promise) = write_to_clipboard(&self.window, text) else {
            self.show_toast("Clipboard unavailable (requires HTTPS or localhost)");
            return;
        };
        let weak = Weak::clone(&self.self_weak);
        let label = label.to_owned();
        spawn_local(async move {
            let result = JsFuture::from(promise).await;
            let Some(app) = weak.upgrade() else {
                return;
            };
            if app.unmounted.get() {
                return;
            }
            {
                let rt = app.runtime.borrow();
                if rt.toast_seq != seq || !rt.state.auth.is_authenticated() {
                    return;
                }
            }
            match result {
                Ok(_) => app.show_toast(&label),
                Err(_) => app.show_toast("Copy failed (clipboard permission denied)"),
            }
        });
    }

    pub(crate) fn cancel_aux_contexts(&self) {
        let slots: Vec<RequestSlot> = {
            let mut rt = self.runtime.borrow_mut();
            if rt.aux_contexts.is_empty() {
                return;
            }
            let slots = rt.aux_contexts.keys().copied().collect();
            rt.aux_contexts.clear();
            slots
        };
        if let Some(transport) = self.transport.borrow().as_ref() {
            for slot in slots {
                transport.cancel_slot(slot);
            }
        }
    }

    pub(crate) fn execute_effects(&self, effects: Vec<AppEffect>, write_hash: bool) {
        for effect in effects {
            match effect {
                AppEffect::SetHash(hash) => {
                    self.runtime
                        .borrow_mut()
                        .last_written_hash
                        .clone_from(&hash);
                    if write_hash && self.sync_location_hash {
                        let current = self.window.location().hash().unwrap_or_default();
                        if current != hash {
                            let _ = self.window.location().set_hash(&hash);
                        }
                    }
                }
                AppEffect::SavePrefs(json) => {
                    save_prefs_to_storage(&self.window, &json);
                }
                AppEffect::Enqueue { slot, payload } => {
                    if let RequestSlot::Auxiliary(_) = slot
                        && let QueryPayload::Show { args, .. } = payload.as_ref()
                    {
                        let mut rt = self.runtime.borrow_mut();
                        if let Some(show) = &rt.state.show {
                            let topic = show.topic;
                            let show_ref = show.requested_ref.clone();
                            if args.before > 0 && args.after == 0 {
                                rt.aux_contexts
                                    .insert(slot, AuxContext::ShowEarlier { topic, show_ref });
                            } else if args.after > 0 && args.before == 0 {
                                rt.aux_contexts
                                    .insert(slot, AuxContext::ShowLater { topic, show_ref });
                            }
                        }
                    }
                    let req_id = self
                        .transport
                        .borrow()
                        .as_ref()
                        .and_then(|t| t.enqueue(slot, *payload).ok());
                    let _ = req_id;
                }
                AppEffect::CancelSlot(slot) => {
                    if let Some(transport) = self.transport.borrow().as_ref() {
                        transport.cancel_slot(slot);
                    }
                }
                AppEffect::DisconnectTransport => {
                    if let Some(transport) = self.transport.borrow().as_ref() {
                        transport.disconnect();
                    }
                }
                AppEffect::FocusSearchInput => {
                    if let Ok(Some(el)) = self
                        .root
                        .query_selector("[data-role=\"search-query-input\"]")
                    {
                        if let Ok(html) = el.clone().dyn_into::<HtmlElement>() {
                            let _ = html.focus();
                        }
                        if let Ok(inp) = el.dyn_into::<HtmlInputElement>() {
                            inp.select();
                        }
                    }
                }
                AppEffect::FocusJumpInput => {
                    if let Ok(Some(el)) = self.root.query_selector("[data-role=\"jump-input\"]")
                        && let Ok(html) = el.dyn_into::<HtmlElement>()
                    {
                        let _ = html.focus();
                    }
                }
                AppEffect::CopyToClipboard(text) => {
                    self.copy_text(&text, "Copied CLI command");
                }
            }
        }
    }

    pub(crate) fn on_transport_event(&self, event: TransportEvent) {
        match event {
            TransportEvent::Authenticated => {
                let now = self.now();
                let effects = {
                    let mut rt = self.runtime.borrow_mut();
                    rt.active_retry = None;
                    rt.topics_loading_more = false;
                    rt.state.on_authenticated(now)
                };
                self.render_full();
                self.execute_effects(effects, true);
            }
            TransportEvent::AuthFailed(msg) => {
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.active_retry = None;
                    rt.state.on_sign_in_failed(msg);
                }
                self.render_full();
            }
            TransportEvent::Disconnected => {
                let was_authed = self.runtime.borrow().state.auth.is_authenticated();
                {
                    let mut rt = self.runtime.borrow_mut();
                    rt.reset_session_ephemeral();
                    if was_authed {
                        let _ = rt.state.disconnect();
                    }
                }
                self.render_full();
            }
            TransportEvent::StatusChanged {
                phase,
                active_retry,
            } => {
                self.on_status_changed(phase, active_retry);
            }
            TransportEvent::Deliver { slot, outcome, .. } => {
                self.on_deliver(slot, outcome);
            }
        }
    }

    fn on_status_changed(&self, phase: ConnectionPhase, active_retry: Option<RetryStatus>) {
        let status = {
            let mut rt = self.runtime.borrow_mut();
            rt.active_retry = active_retry;
            rt.state
                .sync_connection_status(phase, active_retry.is_some());
            match rt.state.auth {
                AuthState::Authenticated { status } => Some(status),
                _ => None,
            }
        };
        if let Some(status) = status {
            update_connection_status_in(&self.root, status);
        }
        if let Ok(Some(host)) = self
            .root
            .query_selector("[data-slot=\"retry-banner-host\"]")
        {
            render_retry_banner(&self.document, &host, active_retry);
        }
    }

    fn on_deliver(&self, slot: RequestSlot, outcome: Result<QueryAnswer, DeliverError>) {
        if !self.runtime.borrow().state.auth.is_authenticated() {
            return;
        }
        match slot {
            RequestSlot::Topics => self.on_topics_deliver(outcome),
            RequestSlot::Search => self.on_search_deliver(outcome),
            RequestSlot::Sessions => self.on_sessions_deliver(outcome),
            RequestSlot::Session => self.on_session_deliver(outcome),
            RequestSlot::Show => self.on_show_deliver(outcome),
            RequestSlot::Auxiliary(_) => self.on_aux_deliver(slot, outcome),
        }
    }

    fn on_topics_deliver(&self, outcome: Result<QueryAnswer, DeliverError>) {
        let now = self.now();
        let (effects, topic_changed) = {
            let mut rt = self.runtime.borrow_mut();
            let append = std::mem::replace(&mut rt.topics_loading_more, false);
            let prev = rt.state.topics.selected;
            let effects = match outcome {
                Ok(QueryAnswer::List(page)) => rt.state.on_topics_page(page, append, now),
                Ok(_) => Vec::new(),
                Err(err) => {
                    rt.state.on_topics_error(&err);
                    Vec::new()
                }
            };
            (effects, prev != rt.state.topics.selected)
        };
        if topic_changed {
            self.cancel_aux_contexts();
        }
        self.execute_effects(effects, true);
        if topic_changed {
            self.render_authenticated_workspace();
        } else {
            self.refresh_topic_selector_only();
        }
    }

    fn on_search_deliver(&self, outcome: Result<QueryAnswer, DeliverError>) {
        let (effects, is_load_more, prev_len) = {
            let mut rt = self.runtime.borrow_mut();
            let is_load_more = rt.state.hits.loading_more;
            let prev_len = rt.state.hits.hits.len();
            let effects = match outcome {
                Ok(QueryAnswer::Search(page)) => rt.state.on_search_page(page, is_load_more),
                Ok(_) => Vec::new(),
                Err(err) => {
                    rt.state.on_search_error(&err);
                    Vec::new()
                }
            };
            (effects, is_load_more, prev_len)
        };

        if let Ok(Some(hits_pane)) = self.root.query_selector("[data-slot=\"hits-pane\"]") {
            let rt = self.runtime.borrow();
            if is_load_more && rt.state.hits.error.is_none() && rt.state.hits.ambiguous.is_none() {
                append_hits_page(
                    &self.document,
                    &hits_pane,
                    &rt.state,
                    prev_len,
                    &self.time_fmt,
                );
            } else {
                render_hits_into(&self.document, &hits_pane, &rt.state, &self.time_fmt);
            }
        }
        if !is_load_more
            && let Ok(Some(show_pane)) = self.root.query_selector("[data-slot=\"show-pane\"]")
        {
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
        if !is_load_more && !effects.is_empty() {
            self.cancel_aux_contexts();
        }
        self.execute_effects(effects, true);
    }

    fn on_sessions_deliver(&self, outcome: Result<QueryAnswer, DeliverError>) {
        let (is_load_more, prev_len) = {
            let mut rt = self.runtime.borrow_mut();
            let is_load_more = rt.state.sessions.loading_more;
            let prev_len = rt.state.sessions.sessions.len();
            match outcome {
                Ok(QueryAnswer::Search(page)) => {
                    if is_load_more {
                        rt.state.sessions.apply_list_next_page(page);
                    } else {
                        rt.state.sessions.apply_list_first_page(page);
                    }
                }
                Ok(_) => {}
                Err(err) => rt.state.on_sessions_error(&err),
            }
            (is_load_more, prev_len)
        };

        if let Ok(Some(pane)) = self
            .root
            .query_selector("[data-slot=\"sessions-list-pane\"]")
        {
            let rt = self.runtime.borrow();
            if is_load_more && rt.state.sessions.error.is_none() {
                append_sessions_page(&self.document, &pane, &rt.state, prev_len, &self.time_fmt);
            } else {
                render_sessions_list_into(&self.document, &pane, &rt.state, &self.time_fmt);
            }
        }
    }

    fn on_session_deliver(&self, outcome: Result<QueryAnswer, DeliverError>) {
        let (is_load_more, prev_len) = {
            let mut rt = self.runtime.borrow_mut();
            let is_load_more = rt
                .state
                .sessions
                .reader
                .as_ref()
                .is_some_and(|r| r.loading_more);
            let prev_len = rt
                .state
                .sessions
                .reader
                .as_ref()
                .map_or(0, |r| r.entries.len());
            match outcome {
                Ok(QueryAnswer::Search(page)) => {
                    let prefs = rt.state.prefs.clone();
                    let focus_right = rt.state.active_pane == ActivePane::Right;
                    if let Some(reader) = &mut rt.state.sessions.reader {
                        if is_load_more {
                            reader.apply_next_page(page, &prefs);
                        } else {
                            reader.apply_first_page(page, &prefs);
                            if focus_right {
                                let _ = reader.focus_initial_entry();
                            }
                        }
                    }
                }
                Ok(_) => {}
                Err(err) => rt.state.on_session_error(&err),
            }
            (is_load_more, prev_len)
        };

        if let Ok(Some(pane)) = self
            .root
            .query_selector("[data-slot=\"session-reader-pane\"]")
        {
            let rt = self.runtime.borrow();
            if is_load_more
                && let Some(reader) = &rt.state.sessions.reader
                && reader.error.is_none()
                && reader.ambiguous.is_none()
            {
                append_session_entries(
                    &self.document,
                    &pane,
                    reader,
                    prev_len,
                    &rt.state.prefs.timezone,
                    &self.time_fmt,
                );
            } else {
                render_session_reader_into(
                    &self.document,
                    &pane,
                    &rt.state,
                    rt.full_session_reader,
                    &self.time_fmt,
                );
            }
        }
    }

    fn on_show_deliver(&self, outcome: Result<QueryAnswer, DeliverError>) {
        let in_split = {
            let mut rt = self.runtime.borrow_mut();
            match outcome {
                Ok(QueryAnswer::Show(shown)) => rt.state.apply_show_initial(shown),
                Ok(_) => {}
                Err(err) => rt.state.on_show_error(&err),
            }
            matches!(rt.state.route, Route::Search(_))
        };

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

    fn on_aux_deliver(&self, slot: RequestSlot, outcome: Result<QueryAnswer, DeliverError>) {
        let Some(ctx) = self.runtime.borrow_mut().aux_contexts.remove(&slot) else {
            return;
        };
        match ctx {
            AuxContext::ShowContinuation {
                topic,
                show_ref,
                entry_ref,
                requested_from,
            } => self.deliver_show_continuation(
                topic,
                &show_ref,
                &entry_ref,
                requested_from,
                outcome,
            ),
            AuxContext::ShowEarlier { topic, show_ref } => {
                self.deliver_show_context(topic, &show_ref, true, outcome);
            }
            AuxContext::ShowLater { topic, show_ref } => {
                self.deliver_show_context(topic, &show_ref, false, outcome);
            }
            AuxContext::SessionInlineExpand {
                topic,
                session_handle,
                entry_index,
            } => self.deliver_session_inline(topic, &session_handle, entry_index, outcome),
        }
    }

    fn deliver_show_continuation(
        &self,
        topic: RouteTopic,
        show_ref: &str,
        entry_ref: &str,
        requested_from: TextPosition,
        outcome: Result<QueryAnswer, DeliverError>,
    ) {
        let updated_entry = {
            let mut rt = self.runtime.borrow_mut();
            let prefs = rt.state.prefs.clone();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            if show.topic != topic || !show.requested_ref.eq_ignore_ascii_case(show_ref) {
                return;
            }
            match outcome {
                Ok(QueryAnswer::Show(shown)) => {
                    show.apply_entry_continuation(entry_ref, requested_from, shown, &prefs);
                }
                Ok(_) => {}
                Err(err) => {
                    let view_err = crate::state::ViewError::from_deliver_error(&err, false);
                    show.fail_entry_continuation(entry_ref, view_err.message);
                }
            }
            let entry = show
                .entries
                .iter()
                .find(|e| {
                    e.reference.eq_ignore_ascii_case(entry_ref)
                        || e.reference
                            .to_ascii_lowercase()
                            .starts_with(&entry_ref.to_ascii_lowercase())
                })
                .cloned();
            (entry, prefs.timezone)
        };
        if let (Some(entry), tz) = updated_entry
            && let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]")
        {
            patch_entry_continuation(
                &self.document,
                &pane,
                entry_ref,
                &entry,
                &tz,
                &self.time_fmt,
            );
        }
    }

    fn deliver_show_context(
        &self,
        topic: RouteTopic,
        show_ref: &str,
        earlier: bool,
        outcome: Result<QueryAnswer, DeliverError>,
    ) {
        let (existing_refs, ok) = {
            let mut rt = self.runtime.borrow_mut();
            let prefs = rt.state.prefs.clone();
            let Some(show) = &mut rt.state.show else {
                return;
            };
            if show.topic != topic || !show.requested_ref.eq_ignore_ascii_case(show_ref) {
                return;
            }
            let existing: Vec<String> = show.entries.iter().map(|e| e.reference.clone()).collect();
            match outcome {
                Ok(QueryAnswer::Show(shown)) => {
                    if earlier {
                        show.apply_earlier(shown, &prefs);
                    } else {
                        show.apply_later(shown, &prefs);
                    }
                    (existing, true)
                }
                Ok(_) => (existing, false),
                Err(err) => {
                    rt.state.on_show_error(&err);
                    (existing, false)
                }
            }
        };
        if let Ok(Some(pane)) = self.root.query_selector("[data-slot=\"show-pane\"]") {
            let rt = self.runtime.borrow();
            if ok && let Some(show) = &rt.state.show {
                if earlier {
                    patch_earlier_entries(
                        &self.document,
                        &pane,
                        show,
                        &existing_refs,
                        &rt.state.prefs.timezone,
                        &self.time_fmt,
                    );
                } else {
                    patch_later_entries(
                        &self.document,
                        &pane,
                        show,
                        &existing_refs,
                        &rt.state.prefs.timezone,
                        &self.time_fmt,
                    );
                }
            } else if let Some(show) = &rt.state.show {
                let in_split = matches!(rt.state.route, Route::Search(_));
                if show.error.is_some() || show.ambiguous.is_some() {
                    render_show_into(
                        &self.document,
                        &pane,
                        Some(show),
                        in_split,
                        rt.state.active_pane == ActivePane::Right,
                        &rt.state.prefs.timezone,
                        &self.time_fmt,
                    );
                } else {
                    patch_context_loading(&self.document, &pane, show);
                }
            }
        }
    }

    fn deliver_session_inline(
        &self,
        topic: RouteTopic,
        session_handle: &str,
        entry_index: usize,
        outcome: Result<QueryAnswer, DeliverError>,
    ) {
        let follow_up = {
            let mut rt = self.runtime.borrow_mut();
            if rt.state.topics.selected != topic {
                return;
            }
            let Some(reader) = &mut rt.state.sessions.reader else {
                return;
            };
            if !reader.handle.eq_ignore_ascii_case(session_handle) {
                return;
            }
            let next_args = match outcome {
                Ok(QueryAnswer::Show(shown)) => reader.apply_inline_expand(entry_index, shown),
                Ok(_) => None,
                Err(err) => {
                    let view_err = crate::state::ViewError::from_deliver_error(&err, false);
                    reader.fail_inline_expand(entry_index, view_err.message);
                    None
                }
            };
            let item = reader.entries.get(entry_index).cloned();
            let next_slot = next_args.as_ref().map(|_| {
                let aux_slot = rt.state.alloc_auxiliary_slot();
                rt.aux_contexts.insert(
                    aux_slot,
                    AuxContext::SessionInlineExpand {
                        topic,
                        session_handle: session_handle.to_owned(),
                        entry_index,
                    },
                );
                aux_slot
            });
            (item, next_slot.zip(next_args))
        };

        if let (Some(item), next_req) = follow_up {
            if let Ok(Some(pane)) = self
                .root
                .query_selector("[data-slot=\"session-reader-pane\"]")
            {
                patch_session_entry_inline(&self.document, &pane, entry_index, &item);
            }
            if let Some((aux_slot, args)) = next_req
                && let Some(transport) = self.transport.borrow().as_ref()
            {
                let _ = transport.enqueue(
                    aux_slot,
                    QueryPayload::Show {
                        topic: topic.topic_id(),
                        args,
                    },
                );
            }
        }
    }

    pub(crate) fn select_timezone_surgically(&self, mode: TimezoneMode) {
        let (effects, tz) = {
            let mut rt = self.runtime.borrow_mut();
            rt.tz_menu_open = false;
            rt.tz_filter.clear();
            rt.tz_error = None;
            let effects = rt.state.set_timezone(mode);
            (effects, rt.state.prefs.timezone.clone())
        };
        self.execute_effects(effects, false);
        self.refresh_tz_selector_only();
        update_all_timestamps(&self.root, &tz, &self.time_fmt);
    }

    pub(crate) fn cycle_theme_surgically(&self) {
        let (effects, label) = {
            let mut rt = self.runtime.borrow_mut();
            let effects = rt.state.cycle_theme();
            (effects, rt.state.prefs.theme.label())
        };
        self.execute_effects(effects, false);
        if let Ok(Some(btn)) = self.root.query_selector("[data-slot=\"theme-toggle\"]") {
            btn.set_text_content(Some(label));
        }
        self.apply_theme_attrs();
    }
}
