//! Pure-Rust Web UI application state machine.

pub mod overscroll;
pub mod prefs;
pub mod search;
pub mod sessions;
pub mod shortcuts;
pub mod show;

use jiff::Timestamp as JiffTimestamp;
use taipe_core::registry::{ListedTopic, TopicPage};
use taipe_core::search::{Input, Page, Shown};
use taipe_query_cli::{Cursor, HexTopicId};
use taipe_wire::query::{Failure, ListArgs, SearchArgs};

use crate::queue::{ConnectionPhase, DeliverError, QueryPayload, RequestSlot};
use crate::route::{
    CommandRoute, JumpError, JumpTarget, Route, RouteTopic, SearchRoute, SessionRoute,
    SessionsRoute, ShowRoute,
};

pub use overscroll::{OverscrollTarget, OverscrollTracker, OverscrollUpdate};
pub use prefs::{ThemeMode, UiPrefs};
pub use search::{
    AmbiguousState, HitsState, SearchForm, SearchValidationError, TermInputMode, TermParseError,
    ViewError, ViewErrorKind, format_search_terms, parse_search_terms,
};
pub use sessions::{
    InlineExpansion, SessionEntryItem, SessionEntryToggle, SessionReaderState, SessionsState,
};
pub use shortcuts::{KeyInput, ShortcutAction};
pub use show::{ShowDocState, ShowEntryState, ShowState};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ConnectionStatus {
    Ready,
    Connecting,
    Retrying,
    Disconnected,
}

impl ConnectionStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::Ready => "Ready (authenticated)",
            Self::Connecting => "Connecting...",
            Self::Retrying => "Retrying...",
            Self::Disconnected => "Disconnected",
        }
    }

    pub fn slug(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Connecting => "connecting",
            Self::Retrying => "retrying",
            Self::Disconnected => "disconnected",
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AuthState {
    SignedOut { error: Option<String> },
    Authenticating,
    Authenticated { status: ConnectionStatus },
}

impl Default for AuthState {
    fn default() -> Self {
        Self::SignedOut { error: None }
    }
}

impl AuthState {
    pub fn is_authenticated(&self) -> bool {
        matches!(self, Self::Authenticated { .. })
    }
}

/// Topic selector state, including graceful fallback when the identity lacks
/// `list`.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct TopicsState {
    pub topics: Vec<ListedTopic>,
    pub more: bool,
    pub selected: RouteTopic,
    pub list_denied: bool,
    pub manual_topic_input: String,
    pub loading: bool,
    pub error: Option<ViewError>,
}

impl TopicsState {
    /// Returns the selector label, tagging `(read-only)` or `(search-only)`
    /// only when restricted.
    pub fn topic_label(topic: &ListedTopic) -> String {
        let caps = topic.capabilities;
        match (caps.read, caps.search) {
            (true, true) => topic.name.clone(),
            (true, false) => format!("{} (read-only)", topic.name),
            (false, true) => format!("{} (search-only)", topic.name),
            (false, false) => format!("{} (no access)", topic.name),
        }
    }

    pub fn capability_summary(topic: &ListedTopic) -> &'static str {
        let caps = topic.capabilities;
        match (caps.read, caps.search) {
            (true, true) => "read, search",
            (true, false) => "read only",
            (false, true) => "search only",
            (false, false) => "none",
        }
    }

    pub fn apply_page(&mut self, page: TopicPage, append: bool) {
        self.loading = false;
        self.error = None;
        self.list_denied = false;
        if !append {
            self.topics.clear();
        }
        for topic in page.topics {
            if !self.topics.iter().any(|existing| existing.id == topic.id) {
                self.topics.push(topic);
            }
        }
        self.more = page.more;
        if self.selected == RouteTopic::Default
            && let Some(first) = self.topics.first()
        {
            self.selected = RouteTopic::Id(HexTopicId(first.id));
        }
    }

    /// Switches to the single-topic default + manual 32-hex topic id fallback
    /// when `List` returns `REASON_DENIED`.
    pub fn apply_list_denied(&mut self) {
        self.loading = false;
        self.error = None;
        self.list_denied = true;
        self.topics.clear();
        self.more = false;
    }

    pub fn next_page_args(&self) -> Option<ListArgs> {
        if !self.more || self.loading {
            return None;
        }
        let last = self.topics.last()?;
        Some(ListArgs {
            after: Some(last.id),
        })
    }

    /// Parses manual topic selection (`""` or `"default"` -> `RouteTopic::Default`,
    /// otherwise a 32-hex-digit topic id).
    pub fn select_manual_topic(&mut self, raw: &str) -> Result<RouteTopic, String> {
        let trimmed = raw.trim();
        let resolved = if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("default") {
            RouteTopic::Default
        } else {
            let parsed: HexTopicId = trimmed.parse()?;
            RouteTopic::Id(parsed)
        };
        trimmed.clone_into(&mut self.manual_topic_input);
        self.selected = resolved;
        Ok(resolved)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub enum ActivePane {
    #[default]
    Left,
    Right,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AmbiguousTarget {
    Search,
    Session,
    Show,
}

#[derive(Clone, PartialEq, Debug)]
pub enum AppEffect {
    SetHash(String),
    SavePrefs(String),
    Enqueue {
        slot: RequestSlot,
        payload: Box<QueryPayload>,
    },
    CancelSlot(RequestSlot),
    DisconnectTransport,
    FocusSearchInput,
    FocusJumpInput,
    CopyToClipboard(String),
}

impl AppEffect {
    fn enqueue(slot: RequestSlot, payload: QueryPayload) -> Self {
        Self::Enqueue {
            slot,
            payload: Box::new(payload),
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct AppState {
    pub auth: AuthState,
    pub route: Route,
    pub prefs: UiPrefs,
    pub topics: TopicsState,
    pub search_form: SearchForm,
    pub hits: HitsState,
    pub sessions: SessionsState,
    pub show: Option<ShowState>,
    pub active_pane: ActivePane,
    pub shortcuts_modal_open: bool,
    next_aux_slot: u64,
}

impl Default for AppState {
    fn default() -> Self {
        Self::new(UiPrefs::default(), Route::default())
    }
}

impl AppState {
    pub fn new(prefs: UiPrefs, initial_route: Route) -> Self {
        let selected = initial_route.topic();
        let mut state = Self {
            auth: AuthState::default(),
            route: initial_route,
            prefs,
            topics: TopicsState {
                selected,
                ..TopicsState::default()
            },
            search_form: SearchForm::default(),
            hits: HitsState::default(),
            sessions: SessionsState::default(),
            show: None,
            active_pane: ActivePane::Left,
            shortcuts_modal_open: false,
            next_aux_slot: 1,
        };
        state.sync_views_to_current_route();
        state
    }

    pub fn alloc_auxiliary_slot(&mut self) -> RequestSlot {
        let slot = RequestSlot::Auxiliary(self.next_aux_slot);
        self.next_aux_slot = self.next_aux_slot.saturating_add(1);
        slot
    }

    pub fn begin_sign_in(&mut self) {
        self.auth = AuthState::Authenticating;
    }

    pub fn on_sign_in_failed(&mut self, error: String) {
        self.auth = AuthState::SignedOut { error: Some(error) };
    }

    /// Transitions to authenticated, requests the first page of topics, and
    /// dispatches any queries implied by the current route.
    pub fn on_authenticated(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        self.auth = AuthState::Authenticated {
            status: ConnectionStatus::Ready,
        };
        self.topics.loading = true;
        self.topics.error = None;
        let mut effects = vec![AppEffect::enqueue(
            RequestSlot::Topics,
            QueryPayload::List(ListArgs { after: None }),
        )];
        effects.extend(self.dispatch_current_route(now));
        effects
    }

    /// Updates the top-bar connection status from [`crate::queue::RequestQueue`].
    ///
    /// Clean idle closes (`IdleClosed` without an active retry) remain
    /// [`ConnectionStatus::Ready`] so the status dot does not flash
    /// disconnected every 30 s.
    pub fn sync_connection_status(&mut self, phase: ConnectionPhase, has_active_retry: bool) {
        if let AuthState::Authenticated { status } = &mut self.auth {
            *status = if has_active_retry {
                ConnectionStatus::Retrying
            } else {
                match phase {
                    ConnectionPhase::IdleClosed
                    | ConnectionPhase::Ready { .. }
                    | ConnectionPhase::Draining { .. } => ConnectionStatus::Ready,
                    ConnectionPhase::Connecting => ConnectionStatus::Connecting,
                }
            };
        }
    }

    /// Clears all topic-derived state while preserving non-secret [`UiPrefs`].
    pub fn disconnect(&mut self) -> Vec<AppEffect> {
        self.auth = AuthState::SignedOut { error: None };
        self.topics = TopicsState {
            selected: self.route.topic(),
            ..TopicsState::default()
        };
        self.hits = HitsState::default();
        self.sessions = SessionsState::default();
        self.show = None;
        self.active_pane = ActivePane::Left;
        self.shortcuts_modal_open = false;
        vec![AppEffect::DisconnectTransport]
    }

    pub fn cycle_theme(&mut self) -> Vec<AppEffect> {
        self.prefs.theme = self.prefs.theme.cycle();
        vec![AppEffect::SavePrefs(self.prefs.to_json())]
    }

    pub fn set_timezone(&mut self, timezone: crate::format::TimezoneMode) -> Vec<AppEffect> {
        self.prefs.timezone = timezone;
        vec![AppEffect::SavePrefs(self.prefs.to_json())]
    }

    pub fn set_split_ratio(&mut self, ratio: f64) -> Vec<AppEffect> {
        self.prefs.set_split_ratio(ratio);
        vec![AppEffect::SavePrefs(self.prefs.to_json())]
    }

    /// Applies a `List` response page, updating the active route and
    /// re-dispatching on the resolved topic if `RouteTopic::Default` resolves
    /// to the first listed topic.
    pub fn on_topics_page(
        &mut self,
        page: TopicPage,
        append: bool,
        now: JiffTimestamp,
    ) -> Vec<AppEffect> {
        let prev = self.topics.selected;
        self.topics.apply_page(page, append);
        if prev != self.topics.selected {
            self.route = self.route.clone().with_topic(self.topics.selected);
            if let Some(show) = &mut self.show {
                show.topic = self.topics.selected;
            }
            self.hits.loading = false;
            self.hits.loading_more = false;
            self.sessions.sessions.clear();
            self.sessions.next_cursor = None;
            self.sessions.active_query = None;
            self.sessions.loading = false;
            self.sessions.loading_more = false;
            self.sessions.error = None;
            if let Some(reader) = &mut self.sessions.reader {
                reader.loading = false;
                reader.loading_more = false;
            }
            let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
            if self.auth.is_authenticated() {
                Self::cancel_view_slots(
                    &mut effects,
                    &[
                        RequestSlot::Search,
                        RequestSlot::Show,
                        RequestSlot::Sessions,
                        RequestSlot::Session,
                    ],
                );
                effects.extend(self.dispatch_current_route(now));
            }
            return effects;
        }
        Vec::new()
    }

    pub fn on_topics_error(&mut self, err: &DeliverError) {
        if matches!(err, DeliverError::Failure(Failure::Denied)) {
            self.topics.apply_list_denied();
        } else {
            self.topics.loading = false;
            self.topics.error = Some(ViewError::from_deliver_error(err, false));
        }
    }

    /// Navigates to `route`, clears stale cross-topic or cross-view state,
    /// cancels abandoned request slots, updates the URL hash, and enqueues
    /// requests if authenticated.
    pub fn navigate(&mut self, route: Route, now: JiffTimestamp) -> Vec<AppEffect> {
        let prev_topic = self.topics.selected;
        let prev_route = std::mem::replace(&mut self.route, route);
        self.topics.selected = self.route.topic();
        let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
        self.clear_stale_state_on_navigate(prev_topic, &prev_route, &mut effects);
        if matches!(self.route, Route::Session(_))
            && !matches!(prev_route, Route::Sessions(_) | Route::Session(_))
        {
            self.active_pane = ActivePane::Left;
        }
        self.sync_views_to_current_route();
        if self.auth.is_authenticated() {
            effects.extend(self.dispatch_current_route(now));
        }
        effects
    }

    fn clear_stale_state_on_navigate(
        &mut self,
        prev_topic: RouteTopic,
        prev_route: &Route,
        effects: &mut Vec<AppEffect>,
    ) {
        let authed = self.auth.is_authenticated();
        if prev_topic != self.topics.selected {
            self.hits = HitsState::default();
            self.sessions = SessionsState::default();
            self.show = None;
            if authed {
                Self::cancel_view_slots(
                    effects,
                    &[
                        RequestSlot::Search,
                        RequestSlot::Show,
                        RequestSlot::Sessions,
                        RequestSlot::Session,
                    ],
                );
            }
            return;
        }

        let mut slots = Vec::new();
        if matches!(prev_route, Route::Search(_)) && !matches!(self.route, Route::Search(_)) {
            self.hits.loading = false;
            self.hits.loading_more = false;
            slots.push(RequestSlot::Search);
            if !matches!(self.route, Route::Show(_)) {
                self.show = None;
                slots.push(RequestSlot::Show);
            }
        }
        if matches!(prev_route, Route::Show(_))
            && !matches!(self.route, Route::Show(_))
            && !matches!(&self.route, Route::Search(s) if s.selected.is_some())
        {
            self.show = None;
            slots.push(RequestSlot::Show);
        }
        if let Route::Search(search_route) = &self.route {
            if search_route.selected.is_none() {
                self.show = None;
                slots.push(RequestSlot::Show);
            }
            if !Self::search_route_has_query(search_route) {
                self.hits = HitsState::default();
                slots.push(RequestSlot::Search);
            }
        }
        if matches!(prev_route, Route::Sessions(_) | Route::Session(_))
            && !matches!(self.route, Route::Sessions(_) | Route::Session(_))
        {
            self.sessions.loading = false;
            self.sessions.loading_more = false;
            if let Some(reader) = &mut self.sessions.reader {
                reader.loading = false;
                reader.loading_more = false;
            }
            slots.push(RequestSlot::Sessions);
            slots.push(RequestSlot::Session);
        } else if matches!(prev_route, Route::Session(_))
            && matches!(self.route, Route::Sessions(_))
        {
            if let Some(reader) = &mut self.sessions.reader {
                reader.loading = false;
                reader.loading_more = false;
            }
            slots.push(RequestSlot::Session);
        }
        if authed {
            Self::cancel_view_slots(effects, &slots);
        }
    }

    fn cancel_view_slots(effects: &mut Vec<AppEffect>, slots: &[RequestSlot]) {
        for &slot in slots {
            let effect = AppEffect::CancelSlot(slot);
            if !effects.contains(&effect) {
                effects.push(effect);
            }
        }
    }

    pub fn go_home(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        let topic = self.topics.selected;
        self.navigate(
            Route::Search(SearchRoute {
                topic,
                ..SearchRoute::default()
            }),
            now,
        )
    }

    /// Selects `topic`, resetting cursor and split selection on `Search` and
    /// `Sessions`, or switching from `Session` and `Show` to an empty `Search`
    /// on `topic`.
    pub fn select_topic(&mut self, topic: RouteTopic, now: JiffTimestamp) -> Vec<AppEffect> {
        let next_route = match &self.route {
            Route::Search(route) => Route::Search(SearchRoute {
                topic,
                cursor: None,
                selected: None,
                ..route.clone()
            }),
            Route::Sessions(route) => Route::Sessions(SessionsRoute {
                topic,
                cursor: None,
                ..route.clone()
            }),
            Route::Session(_) | Route::Show(_) => Route::Search(SearchRoute {
                topic,
                ..SearchRoute::default()
            }),
        };
        self.navigate(next_route, now)
    }

    /// Validates [`Self::search_form`] against `Query::check()`, updates the
    /// route, and enqueues the search.
    pub fn submit_search(
        &mut self,
        now: JiffTimestamp,
    ) -> Result<Vec<AppEffect>, SearchValidationError> {
        let args = self.search_form.validate(now, None)?;
        let route = self
            .search_form
            .to_route(self.topics.selected, None, None)?;
        self.route = Route::Search(route);
        self.hits.begin_search(args.clone());
        self.show = None;
        let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
        if self.auth.is_authenticated() {
            effects.push(AppEffect::CancelSlot(RequestSlot::Show));
            effects.push(AppEffect::enqueue(
                RequestSlot::Search,
                QueryPayload::Search {
                    topic: self.topics.selected.topic_id(),
                    args,
                },
            ));
        }
        Ok(effects)
    }

    /// Applies a verified search page, auto-opening the first hit in the split
    /// `Show` pane on a first page.
    pub fn on_search_page(&mut self, page: Page, is_load_more: bool) -> Vec<AppEffect> {
        let Route::Search(search_route) = &self.route else {
            return Vec::new();
        };
        if is_load_more {
            self.hits.apply_next_page(page);
            return Vec::new();
        }
        let deep_linked = search_route.selected.clone();
        let to_open = self.hits.apply_first_page(page, deep_linked.as_deref());
        let Some(reference) = to_open else {
            self.show = None;
            return Vec::new();
        };
        if let Some(existing) = &self.show
            && existing.topic == self.topics.selected
            && existing.requested_ref.eq_ignore_ascii_case(&reference)
            && (existing.loading || !existing.entries.is_empty())
        {
            return Vec::new();
        }
        self.open_split_show(reference)
    }

    pub fn on_search_error(&mut self, err: &DeliverError) {
        let was_load_more = self.hits.loading_more;
        self.hits.loading = false;
        self.hits.loading_more = false;
        let had_cursor = self
            .hits
            .active_query
            .as_ref()
            .is_some_and(|args| args.query.after.is_some());
        if let DeliverError::Failure(Failure::Ambiguous {
            input: Some(input),
            candidates,
            more,
        }) = err
        {
            let given = self
                .hits
                .active_query
                .as_ref()
                .and_then(|args| Self::given_session_prefix(args, *input))
                .unwrap_or_default();
            let pending_cursor = self
                .hits
                .active_query
                .as_ref()
                .and_then(|args| args.query.after.clone());
            self.hits.ambiguous = Some(AmbiguousState {
                input: *input,
                given,
                candidates: candidates.clone(),
                more: *more,
                pending_cursor,
                for_load_more: was_load_more,
            });
            self.hits.error = None;
            return;
        }
        self.hits.ambiguous = None;
        self.hits.error = Some(ViewError::from_deliver_error(err, had_cursor));
    }

    pub fn on_sessions_error(&mut self, err: &DeliverError) {
        self.sessions.loading = false;
        self.sessions.loading_more = false;
        let had_cursor = self
            .sessions
            .active_query
            .as_ref()
            .is_some_and(|args| args.query.after.is_some());
        self.sessions.error = Some(ViewError::from_deliver_error(err, had_cursor));
    }

    pub fn on_session_error(&mut self, err: &DeliverError) {
        let Some(reader) = &mut self.sessions.reader else {
            return;
        };
        let was_load_more = reader.loading_more;
        reader.loading = false;
        reader.loading_more = false;
        let had_cursor = reader
            .active_query
            .as_ref()
            .is_some_and(|args| args.query.after.is_some());
        if let DeliverError::Failure(Failure::Ambiguous {
            input: Some(input),
            candidates,
            more,
        }) = err
        {
            let pending_cursor = reader
                .active_query
                .as_ref()
                .and_then(|args| args.query.after.clone());
            reader.ambiguous = Some(AmbiguousState {
                input: *input,
                given: reader.handle.clone(),
                candidates: candidates.clone(),
                more: *more,
                pending_cursor,
                for_load_more: was_load_more,
            });
            reader.error = None;
            return;
        }
        reader.ambiguous = None;
        reader.error = Some(ViewError::from_deliver_error(err, had_cursor));
    }

    pub fn on_show_error(&mut self, err: &DeliverError) {
        let Some(show) = &mut self.show else {
            return;
        };
        show.loading = false;
        show.loading_earlier = false;
        show.loading_later = false;
        if let DeliverError::Failure(Failure::Ambiguous {
            input: Some(input),
            candidates,
            more,
        }) = err
        {
            show.ambiguous = Some(AmbiguousState {
                input: *input,
                given: show.requested_ref.clone(),
                candidates: candidates.clone(),
                more: *more,
                pending_cursor: None,
                for_load_more: false,
            });
            show.error = None;
            return;
        }
        show.ambiguous = None;
        show.error = Some(ViewError::from_deliver_error(err, false));
    }

    /// Substitutes a clicked `REASON_AMBIGUOUS` candidate, preserving the
    /// cursor when `candidate.opens_cursor` is true and restarting from page 1
    /// otherwise.
    pub fn select_ambiguous_candidate(
        &mut self,
        target: AmbiguousTarget,
        candidate_idx: usize,
        now: JiffTimestamp,
    ) -> Result<Vec<AppEffect>, SearchValidationError> {
        match target {
            AmbiguousTarget::Search => self.select_search_ambiguous(candidate_idx, now),
            AmbiguousTarget::Session => self.select_session_ambiguous(candidate_idx),
            AmbiguousTarget::Show => Ok(self.select_show_ambiguous(candidate_idx)),
        }
    }

    fn select_search_ambiguous(
        &mut self,
        candidate_idx: usize,
        now: JiffTimestamp,
    ) -> Result<Vec<AppEffect>, SearchValidationError> {
        let Some(ambiguous) = self.hits.ambiguous.clone() else {
            return Ok(Vec::new());
        };
        let Some(candidate) = ambiguous.candidates.get(candidate_idx) else {
            return Ok(Vec::new());
        };
        match ambiguous.input {
            Input::Session(idx) => {
                if let Some(slot) = self.search_form.sessions.get_mut(idx) {
                    slot.clone_from(&candidate.handle.0);
                }
            }
            Input::ExcludedSession(idx) => {
                if let Some(slot) = self.search_form.exclude_sessions.get_mut(idx) {
                    slot.clone_from(&candidate.handle.0);
                }
            }
            Input::After | Input::Entry => return Ok(Vec::new()),
        }

        let preserved_cursor = if candidate.opens_cursor {
            ambiguous.pending_cursor
        } else {
            None
        };
        let keep_pagination = ambiguous.for_load_more && preserved_cursor.is_some();
        let args = self.search_form.validate(now, preserved_cursor.clone())?;
        let route_cursor = if keep_pagination {
            match &self.route {
                Route::Search(existing) => existing.cursor.clone(),
                _ => None,
            }
        } else {
            preserved_cursor.map(Cursor)
        };
        if !keep_pagination && route_cursor.is_some() {
            self.search_form.since.clear();
            self.search_form.until.clear();
        }
        let mut route =
            self.search_form
                .to_route(self.topics.selected, route_cursor.clone(), None)?;
        if route_cursor.is_some() {
            route.since = None;
            route.until = None;
        }
        self.route = Route::Search(route);
        if keep_pagination {
            self.hits.begin_load_more_with(args.clone());
        } else {
            self.hits.begin_search(args.clone());
        }
        let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
        if self.auth.is_authenticated() {
            effects.push(AppEffect::enqueue(
                RequestSlot::Search,
                QueryPayload::Search {
                    topic: self.topics.selected.topic_id(),
                    args,
                },
            ));
        }
        Ok(effects)
    }

    fn select_session_ambiguous(
        &mut self,
        candidate_idx: usize,
    ) -> Result<Vec<AppEffect>, SearchValidationError> {
        let Some(reader) = &mut self.sessions.reader else {
            return Ok(Vec::new());
        };
        let Some(ambiguous) = reader.ambiguous.clone() else {
            return Ok(Vec::new());
        };
        let Some(candidate) = ambiguous.candidates.get(candidate_idx) else {
            return Ok(Vec::new());
        };
        reader.handle.clone_from(&candidate.handle.0);
        let preserved_cursor = if candidate.opens_cursor {
            ambiguous.pending_cursor
        } else {
            None
        };
        let keep_pagination = ambiguous.for_load_more && preserved_cursor.is_some();
        let args = reader.build_query(preserved_cursor.clone())?;
        let route_cursor = if keep_pagination {
            match &self.route {
                Route::Session(existing) => existing.cursor.clone(),
                _ => None,
            }
        } else {
            preserved_cursor.map(Cursor)
        };
        let route = reader.to_route(self.topics.selected, route_cursor);
        if keep_pagination {
            reader.begin_load_more_with(args.clone());
        } else {
            reader.begin_load(args.clone());
        }
        self.route = Route::Session(route);
        let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
        if self.auth.is_authenticated() {
            effects.push(AppEffect::enqueue(
                RequestSlot::Session,
                QueryPayload::Search {
                    topic: self.topics.selected.topic_id(),
                    args,
                },
            ));
        }
        Ok(effects)
    }

    fn select_show_ambiguous(&mut self, candidate_idx: usize) -> Vec<AppEffect> {
        let Some(show) = &mut self.show else {
            return Vec::new();
        };
        let Some(ambiguous) = show.ambiguous.clone() else {
            return Vec::new();
        };
        let Some(candidate) = ambiguous.candidates.get(candidate_idx) else {
            return Vec::new();
        };
        show.requested_ref.clone_from(&candidate.handle.0);
        // `docs/spec/search.md`: ambiguous `show` keeps `-B`/`-A` and drops `--from`.
        show.initial_from = None;
        let args = show.initial_request();
        let show_route = show.to_route();
        if matches!(self.route, Route::Show(_)) {
            self.route = Route::Show(show_route);
        } else if let Route::Search(search_route) = &mut self.route {
            search_route.selected = Some(candidate.handle.0.clone());
        }
        let mut effects = vec![AppEffect::SetHash(self.route.to_hash())];
        if self.auth.is_authenticated() {
            effects.push(AppEffect::enqueue(
                RequestSlot::Show,
                QueryPayload::Show {
                    topic: self.topics.selected.topic_id(),
                    args,
                },
            ));
        }
        effects
    }

    pub fn apply_jump(
        &mut self,
        input: &str,
        now: JiffTimestamp,
    ) -> Result<Vec<AppEffect>, JumpError> {
        let current_topic = self.topics.selected;
        match JumpTarget::parse(input)? {
            JumpTarget::EntryRef(entry_ref) => Ok(self.navigate(
                Route::Show(ShowRoute::new(current_topic, entry_ref.to_string())),
                now,
            )),
            JumpTarget::SessionHandle(handle) => Ok(self.navigate(
                Route::Session(SessionRoute::new(current_topic, handle.to_string())),
                now,
            )),
            JumpTarget::Route(route) => Ok(self.navigate(route, now)),
            JumpTarget::Command(command) => {
                match Route::from_query_command(command, current_topic)? {
                    CommandRoute::ListTopics { after } => {
                        self.topics.loading = true;
                        self.topics.error = None;
                        if self.auth.is_authenticated() {
                            Ok(vec![AppEffect::enqueue(
                                RequestSlot::Topics,
                                QueryPayload::List(ListArgs {
                                    after: after.map(|id| id.0),
                                }),
                            )])
                        } else {
                            Ok(Vec::new())
                        }
                    }
                    CommandRoute::Route(route) => {
                        let route = *route;
                        let expand_filters = matches!(
                            &route,
                            Route::Search(s)
                                if !s.exclude.is_empty()
                                    || !s.kinds.is_empty()
                                    || s.since.is_some()
                                    || s.until.is_some()
                                    || !s.tools.is_empty()
                                    || !s.sessions.is_empty()
                                    || !s.exclude_sessions.is_empty()
                        );
                        let effects = self.navigate(route, now);
                        if expand_filters {
                            self.search_form.filters_expanded = true;
                        }
                        Ok(effects)
                    }
                }
            }
        }
    }

    /// Navigates to Search filtered to `handle` with filters expanded.
    pub fn search_in_session(&mut self, handle: &str, now: JiffTimestamp) -> Vec<AppEffect> {
        let route = Route::Search(SearchRoute {
            topic: self.topics.selected,
            sessions: vec![handle.to_ascii_lowercase()],
            ..SearchRoute::default()
        });
        let effects = self.navigate(route, now);
        self.search_form.filters_expanded = true;
        effects
    }

    pub fn copy_cli(&self) -> String {
        match &self.route {
            Route::Search(route) => self
                .search_form
                .to_route(self.topics.selected, None, None)
                .map_or_else(
                    |_| self.route.to_query_command(),
                    |mut live| {
                        if Self::search_matches_cursor_route(&live, route) {
                            live.cursor.clone_from(&route.cursor);
                        }
                        Route::Search(live).to_query_command()
                    },
                )
                .format_cli(),
            Route::Sessions(route) => self
                .sessions
                .to_route(self.topics.selected, None)
                .map_or_else(
                    |_| self.route.to_query_command(),
                    |mut live| {
                        if route.cursor.is_some()
                            && live.topic == route.topic
                            && live.limit == route.limit
                            && live.since.is_none()
                            && live.until.is_none()
                        {
                            live.cursor.clone_from(&route.cursor);
                        }
                        Route::Sessions(live).to_query_command()
                    },
                )
                .format_cli(),
            Route::Session(route) => self
                .sessions
                .reader
                .as_ref()
                .map_or_else(
                    || self.route.to_query_command(),
                    |reader| {
                        let mut live = reader.to_route(self.topics.selected, None);
                        if route.cursor.is_some()
                            && live.topic == route.topic
                            && live.handle == route.handle
                            && live.kinds == route.kinds
                            && live.limit == route.limit
                        {
                            live.cursor.clone_from(&route.cursor);
                        }
                        Route::Session(live).to_query_command()
                    },
                )
                .format_cli(),
            Route::Show(_) => self
                .copy_show_cli()
                .unwrap_or_else(|| self.route.to_query_command().format_cli()),
        }
    }

    fn search_matches_cursor_route(live: &SearchRoute, route: &SearchRoute) -> bool {
        route.cursor.is_some()
            && live.topic == route.topic
            && live.terms == route.terms
            && live.exclude == route.exclude
            && live.order == route.order
            && live.collapse == route.collapse
            && live.sessions == route.sessions
            && live.exclude_sessions == route.exclude_sessions
            && live.kinds == route.kinds
            && live.tools == route.tools
            && live.limit == route.limit
            && live.since.is_none()
            && live.until.is_none()
    }

    pub fn copy_show_cli(&self) -> Option<String> {
        self.show
            .as_ref()
            .map(|show| Route::Show(show.to_route()).to_query_command().format_cli())
    }

    pub fn handle_key(&mut self, input: KeyInput<'_>, now: JiffTimestamp) -> Vec<AppEffect> {
        let Some(action) = ShortcutAction::from_key(input) else {
            return Vec::new();
        };
        if action == ShortcutAction::Escape {
            self.shortcuts_modal_open = false;
            return Vec::new();
        }
        if !self.auth.is_authenticated() {
            return Vec::new();
        }
        if action == ShortcutAction::ToggleShortcutsHelp {
            self.shortcuts_modal_open = !self.shortcuts_modal_open;
            return Vec::new();
        }
        if self.shortcuts_modal_open {
            return Vec::new();
        }
        self.run_shortcut(action, now)
    }

    fn run_shortcut(&mut self, action: ShortcutAction, now: JiffTimestamp) -> Vec<AppEffect> {
        match action {
            ShortcutAction::FocusSearch => self.focus_search_context(now),
            ShortcutAction::FocusJump => vec![AppEffect::FocusJumpInput],
            ShortcutAction::ToggleFilters => {
                if matches!(self.route, Route::Search(_)) {
                    self.search_form.toggle_filters();
                }
                Vec::new()
            }
            ShortcutAction::SwitchToSearch => self.switch_to_search_tab(now),
            ShortcutAction::SwitchToSessions => self.switch_to_sessions_tab(now),
            ShortcutAction::FocusLeftPane => {
                self.focus_pane(ActivePane::Left);
                Vec::new()
            }
            ShortcutAction::FocusRightPane => {
                self.focus_pane(ActivePane::Right);
                Vec::new()
            }
            ShortcutAction::SelectNext => self.step_selection(true, now),
            ShortcutAction::SelectPrev => self.step_selection(false, now),
            ShortcutAction::SelectLast => self.select_last(now),
            ShortcutAction::LoadEarlier => {
                if matches!(self.route, Route::Search(_) | Route::Show(_)) {
                    self.enqueue_show_context(true)
                } else {
                    Vec::new()
                }
            }
            ShortcutAction::LoadLater => {
                if matches!(self.route, Route::Search(_) | Route::Show(_)) {
                    self.enqueue_show_context(false)
                } else {
                    Vec::new()
                }
            }
            ShortcutAction::CopyCli => vec![AppEffect::CopyToClipboard(self.copy_cli())],
            ShortcutAction::ToggleFocusedCard
            | ShortcutAction::Escape
            | ShortcutAction::ToggleShortcutsHelp => Vec::new(),
        }
    }

    pub fn focus_pane(&mut self, pane: ActivePane) {
        match (&self.route, pane) {
            (Route::Show(_), _) => {
                self.active_pane = ActivePane::Right;
                if let Some(show) = &mut self.show {
                    let _ = show.focus_initial_doc();
                }
            }
            (Route::Search(_) | Route::Session(_), ActivePane::Left) | (Route::Sessions(_), _) => {
                self.active_pane = ActivePane::Left;
            }
            (Route::Search(_), ActivePane::Right) => {
                if let Some(show) = &mut self.show {
                    self.active_pane = ActivePane::Right;
                    let _ = show.focus_initial_doc();
                }
            }
            (Route::Session(_), ActivePane::Right) => {
                if let Some(reader) = &mut self.sessions.reader {
                    self.active_pane = ActivePane::Right;
                    let _ = reader.focus_initial_entry();
                }
            }
        }
    }

    fn step_selection(&mut self, next: bool, now: JiffTimestamp) -> Vec<AppEffect> {
        match self.route {
            Route::Search(_) => {
                if self.active_pane == ActivePane::Right {
                    if let Some(show) = &mut self.show {
                        if next {
                            let _ = show.focus_next_doc();
                        } else {
                            let _ = show.focus_prev_doc();
                        }
                    }
                    return Vec::new();
                }
                let hit_ref = if next {
                    self.hits.select_next()
                } else {
                    self.hits.select_prev()
                }
                .map(|hit| hit.reference.0.clone());
                hit_ref.map_or_else(Vec::new, |r| self.open_split_show(r))
            }
            Route::Show(_) => {
                self.active_pane = ActivePane::Right;
                if let Some(show) = &mut self.show {
                    if next {
                        let _ = show.focus_next_doc();
                    } else {
                        let _ = show.focus_prev_doc();
                    }
                }
                Vec::new()
            }
            Route::Sessions(_) | Route::Session(_) => {
                if self.active_pane == ActivePane::Right && matches!(self.route, Route::Session(_))
                {
                    if let Some(reader) = &mut self.sessions.reader {
                        if next {
                            let _ = reader.focus_next_entry();
                        } else {
                            let _ = reader.focus_prev_entry();
                        }
                    }
                    return Vec::new();
                }
                let handle = if next {
                    self.sessions.next_session_handle()
                } else {
                    self.sessions.prev_session_handle()
                };
                let Some(handle) = handle else {
                    return Vec::new();
                };
                if let Route::Session(existing) = &self.route
                    && existing.handle.eq_ignore_ascii_case(&handle)
                {
                    return Vec::new();
                }
                let topic = self.topics.selected;
                self.navigate(Route::Session(SessionRoute::new(topic, handle)), now)
            }
        }
    }

    fn select_last(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        match self.route {
            Route::Search(_) => {
                if self.active_pane == ActivePane::Right {
                    if let Some(show) = &mut self.show {
                        let _ = show.focus_last_doc();
                    }
                    return Vec::new();
                }
                let prev = self.hits.selected_index;
                let hit_ref = self.hits.select_last().map(|hit| hit.reference.0.clone());
                if self.hits.selected_index == prev {
                    return Vec::new();
                }
                hit_ref.map_or_else(Vec::new, |r| self.open_split_show(r))
            }
            Route::Show(_) => {
                self.active_pane = ActivePane::Right;
                if let Some(show) = &mut self.show {
                    let _ = show.focus_last_doc();
                }
                Vec::new()
            }
            Route::Sessions(_) | Route::Session(_) => {
                if self.active_pane == ActivePane::Right && matches!(self.route, Route::Session(_))
                {
                    if let Some(reader) = &mut self.sessions.reader {
                        let _ = reader.focus_last_entry();
                    }
                    return Vec::new();
                }
                let Some(handle) = self.sessions.last_session_handle() else {
                    return Vec::new();
                };
                if let Route::Session(existing) = &self.route
                    && existing.handle.eq_ignore_ascii_case(&handle)
                {
                    return Vec::new();
                }
                let topic = self.topics.selected;
                self.navigate(Route::Session(SessionRoute::new(topic, handle)), now)
            }
        }
    }

    fn focus_search_context(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        let mut effects = match &self.route {
            Route::Search(_) => Vec::new(),
            Route::Session(route) if self.active_pane == ActivePane::Right => {
                let handle = route.handle.clone();
                self.search_in_session(&handle, now)
            }
            Route::Sessions(_) | Route::Session(_) | Route::Show(_) => {
                self.switch_to_search_tab(now)
            }
        };
        effects.push(AppEffect::FocusSearchInput);
        effects
    }

    fn switch_to_search_tab(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        if matches!(self.route, Route::Search(_)) {
            return Vec::new();
        }
        let route = self
            .search_form
            .to_route(self.topics.selected, None, None)
            .unwrap_or_else(|_| SearchRoute {
                topic: self.topics.selected,
                ..SearchRoute::default()
            });
        self.navigate(Route::Search(route), now)
    }

    fn switch_to_sessions_tab(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        if matches!(self.route, Route::Sessions(_) | Route::Session(_)) {
            return Vec::new();
        }
        let route = self
            .sessions
            .to_route(self.topics.selected, None)
            .unwrap_or_else(|_| SessionsRoute {
                topic: self.topics.selected,
                ..SessionsRoute::default()
            });
        self.navigate(Route::Sessions(route), now)
    }

    fn enqueue_show_context(&mut self, earlier: bool) -> Vec<AppEffect> {
        let slot = self.alloc_auxiliary_slot();
        let Some(show) = &mut self.show else {
            return Vec::new();
        };
        let args = if earlier {
            show.begin_load_earlier()
        } else {
            show.begin_load_later()
        };
        args.map_or_else(Vec::new, |args| {
            vec![AppEffect::enqueue(
                slot,
                QueryPayload::Show {
                    topic: show.topic.topic_id(),
                    args,
                },
            )]
        })
    }

    /// Selects hit `index` in Search and opens it in the split `Show` pane.
    pub fn select_hit(&mut self, index: usize) -> Vec<AppEffect> {
        let Some(hit) = self.hits.select_index(index) else {
            return Vec::new();
        };
        let reference = hit.reference.0.clone();
        self.open_split_show(reference)
    }

    fn open_split_show(&mut self, reference: String) -> Vec<AppEffect> {
        let show_route = ShowRoute::new(self.topics.selected, reference.clone());
        let mut show = ShowState::new(&show_route);
        let args = show.initial_request();
        self.show = Some(show);

        let mut effects = Vec::new();
        if let Route::Search(search_route) = &mut self.route {
            search_route.selected = Some(reference);
            effects.push(AppEffect::SetHash(self.route.to_hash()));
        }
        if self.auth.is_authenticated() {
            effects.push(AppEffect::enqueue(
                RequestSlot::Show,
                QueryPayload::Show {
                    topic: self.topics.selected.topic_id(),
                    args,
                },
            ));
        }
        effects
    }

    fn sync_views_to_current_route(&mut self) {
        match &self.route {
            Route::Search(search_route) => {
                self.active_pane = ActivePane::Left;
                self.search_form = SearchForm::from_route(search_route);
                if let Some(selected) = &search_route.selected {
                    self.show = Some(ShowState::new(&ShowRoute::new(
                        search_route.topic,
                        selected.clone(),
                    )));
                }
            }
            Route::Sessions(sessions_route) => {
                self.active_pane = ActivePane::Left;
                self.sessions.apply_route(sessions_route);
                self.sessions.reader = None;
            }
            Route::Session(session_route) => {
                self.sessions.reader = Some(SessionReaderState::from_route(session_route));
            }
            Route::Show(show_route) => {
                self.active_pane = ActivePane::Right;
                self.show = Some(ShowState::new(show_route));
            }
        }
    }

    fn dispatch_current_route(&mut self, now: JiffTimestamp) -> Vec<AppEffect> {
        match self.route.clone() {
            Route::Search(route) => self.dispatch_search_route(&route, now),
            Route::Sessions(route) => self.dispatch_sessions_route(&route, now),
            Route::Session(route) => self.dispatch_session_route(&route, now),
            Route::Show(route) => self.dispatch_show_route(&route),
        }
    }

    fn search_route_has_query(route: &SearchRoute) -> bool {
        !route.terms.is_empty()
            || !route.exclude.is_empty()
            || !route.kinds.is_empty()
            || !route.tools.is_empty()
            || !route.sessions.is_empty()
            || !route.exclude_sessions.is_empty()
            || route.since.is_some()
            || route.until.is_some()
            || route.cursor.is_some()
    }

    fn dispatch_search_route(&mut self, route: &SearchRoute, now: JiffTimestamp) -> Vec<AppEffect> {
        let mut effects = Vec::new();
        if Self::search_route_has_query(route) {
            match self
                .search_form
                .validate(now, route.cursor.as_ref().map(|c| c.0.clone()))
            {
                Ok(args) => {
                    self.hits.begin_search(args.clone());
                    effects.push(AppEffect::enqueue(
                        RequestSlot::Search,
                        QueryPayload::Search {
                            topic: route.topic.topic_id(),
                            args,
                        },
                    ));
                }
                Err(err) => {
                    self.hits.error = Some(ViewError {
                        kind: ViewErrorKind::Invalid,
                        message: err.to_string(),
                        can_retry: false,
                        can_restart_from_first_page: false,
                    });
                }
            }
        }
        if let Some(selected) = &route.selected {
            let mut show = ShowState::new(&ShowRoute::new(route.topic, selected.clone()));
            let args = show.initial_request();
            self.show = Some(show);
            effects.push(AppEffect::enqueue(
                RequestSlot::Show,
                QueryPayload::Show {
                    topic: route.topic.topic_id(),
                    args,
                },
            ));
        }
        effects
    }

    fn dispatch_sessions_route(
        &mut self,
        route: &SessionsRoute,
        now: JiffTimestamp,
    ) -> Vec<AppEffect> {
        match self
            .sessions
            .build_list_query(now, route.cursor.as_ref().map(|c| c.0.clone()))
        {
            Ok(args) => {
                self.sessions.begin_list(args.clone());
                vec![AppEffect::enqueue(
                    RequestSlot::Sessions,
                    QueryPayload::Search {
                        topic: route.topic.topic_id(),
                        args,
                    },
                )]
            }
            Err(err) => {
                self.sessions.error = Some(ViewError {
                    kind: ViewErrorKind::Invalid,
                    message: err.to_string(),
                    can_retry: false,
                    can_restart_from_first_page: false,
                });
                Vec::new()
            }
        }
    }

    fn dispatch_session_route(
        &mut self,
        route: &SessionRoute,
        now: JiffTimestamp,
    ) -> Vec<AppEffect> {
        let mut effects = Vec::new();
        if self.sessions.sessions.is_empty()
            && !self.sessions.loading
            && let Ok(list_args) = self.sessions.build_list_query(now, None)
        {
            self.sessions.begin_list(list_args.clone());
            effects.push(AppEffect::enqueue(
                RequestSlot::Sessions,
                QueryPayload::Search {
                    topic: route.topic.topic_id(),
                    args: list_args,
                },
            ));
        }
        if let Some(reader) = &mut self.sessions.reader {
            match reader.build_query(route.cursor.as_ref().map(|c| c.0.clone())) {
                Ok(args) => {
                    reader.begin_load(args.clone());
                    effects.push(AppEffect::enqueue(
                        RequestSlot::Session,
                        QueryPayload::Search {
                            topic: route.topic.topic_id(),
                            args,
                        },
                    ));
                }
                Err(err) => {
                    reader.error = Some(ViewError {
                        kind: ViewErrorKind::Invalid,
                        message: err.to_string(),
                        can_retry: false,
                        can_restart_from_first_page: false,
                    });
                }
            }
        }
        effects
    }

    fn dispatch_show_route(&mut self, route: &ShowRoute) -> Vec<AppEffect> {
        let mut show = ShowState::new(route);
        let args = show.initial_request();
        self.show = Some(show);
        vec![AppEffect::enqueue(
            RequestSlot::Show,
            QueryPayload::Show {
                topic: route.topic.topic_id(),
                args,
            },
        )]
    }

    pub fn apply_show_initial(&mut self, shown: Shown) {
        if let Some(show) = &mut self.show {
            show.apply_initial(shown, &self.prefs);
            if self.active_pane == ActivePane::Right {
                let _ = show.focus_initial_doc();
            }
        }
    }

    fn given_session_prefix(args: &SearchArgs, input: Input) -> Option<String> {
        match input {
            Input::Session(idx) => args.query.filter.sessions.get(idx).map(ToString::to_string),
            Input::ExcludedSession(idx) => args
                .query
                .filter
                .exclude_sessions
                .get(idx)
                .map(ToString::to_string),
            Input::After | Input::Entry => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use taipe_core::index::{Kind, Printed, Timestamp};
    use taipe_core::log::TopicId;
    use taipe_core::registry::Capabilities;
    use taipe_core::search::{Candidate, Hit, SealedCursor, ShownDoc, ShownEntry, Snippet};

    use super::*;

    const TOPIC_A: &str = "00112233445566778899aabbccddeeff";
    const TOPIC_B: &str = "ffeeddccbbaa99887766554433221100";

    fn now() -> JiffTimestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn topic(hex_id: &str, name: &str, read: bool, search: bool) -> ListedTopic {
        ListedTopic {
            id: hex_id.parse::<HexTopicId>().unwrap().0,
            name: name.to_owned(),
            capabilities: Capabilities { read, search },
        }
    }

    fn sample_hit(reference: &str) -> Hit {
        Hit {
            reference: Printed(reference.to_owned()),
            len: 5,
            truncated: false,
            ts: Some(Timestamp(1_700_000_000_000)),
            session: Some(Printed("0d54d8fc".to_owned())),
            kind: Kind::Prompt,
            tool: None,
            snippet: Snippet {
                text: "hello".to_owned(),
                start: 0,
                matches: vec![Range { start: 0, end: 5 }],
            },
        }
    }

    fn candidate(handle: &str, opens_cursor: bool) -> Candidate {
        Candidate {
            handle: Printed(handle.to_owned()),
            ts: None,
            kind: Kind::Prompt,
            text: "hi".to_owned(),
            len: 2,
            tool: None,
            session: None,
            opens_cursor,
        }
    }

    #[test]
    fn no_list_fallback_keeps_default_topic_and_accepts_manual_topic_id() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        app.on_topics_error(&DeliverError::Failure(Failure::Denied));
        assert!(app.topics.list_denied);
        assert_eq!(app.topics.selected, RouteTopic::Default);
        assert!(app.topics.error.is_none());

        assert!(app.topics.select_manual_topic("not-hex").is_err());
        let selected = app.topics.select_manual_topic(TOPIC_A).unwrap();
        assert_eq!(selected, RouteTopic::Id(TOPIC_A.parse().unwrap()));
        assert_eq!(
            app.topics.select_manual_topic("").unwrap(),
            RouteTopic::Default
        );

        let full = topic(TOPIC_A, "agents", true, true);
        let ro = topic(TOPIC_B, "archive", true, false);
        let so = topic(TOPIC_B, "index", false, true);
        assert_eq!(TopicsState::topic_label(&full), "agents");
        assert_eq!(TopicsState::topic_label(&ro), "archive (read-only)");
        assert_eq!(TopicsState::topic_label(&so), "index (search-only)");
        assert_eq!(TopicsState::capability_summary(&full), "read, search");
        assert_eq!(TopicsState::capability_summary(&ro), "read only");
        assert_eq!(TopicsState::capability_summary(&so), "search only");
    }

    #[test]
    fn ambiguous_candidate_preserves_cursor_only_when_opens_cursor_is_true() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let cursor = SealedCursor::new(b"sealed-page-2".to_vec().into()).unwrap();
        let route = Route::Search(SearchRoute {
            topic: RouteTopic::Id(TOPIC_A.parse().unwrap()),
            terms: vec!["error".to_owned()],
            sessions: vec!["0d".to_owned()],
            cursor: Some(Cursor(cursor.clone())),
            ..SearchRoute::default()
        });
        let _ = app.navigate(route, now());

        app.on_search_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d54d8fc", true), candidate("0d99aaaa", false)],
            more: true,
        }));
        assert!(app.hits.ambiguous.is_some());

        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Search, 0, now())
            .unwrap();
        assert_eq!(app.search_form.sessions, vec!["0d54d8fc".to_owned()]);
        let enqueued = effects.iter().find_map(|eff| match eff {
            AppEffect::Enqueue {
                slot: RequestSlot::Search,
                payload,
            } => match payload.as_ref() {
                QueryPayload::Search { args, .. } => Some(args),
                _ => None,
            },
            _ => None,
        });
        assert_eq!(enqueued.unwrap().query.after, Some(cursor.clone()));

        app.hits.active_query.as_mut().unwrap().query.after = Some(cursor);
        app.on_search_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d54d8fc", true), candidate("0d99aaaa", false)],
            more: false,
        }));
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Search, 1, now())
            .unwrap();
        assert_eq!(app.search_form.sessions, vec!["0d99aaaa".to_owned()]);
        let enqueued = effects.iter().find_map(|eff| match eff {
            AppEffect::Enqueue {
                slot: RequestSlot::Search,
                payload,
            } => match payload.as_ref() {
                QueryPayload::Search { args, .. } => Some(args),
                _ => None,
            },
            _ => None,
        });
        assert_eq!(enqueued.unwrap().query.after, None);
    }

    #[test]
    fn copy_cli_and_paste_cli_jump_round_trip_and_auto_open_first_hit() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());

        let effects = app
            .apply_jump(
                &format!(
                    "taipe --topic {TOPIC_A} search 'connection refused' --not panic --since 7d --kind tool_call"
                ),
                now(),
            )
            .unwrap();
        assert!(app.search_form.filters_expanded);
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Search,
                ..
            }
        )));
        let copied = app.copy_cli();
        assert_eq!(
            copied,
            format!(
                "taipe --topic {TOPIC_A} search 'connection refused' --not panic --kind tool_call --since 7d"
            )
        );

        let show_effects = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        assert!(show_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Show,
                payload,
            } if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.entry == "zzzzzzzz")
        )));
        assert_eq!(
            app.copy_show_cli().as_deref(),
            Some(format!("taipe --topic {TOPIC_A} show zzzzzzzz").as_str())
        );

        let _ = app.apply_jump("mmmmmmmm", now()).unwrap();
        assert!(matches!(app.route, Route::Show(ref r) if r.entry == "mmmmmmmm"));

        let _ = app.apply_jump("0d54d8fc", now()).unwrap();
        assert!(matches!(app.route, Route::Session(ref r) if r.handle == "0d54d8fc"));
    }

    #[test]
    fn keyboard_shortcuts_drive_navigation_selection_context_and_modal() {
        let mut app = AppState::default();
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        assert_eq!(app.handle_key(key("/"), now()), []);

        let _ = app.on_authenticated(now());
        assert_eq!(
            app.handle_key(key("/"), now()),
            vec![AppEffect::FocusSearchInput]
        );
        assert_eq!(
            app.handle_key(key("g"), now()),
            vec![AppEffect::FocusJumpInput]
        );
        assert!(!app.search_form.filters_expanded);
        let _ = app.handle_key(key("f"), now());
        assert!(app.search_form.filters_expanded);

        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        let effects = app.handle_key(key("j"), now());
        assert_eq!(app.hits.selected_index, Some(1));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Show,
                payload,
            } if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.entry == "yyyyyyyy")
        )));

        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("yyyyyyyy".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::Prompt,
                    ts: None,
                    session: None,
                    tool: None,
                    text: "hi".to_owned(),
                    start: 0,
                    len: 2,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: true,
            more_after: true,
        });
        assert!(app.handle_key(key("["), now()).iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { payload, .. }
                if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.before == 10 && args.after == 0)
        )));
        assert!(app.handle_key(key("]"), now()).iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { payload, .. }
                if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.before == 0 && args.after == 10)
        )));

        let _ = app.handle_key(key("?"), now());
        assert!(app.shortcuts_modal_open);
        assert_eq!(app.handle_key(key("2"), now()), []);
        let _ = app.handle_key(key("Escape"), now());
        assert!(!app.shortcuts_modal_open);

        let _ = app.handle_key(key("2"), now());
        assert!(matches!(app.route, Route::Sessions(_)));
        let _ = app.handle_key(key("1"), now());
        assert!(matches!(app.route, Route::Search(_)));

        assert!(matches!(
            app.handle_key(key("c"), now()).as_slice(),
            [AppEffect::CopyToClipboard(cmd)] if cmd.starts_with("taipe ")
        ));
    }

    #[test]
    fn idle_status_disconnect_and_topic_auto_selection_work_cleanly() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        app.sync_connection_status(ConnectionPhase::IdleClosed, false);
        assert_eq!(
            app.auth,
            AuthState::Authenticated {
                status: ConnectionStatus::Ready
            }
        );
        assert_eq!(ConnectionStatus::Ready.label(), "Ready (authenticated)");

        app.sync_connection_status(ConnectionPhase::Connecting, false);
        assert_eq!(
            app.auth,
            AuthState::Authenticated {
                status: ConnectionStatus::Connecting
            }
        );
        app.sync_connection_status(
            ConnectionPhase::Ready {
                max_in_flight: 2,
                expires_at_ms: 60_000,
            },
            true,
        );
        assert_eq!(
            app.auth,
            AuthState::Authenticated {
                status: ConnectionStatus::Retrying
            }
        );

        let _ = app.cycle_theme();
        let saved_theme = app.prefs.theme;
        assert_eq!(app.disconnect(), vec![AppEffect::DisconnectTransport]);
        assert!(!app.auth.is_authenticated());
        assert_eq!(app.hits.hits, []);
        assert!(app.show.is_none());
        assert_eq!(app.prefs.theme, saved_theme);

        let _ = app.on_authenticated(now());
        let topic_effects = app.on_topics_page(
            TopicPage {
                topics: vec![topic(TOPIC_A, "agents", true, true)],
                more: false,
            },
            false,
            now(),
        );
        assert_eq!(
            app.topics.selected.topic_id(),
            Some(TopicId(TOPIC_A.parse::<HexTopicId>().unwrap().0.0))
        );
        assert!(topic_effects.contains(&AppEffect::SetHash(app.route.to_hash())));
    }

    #[test]
    fn ambiguous_session_show_and_excluded_session_substitute_correctly() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let cursor = SealedCursor::new(b"sess-cursor".to_vec().into()).unwrap();

        let _ = app.navigate(
            Route::Session(SessionRoute {
                topic: RouteTopic::Default,
                handle: "0d".to_owned(),
                kinds: vec![Kind::Prompt],
                limit: 20,
                cursor: Some(Cursor(cursor.clone())),
            }),
            now(),
        );
        app.on_session_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d54d8fc", true), candidate("0d99aaaa", false)],
            more: false,
        }));
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Session, 0, now())
            .unwrap();
        assert_eq!(app.sessions.reader.as_ref().unwrap().handle, "0d54d8fc");
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Session, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { args, .. } if args.query.after == Some(cursor.clone()))
        )));

        let mut show_route = ShowRoute::new(RouteTopic::Default, "zyx");
        show_route.before = Some(2);
        show_route.after = Some(4);
        show_route.from = Some(taipe_query_cli::Position(
            taipe_core::search::TextPosition { doc: 0, offset: 50 },
        ));
        let _ = app.navigate(Route::Show(show_route), now());
        app.on_show_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Entry),
            candidates: vec![candidate("zyxwvuts", false)],
            more: false,
        }));
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Show, 0, now())
            .unwrap();
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Show, payload }
                if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.entry == "zyxwvuts" && args.before == 2 && args.after == 4 && args.from.is_none())
        )));

        let effects = app
            .apply_jump(&format!("taipe topics --after {TOPIC_A}"), now())
            .unwrap();
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Topics, payload }
                if matches!(payload.as_ref(), QueryPayload::List(ListArgs { after: Some(_) }))
        )));

        let _ = app.search_in_session("0d54d8fc", now());
        assert!(app.search_form.filters_expanded);
        assert_eq!(app.search_form.sessions, vec!["0d54d8fc".to_owned()]);
    }

    #[test]
    fn deep_linked_search_and_show_dispatches_both_without_duplicating_show() {
        let route = Route::Search(SearchRoute {
            topic: RouteTopic::Id(TOPIC_A.parse().unwrap()),
            terms: vec!["error".to_owned()],
            selected: Some("yyyyyyyy".to_owned()),
            ..SearchRoute::default()
        });
        let mut app = AppState::new(UiPrefs::default(), route);
        let effects = app.on_authenticated(now());
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Search,
                ..
            }
        )));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Show,
                payload,
            } if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.entry == "yyyyyyyy")
        )));

        let after_search = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        assert_eq!(after_search, []);
        assert_eq!(app.hits.selected_index, Some(1));
    }

    #[test]
    fn paginated_load_more_ambiguous_and_deadline_preserve_cursor_and_append() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        app.search_form.query_input = "error".to_owned();
        app.search_form.sessions = vec!["0d".to_owned()];
        app.search_form.since = "7d".to_owned();
        let _ = app.submit_search(now()).unwrap();

        let c1 = SealedCursor::new(b"page2-cursor".to_vec().into()).unwrap();
        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz")],
                next: Some(c1.clone()),
            },
            false,
        );

        let next_args = app.hits.begin_load_more().unwrap();
        assert_eq!(next_args.query.after, Some(c1.clone()));
        assert_eq!(
            app.hits.active_query.as_ref().unwrap().query.after,
            Some(c1.clone())
        );

        app.on_search_error(&DeliverError::Failure(Failure::Deadline));
        assert!(app.hits.error.as_ref().unwrap().can_restart_from_first_page);

        let _ = app.hits.begin_load_more().unwrap();
        app.on_search_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d54d8fc", true), candidate("0d99aaaa", false)],
            more: false,
        }));
        let amb = app.hits.ambiguous.as_ref().unwrap();
        assert_eq!(amb.pending_cursor, Some(c1.clone()));
        assert!(amb.for_load_more);

        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Search, 0, now())
            .unwrap();
        assert!(app.hits.loading_more);
        assert!(!app.hits.loading);
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Search, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { args, .. } if args.query.after == Some(c1.clone()))
        )));
        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("yyyyyyyy")],
                next: None,
            },
            app.hits.loading_more,
        );
        assert_eq!(app.hits.hits.len(), 2);

        let _ = app.navigate(
            Route::Session(SessionRoute::new(RouteTopic::Default, "0d")),
            now(),
        );
        let sc1 = SealedCursor::new(b"sess-p2".to_vec().into()).unwrap();
        app.sessions.reader.as_mut().unwrap().apply_first_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz")],
                next: Some(sc1.clone()),
            },
            &app.prefs,
        );
        let _ = app
            .sessions
            .reader
            .as_mut()
            .unwrap()
            .begin_load_more()
            .unwrap();
        app.on_session_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d54d8fc", true), candidate("0d99aaaa", false)],
            more: false,
        }));
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Session, 0, now())
            .unwrap();
        assert!(app.sessions.reader.as_ref().unwrap().loading_more);
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Session, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { args, .. } if args.query.after == Some(sc1.clone()))
        )));

        let _ = app.navigate(Route::Sessions(SessionsRoute::default()), now());
        let slc = SealedCursor::new(b"list-p2".to_vec().into()).unwrap();
        app.sessions.apply_list_first_page(Page {
            hits: vec![sample_hit("zzzzzzzz")],
            next: Some(slc),
        });
        let _ = app.sessions.begin_list_more().unwrap();
        app.on_sessions_error(&DeliverError::Failure(Failure::Deadline));
        assert!(
            app.sessions
                .error
                .as_ref()
                .unwrap()
                .can_restart_from_first_page
        );
    }

    #[test]
    fn copy_cli_never_combines_cursor_with_time_range_or_stale_edited_form() {
        let c1 = Cursor(SealedCursor::new(b"cursor-page".to_vec().into()).unwrap());
        let route_both = Route::Search(SearchRoute {
            topic: RouteTopic::Default,
            terms: vec!["error".to_owned()],
            since: Some("7d".parse().unwrap()),
            until: Some("1h".parse().unwrap()),
            cursor: Some(c1.clone()),
            ..SearchRoute::default()
        });
        let cli = route_both.to_query_command().format_cli();
        assert!(cli.contains("--cursor"), "{cli}");
        assert!(!cli.contains("--since"), "{cli}");
        assert!(!cli.contains("--until"), "{cli}");

        let sessions_both = Route::Sessions(SessionsRoute {
            topic: RouteTopic::Default,
            since: Some("7d".parse().unwrap()),
            until: Some("1h".parse().unwrap()),
            limit: 20,
            cursor: Some(c1.clone()),
        });
        let scli = sessions_both.to_query_command().format_cli();
        assert!(scli.contains("--cursor"), "{scli}");
        assert!(!scli.contains("--since"), "{scli}");

        let mut app = AppState::new(
            UiPrefs::default(),
            Route::Search(SearchRoute {
                topic: RouteTopic::Default,
                terms: vec!["error".to_owned()],
                cursor: Some(c1.clone()),
                ..SearchRoute::default()
            }),
        );
        assert!(app.copy_cli().contains("--cursor"));
        app.search_form.query_input = "panic".to_owned();
        let edited_cli = app.copy_cli();
        assert!(edited_cli.contains("panic"), "{edited_cli}");
        assert!(!edited_cli.contains("--cursor"), "{edited_cli}");

        let mut sessions_app = AppState::new(
            UiPrefs::default(),
            Route::Sessions(SessionsRoute {
                topic: RouteTopic::Default,
                since: None,
                until: None,
                limit: 20,
                cursor: Some(c1.clone()),
            }),
        );
        assert!(sessions_app.copy_cli().contains("--cursor"));
        sessions_app.sessions.since = "24h".to_owned();
        let edited_sessions = sessions_app.copy_cli();
        assert!(edited_sessions.contains("--since 24h"), "{edited_sessions}");
        assert!(!edited_sessions.contains("--cursor"), "{edited_sessions}");

        let mut reader_app = AppState::new(
            UiPrefs::default(),
            Route::Session(SessionRoute {
                topic: RouteTopic::Default,
                handle: "0d54d8fc".to_owned(),
                kinds: vec![Kind::Prompt],
                limit: 20,
                cursor: Some(c1),
            }),
        );
        assert!(reader_app.copy_cli().contains("--cursor"));
        reader_app
            .sessions
            .reader
            .as_mut()
            .unwrap()
            .toggle_kind(Kind::Response);
        let edited_reader = reader_app.copy_cli();
        assert!(edited_reader.contains("--kind response"), "{edited_reader}");
        assert!(!edited_reader.contains("--cursor"), "{edited_reader}");
    }

    #[test]
    fn multi_topic_default_route_redispatches_after_topics_list_resolves() {
        let mut app = AppState::new(
            UiPrefs::default(),
            Route::Show(ShowRoute::new(RouteTopic::Default, "zyxwvuts")),
        );
        let _ = app.on_authenticated(now());
        app.on_show_error(&DeliverError::Failure(Failure::Denied));
        assert!(app.show.as_ref().unwrap().error.is_some());

        let effects = app.on_topics_page(
            TopicPage {
                topics: vec![
                    topic(TOPIC_A, "agents", true, true),
                    topic(TOPIC_B, "ops", true, true),
                ],
                more: false,
            },
            false,
            now(),
        );
        let expected_topic = TOPIC_A.parse::<HexTopicId>().unwrap();
        assert_eq!(app.route.topic(), RouteTopic::Id(expected_topic));
        assert_eq!(
            app.show.as_ref().unwrap().topic,
            RouteTopic::Id(expected_topic)
        );
        assert!(app.show.as_ref().unwrap().error.is_none());
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Show)));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Show, payload }
                if matches!(payload.as_ref(), QueryPayload::Show { topic: Some(id), args } if *id == expected_topic.0 && args.entry == "zyxwvuts")
        )));
    }

    #[test]
    fn navigate_clears_stale_cross_topic_and_cross_view_state_and_cancels_slots() {
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let topic_b = RouteTopic::Id(TOPIC_B.parse().unwrap());
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let _ = app.navigate(
            Route::Search(SearchRoute {
                topic: topic_a,
                terms: vec!["error".to_owned()],
                ..SearchRoute::default()
            }),
            now(),
        );
        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz")],
                next: None,
            },
            false,
        );
        assert!(app.show.is_some());
        assert_eq!(app.hits.hits.len(), 1);

        let effects = app.select_topic(topic_b, now());
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Search)));
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Show)));
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Sessions)));
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Session)));
        assert_eq!(app.hits.hits, []);
        assert!(app.show.is_none());

        let show_effects = app.navigate(Route::Show(ShowRoute::new(topic_b, "yyyyyyyy")), now());
        assert!(show_effects.contains(&AppEffect::CancelSlot(RequestSlot::Search)));
        let ignored = app.on_search_page(
            Page {
                hits: vec![sample_hit("xxxxxxxx")],
                next: None,
            },
            false,
        );
        assert_eq!(ignored, []);
        assert_eq!(app.hits.hits, []);
    }

    #[test]
    fn keyboard_shortcuts_are_gated_by_active_route() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("zzzzzzzz".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::Prompt,
                    ts: None,
                    session: None,
                    tool: None,
                    text: "hi".to_owned(),
                    start: 0,
                    len: 2,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: true,
            more_after: true,
        });

        let _ = app.navigate(
            Route::Show(ShowRoute::new(RouteTopic::Default, "zzzzzzzz")),
            now(),
        );
        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("zzzzzzzz".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::Prompt,
                    ts: None,
                    session: None,
                    tool: None,
                    text: "hi".to_owned(),
                    start: 0,
                    len: 2,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: true,
            more_after: true,
        });
        assert_eq!(app.handle_key(key("j"), now()), []);
        assert_eq!(app.handle_key(key("k"), now()), []);
        let before_filters = app.search_form.filters_expanded;
        assert_eq!(app.handle_key(key("f"), now()), []);
        assert_eq!(app.search_form.filters_expanded, before_filters);
        assert_ne!(app.handle_key(key("["), now()), []);

        let _ = app.navigate(Route::Sessions(SessionsRoute::default()), now());
        assert_eq!(app.handle_key(key("j"), now()), []);
        assert_eq!(app.handle_key(key("k"), now()), []);
        assert_eq!(app.handle_key(key("["), now()), []);
        assert_eq!(app.handle_key(key("]"), now()), []);
        assert_eq!(app.handle_key(key("f"), now()), []);
    }

    #[test]
    fn excluded_session_session_false_cursor_and_search_time_clear_work_on_ambiguous() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let cursor = SealedCursor::new(b"excl-cursor".to_vec().into()).unwrap();

        let _ = app.navigate(
            Route::Search(SearchRoute {
                topic: RouteTopic::Default,
                terms: vec!["error".to_owned()],
                exclude_sessions: vec!["aa".to_owned()],
                since: Some("7d".parse().unwrap()),
                until: Some("1h".parse().unwrap()),
                cursor: Some(Cursor(cursor.clone())),
                ..SearchRoute::default()
            }),
            now(),
        );
        app.on_search_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::ExcludedSession(0)),
            candidates: vec![candidate("aa11bb22", true)],
            more: false,
        }));
        assert_eq!(app.hits.ambiguous.as_ref().unwrap().given, "aa");
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Search, 0, now())
            .unwrap();
        assert_eq!(
            app.search_form.exclude_sessions,
            vec!["aa11bb22".to_owned()]
        );
        assert_eq!(app.search_form.since, "");
        assert_eq!(app.search_form.until, "");
        assert!(matches!(
            &app.route,
            Route::Search(r) if r.since.is_none() && r.until.is_none() && r.cursor.is_some()
        ));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Search, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { args, .. } if args.query.after == Some(cursor.clone()))
        )));

        let _ = app.navigate(
            Route::Session(SessionRoute {
                topic: RouteTopic::Default,
                handle: "0d".to_owned(),
                kinds: Vec::new(),
                limit: 20,
                cursor: Some(Cursor(cursor)),
            }),
            now(),
        );
        app.on_session_error(&DeliverError::Failure(Failure::Ambiguous {
            input: Some(Input::Session(0)),
            candidates: vec![candidate("0d99aaaa", false)],
            more: false,
        }));
        let effects = app
            .select_ambiguous_candidate(AmbiguousTarget::Session, 0, now())
            .unwrap();
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Session, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { args, .. } if args.query.after.is_none())
        )));
    }

    #[test]
    fn submit_search_select_topic_select_hit_and_copy_cli_cover_all_views() {
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let topic_b = RouteTopic::Id(TOPIC_B.parse().unwrap());
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());

        app.search_form.query_input = "ab".to_owned();
        assert!(matches!(
            app.submit_search(now()),
            Err(SearchValidationError::Query(_))
        ));

        app.search_form.query_input = "error".to_owned();
        let effects = app.submit_search(now()).unwrap();
        assert!(effects.contains(&AppEffect::CancelSlot(RequestSlot::Show)));
        assert!(effects.iter().any(|e| matches!(e, AppEffect::SetHash(_))));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Search,
                ..
            }
        )));

        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        assert_eq!(app.select_hit(99), []);
        let hit_effects = app.select_hit(1);
        assert_eq!(app.hits.selected_index, Some(1));
        assert!(hit_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Show, payload }
                if matches!(payload.as_ref(), QueryPayload::Show { args, .. } if args.entry == "yyyyyyyy")
        )));

        let _ = app.select_topic(topic_a, now());
        assert!(matches!(
            &app.route,
            Route::Search(r) if r.topic == topic_a && r.cursor.is_none() && r.selected.is_none()
        ));

        let _ = app
            .apply_jump(
                &format!("taipe --topic {TOPIC_A} sessions --since 24h --limit 10"),
                now(),
            )
            .unwrap();
        assert_eq!(
            app.copy_cli(),
            format!("taipe --topic {TOPIC_A} sessions --since 24h --limit 10")
        );
        let _ = app.select_topic(topic_b, now());
        assert!(matches!(
            &app.route,
            Route::Sessions(r) if r.topic == topic_b && r.cursor.is_none()
        ));

        let _ = app
            .apply_jump(
                &format!("taipe --topic {TOPIC_B} session 0d54d8fc --kind prompt --limit 15"),
                now(),
            )
            .unwrap();
        assert_eq!(
            app.copy_cli(),
            format!("taipe --topic {TOPIC_B} session 0d54d8fc --kind prompt --limit 15")
        );
        let _ = app.select_topic(topic_a, now());
        assert!(matches!(&app.route, Route::Search(r) if r.topic == topic_a));

        let _ = app
            .apply_jump(
                &format!("taipe --topic {TOPIC_A} show zyxwvuts -B 1 -A 2 --from 1:4096"),
                now(),
            )
            .unwrap();
        assert_eq!(
            app.copy_cli(),
            format!("taipe --topic {TOPIC_A} show zyxwvuts -B 1 -A 2 --from 1:4096")
        );
        let _ = app.select_topic(topic_b, now());
        assert!(matches!(&app.route, Route::Search(r) if r.topic == topic_b));
    }

    #[test]
    fn cancelling_sessions_resets_loading_for_default_resolution_and_same_topic_return() {
        let mut app = AppState::new(
            UiPrefs::default(),
            Route::Session(SessionRoute::new(RouteTopic::Default, "0d54d8fc")),
        );
        let auth_effects = app.on_authenticated(now());
        assert!(app.sessions.loading);
        assert!(auth_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Sessions,
                ..
            }
        )));

        let resolved_effects = app.on_topics_page(
            TopicPage {
                topics: vec![
                    topic(TOPIC_A, "agents", true, true),
                    topic(TOPIC_B, "ops", true, true),
                ],
                more: false,
            },
            false,
            now(),
        );
        let topic_a_id = TOPIC_A.parse::<HexTopicId>().unwrap().0;
        assert!(resolved_effects.contains(&AppEffect::CancelSlot(RequestSlot::Sessions)));
        assert!(resolved_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Sessions, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { topic: Some(id), .. } if *id == topic_a_id)
        )));
        assert!(resolved_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Session, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { topic: Some(id), .. } if *id == topic_a_id)
        )));

        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let leave_effects = app.navigate(
            Route::Search(SearchRoute {
                topic: topic_a,
                ..SearchRoute::default()
            }),
            now(),
        );
        assert!(leave_effects.contains(&AppEffect::CancelSlot(RequestSlot::Sessions)));
        assert!(!app.sessions.loading);

        let return_effects = app.navigate(
            Route::Session(SessionRoute::new(topic_a, "0d54d8fc")),
            now(),
        );
        assert!(return_effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue { slot: RequestSlot::Sessions, payload }
                if matches!(payload.as_ref(), QueryPayload::Search { topic: Some(id), .. } if *id == topic_a_id)
        )));
    }

    #[test]
    fn go_home_resets_to_empty_search_on_current_topic() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let _ = app.navigate(
            Route::Search(SearchRoute {
                topic: topic_a,
                terms: vec!["panic".to_owned()],
                selected: Some("mmmmmmmm".to_owned()),
                ..SearchRoute::default()
            }),
            now(),
        );
        app.search_form.filters_expanded = true;

        let effects = app.go_home(now());
        assert_eq!(
            app.route,
            Route::Search(SearchRoute {
                topic: topic_a,
                ..SearchRoute::default()
            })
        );
        assert_eq!(app.topics.selected, topic_a);
        assert_eq!(app.search_form.query_input, "");
        assert!(!app.search_form.filters_expanded);
        assert_eq!(app.hits.hits.len(), 0);
        assert!(app.show.is_none());
        assert!(effects.contains(&AppEffect::SetHash(format!("#/t/{TOPIC_A}/search"))));
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "covers h/l/j/k pane switching across Sessions, Session reader, and Show"
    )]
    fn vim_navigation_steps_sessions_and_switches_panes_with_h_l_j_k() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        let _ = app.navigate(Route::Sessions(SessionsRoute::default()), now());
        let mut sess_a = sample_hit("zzzzzzzz");
        sess_a.session = Some(Printed("aaaa1111".to_owned()));
        let mut sess_b = sample_hit("yyyyyyyy");
        sess_b.session = Some(Printed("bbbb2222".to_owned()));
        app.sessions.apply_list_first_page(Page {
            hits: vec![sess_a, sess_b],
            next: None,
        });

        let effects = app.handle_key(key("j"), now());
        assert_eq!(app.active_pane, ActivePane::Left);
        assert!(matches!(&app.route, Route::Session(r) if r.handle == "aaaa1111"));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Session,
                ..
            }
        )));

        let _ = app.handle_key(key("j"), now());
        assert!(matches!(&app.route, Route::Session(r) if r.handle == "bbbb2222"));
        let _ = app.handle_key(key("k"), now());
        assert!(matches!(&app.route, Route::Session(r) if r.handle == "aaaa1111"));

        let prefs = app.prefs.clone();
        app.sessions.reader.as_mut().unwrap().apply_first_page(
            Page {
                hits: vec![sample_hit("kkkkkkkk"), sample_hit("mmmmmmmm")],
                next: None,
            },
            &prefs,
        );

        let _ = app.handle_key(key("l"), now());
        assert_eq!(app.active_pane, ActivePane::Right);
        assert_eq!(app.sessions.reader.as_ref().unwrap().focused_entry, Some(0));
        let _ = app.handle_key(key("j"), now());
        assert_eq!(app.sessions.reader.as_ref().unwrap().focused_entry, Some(1));
        let _ = app.handle_key(key("k"), now());
        assert_eq!(app.sessions.reader.as_ref().unwrap().focused_entry, Some(0));
        let _ = app.handle_key(key("h"), now());
        assert_eq!(app.active_pane, ActivePane::Left);

        let _ = app.navigate(
            Route::Show(ShowRoute::new(RouteTopic::Default, "mmmmmmmm")),
            now(),
        );
        assert_eq!(app.active_pane, ActivePane::Right);
        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("mmmmmmmm".to_owned()),
                named: true,
                redacted: false,
                docs: vec![
                    ShownDoc {
                        kind: Kind::Prompt,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "doc0".to_owned(),
                        start: 0,
                        len: 4,
                        truncated: false,
                    },
                    ShownDoc {
                        kind: Kind::Response,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "doc1".to_owned(),
                        start: 0,
                        len: 4,
                        truncated: false,
                    },
                ],
                more: None,
            }],
            more_before: false,
            more_after: false,
        });
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("mmmmmmmm".to_owned(), 0))
        );
        let _ = app.handle_key(key("j"), now());
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("mmmmmmmm".to_owned(), 1))
        );
        let toggled = app.show.as_mut().unwrap().toggle_focused_doc_collapse();
        assert_eq!(toggled, Some(("mmmmmmmm".to_owned(), 1, true)));
        let _ = app.handle_key(key("k"), now());
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("mmmmmmmm".to_owned(), 0))
        );
    }

    #[test]
    fn slash_shortcut_switches_to_search_or_scopes_to_session_when_reading() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        let _ = app.navigate(Route::Show(ShowRoute::new(topic_a, "mmmmmmmm")), now());
        let effects = app.handle_key(key("/"), now());
        assert!(matches!(&app.route, Route::Search(r) if r.topic == topic_a));
        assert!(effects.contains(&AppEffect::FocusSearchInput));

        let _ = app.navigate(
            Route::Session(SessionRoute::new(topic_a, "0d54d8fc")),
            now(),
        );
        assert_eq!(app.active_pane, ActivePane::Left);
        let effects_left = app.handle_key(key("/"), now());
        assert!(matches!(
            &app.route,
            Route::Search(r) if r.topic == topic_a && r.sessions.is_empty()
        ));
        assert!(effects_left.contains(&AppEffect::FocusSearchInput));

        let _ = app.navigate(
            Route::Session(SessionRoute::new(topic_a, "0d54d8fc")),
            now(),
        );
        app.focus_pane(ActivePane::Right);
        let effects_right = app.handle_key(key("/"), now());
        assert!(matches!(
            &app.route,
            Route::Search(r) if r.topic == topic_a && r.sessions == vec!["0d54d8fc".to_owned()]
        ));
        assert!(app.search_form.filters_expanded);
        assert!(effects_right.contains(&AppEffect::FocusSearchInput));
    }

    #[test]
    fn set_timezone_and_search_show_pane_navigation_edge_cases() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        let tz_effects =
            app.set_timezone(crate::format::TimezoneMode::Named("Asia/Tokyo".to_owned()));
        assert!(matches!(
            tz_effects.as_slice(),
            [AppEffect::SavePrefs(json)] if json.contains("Asia/Tokyo")
        ));

        let _ = app.on_search_page(
            Page {
                hits: vec![sample_hit("zzzzzzzz"), sample_hit("yyyyyyyy")],
                next: None,
            },
            false,
        );
        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("zzzzzzzz".to_owned()),
                named: true,
                redacted: false,
                docs: vec![
                    ShownDoc {
                        kind: Kind::Prompt,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d0".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                    ShownDoc {
                        kind: Kind::Response,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d1".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                ],
                more: None,
            }],
            more_before: false,
            more_after: false,
        });
        let _ = app.handle_key(key("l"), now());
        assert_eq!(app.active_pane, ActivePane::Right);
        assert_eq!(app.handle_key(key("j"), now()), []);
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("zzzzzzzz".to_owned(), 1))
        );
        assert_eq!(app.handle_key(key("k"), now()), []);
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("zzzzzzzz".to_owned(), 0))
        );
        assert_eq!(app.handle_key(key("Enter"), now()), []);
        let _ = app.handle_key(key("h"), now());
        let _ = app.handle_key(key("j"), now());
        assert_eq!(app.hits.selected_index, Some(1));
        let _ = app.handle_key(key("k"), now());
        assert_eq!(app.hits.selected_index, Some(0));

        let _ = app.navigate(Route::Show(ShowRoute::new(topic_a, "zzzzzzzz")), now());
        let _ = app.handle_key(key("h"), now());
        assert_eq!(app.active_pane, ActivePane::Right);

        let _ = app.navigate(
            Route::Session(SessionRoute::new(topic_a, "aaaa1111")),
            now(),
        );
        let mut sess = sample_hit("zzzzzzzz");
        sess.session = Some(Printed("aaaa1111".to_owned()));
        app.sessions.apply_list_first_page(Page {
            hits: vec![sess],
            next: None,
        });
        assert_eq!(app.handle_key(key("j"), now()), []);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "verifies Shift+G jump-to-last across Search hits, Show docs, Sessions list, and Session reader"
    )]
    fn shift_g_jumps_focus_to_last_item_in_active_pane() {
        let mut app = AppState::default();
        let _ = app.on_authenticated(now());
        let topic_a = RouteTopic::Id(TOPIC_A.parse().unwrap());
        let key = |k: &'static str| KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        };

        let _ = app.navigate(
            Route::Search(SearchRoute {
                topic: topic_a,
                terms: vec!["q".to_owned()],
                ..SearchRoute::default()
            }),
            now(),
        );
        assert_eq!(app.handle_key(key("G"), now()), []);
        let _ = app.on_search_page(
            Page {
                hits: vec![
                    sample_hit("zzzzzzzz"),
                    sample_hit("yyyyyyyy"),
                    sample_hit("xxxxxxxx"),
                ],
                next: None,
            },
            false,
        );
        let effects = app.handle_key(key("G"), now());
        assert_eq!(app.hits.selected_index, Some(2));
        assert!(effects.iter().any(|e| matches!(
            e,
            AppEffect::Enqueue {
                slot: RequestSlot::Show,
                ..
            }
        )));
        assert_eq!(app.handle_key(key("G"), now()), []);

        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("xxxxxxxx".to_owned()),
                named: true,
                redacted: false,
                docs: vec![
                    ShownDoc {
                        kind: Kind::Prompt,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d0".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                    ShownDoc {
                        kind: Kind::Response,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d1".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                ],
                more: None,
            }],
            more_before: false,
            more_after: false,
        });
        let _ = app.handle_key(key("l"), now());
        assert_eq!(app.handle_key(key("G"), now()), []);
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("xxxxxxxx".to_owned(), 1))
        );

        let _ = app.navigate(Route::Show(ShowRoute::new(topic_a, "xxxxxxxx")), now());
        app.apply_show_initial(Shown {
            entries: vec![ShownEntry {
                reference: Printed("xxxxxxxx".to_owned()),
                named: true,
                redacted: false,
                docs: vec![
                    ShownDoc {
                        kind: Kind::Prompt,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d0".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                    ShownDoc {
                        kind: Kind::Response,
                        ts: None,
                        session: None,
                        tool: None,
                        text: "d1".to_owned(),
                        start: 0,
                        len: 2,
                        truncated: false,
                    },
                ],
                more: None,
            }],
            more_before: false,
            more_after: false,
        });
        assert_eq!(app.handle_key(key("G"), now()), []);
        assert_eq!(
            app.show.as_ref().unwrap().focused_doc,
            Some(("xxxxxxxx".to_owned(), 1))
        );

        let _ = app.navigate(Route::Sessions(SessionsRoute::default()), now());
        assert_eq!(app.handle_key(key("G"), now()), []);
        let mut s1 = sample_hit("zzzzzzzz");
        s1.session = Some(Printed("aaaa1111".to_owned()));
        let mut s2 = sample_hit("yyyyyyyy");
        s2.session = Some(Printed("bbbb2222".to_owned()));
        app.sessions.apply_list_first_page(Page {
            hits: vec![s1, s2],
            next: None,
        });
        let _ = app.handle_key(key("G"), now());
        assert!(matches!(&app.route, Route::Session(r) if r.handle == "bbbb2222"));
        assert_eq!(app.handle_key(key("G"), now()), []);

        let prefs = app.prefs.clone();
        app.sessions.reader.as_mut().unwrap().apply_first_page(
            Page {
                hits: vec![sample_hit("kkkkkkkk"), sample_hit("mmmmmmmm")],
                next: None,
            },
            &prefs,
        );
        let _ = app.handle_key(key("l"), now());
        assert_eq!(app.handle_key(key("G"), now()), []);
        assert_eq!(app.sessions.reader.as_ref().unwrap().focused_entry, Some(1));
    }
}
