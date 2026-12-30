//! Async WebSocket + `taipe-wire` `Noise_IKhfs` query transport.

#[cfg(target_arch = "wasm32")]
mod browser;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use taipe_wire::Random;
use taipe_wire::noise::{ClientHandshake, Established, Transport};
use taipe_wire::query::{self, Event as QueryEvent, Failure, QueryClient, SendError};

use crate::credential::WebCredential;
use crate::queue::{
    ConnectionLoss, ConnectionPhase, DeliverError, QueryAnswer, QueryPayload, QueueAction,
    QueueRequestId, RequestQueue, RequestSlot, RetryStatus,
};

#[cfg(target_arch = "wasm32")]
pub use browser::{BrowserClock, BrowserConnector, same_origin_ws_url};

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum TransportError {
    #[error("unsupported location protocol `{0}`; expected `http:` or `https:`")]
    UnsupportedProtocol(String),
    #[error("location host is empty or invalid")]
    InvalidHost,
    #[error("not authenticated")]
    NotAuthenticated,
    #[error("failed to open WebSocket: {0}")]
    SocketOpen(String),
    #[error("failed to send WebSocket bytes: {0}")]
    SocketSend(String),
    #[error("browser API unavailable: {0}")]
    Browser(String),
}

/// Maps `window.location.protocol` and `window.location.host` to the
/// same-origin `/ws` WebSocket URL (`https:` -> `wss://`, `http:` -> `ws://`).
///
/// # Errors
///
/// Returns [`TransportError::UnsupportedProtocol`] for any protocol other than
/// `http:` or `https:`, and [`TransportError::InvalidHost`] if `host` is empty
/// or contains disallowed URL characters.
pub fn ws_url_for_location(protocol: &str, host: &str) -> Result<String, TransportError> {
    let scheme = if protocol.eq_ignore_ascii_case("https:") {
        "wss"
    } else if protocol.eq_ignore_ascii_case("http:") {
        "ws"
    } else {
        return Err(TransportError::UnsupportedProtocol(protocol.to_owned()));
    };
    if host.is_empty()
        || host.bytes().any(|b| {
            b.is_ascii_control()
                || b.is_ascii_whitespace()
                || matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\')
        })
    {
        return Err(TransportError::InvalidHost);
    }
    Ok(format!("{scheme}://{host}/ws"))
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum SocketEvent {
    Open,
    Binary(Vec<u8>),
    Closed {
        code: u16,
        reason: String,
        was_clean: bool,
    },
    Error(String),
    ProtocolError(String),
}

pub trait ByteSocket {
    /// Sends a binary message containing `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::SocketSend`] if the underlying socket rejects
    /// the write.
    fn send(&mut self, bytes: &[u8]) -> Result<(), TransportError>;

    /// Detaches event listeners and closes the socket.
    fn close(&mut self);
}

pub trait SocketConnector {
    /// Opens a connection to `url`, delivering socket lifecycle events to
    /// `on_event`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::SocketOpen`] if the socket cannot be created.
    fn connect(
        &self,
        url: &str,
        on_event: Box<dyn Fn(SocketEvent)>,
    ) -> Result<Box<dyn ByteSocket>, TransportError>;
}

/// Handle to a scheduled one-shot timer; dropping cancels it.
pub trait TimerHandle {
    fn cancel(&mut self);
}

pub trait TransportClock {
    fn now_ms(&self) -> u64;
    fn wall(&self) -> Timestamp;
    fn schedule(&self, delay_ms: u64, callback: Box<dyn FnOnce()>) -> Box<dyn TimerHandle>;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TransportConfig {
    pub handshake_timeout_ms: u64,
    pub retry_countdown_interval_ms: Option<u64>,
}

impl TransportConfig {
    /// Handshake timeout matching `docs/spec/search.md` (10 s).
    pub const DEFAULT_HANDSHAKE_TIMEOUT_MS: u64 = 10_000;
    /// Refresh interval for live `BUSY`/`UNAVAILABLE` countdown banners.
    pub const DEFAULT_COUNTDOWN_INTERVAL_MS: u64 = 250;
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            handshake_timeout_ms: Self::DEFAULT_HANDSHAKE_TIMEOUT_MS,
            retry_countdown_interval_ms: Some(Self::DEFAULT_COUNTDOWN_INTERVAL_MS),
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub enum TransportEvent {
    Authenticated,
    AuthFailed(String),
    Disconnected,
    StatusChanged {
        phase: ConnectionPhase,
        active_retry: Option<RetryStatus>,
    },
    Deliver {
        id: QueueRequestId,
        slot: RequestSlot,
        outcome: Result<QueryAnswer, DeliverError>,
    },
}

struct EstablishedStage {
    transport: Transport,
    client: QueryClient,
    wire_to_queue: BTreeMap<u64, QueueRequestId>,
}

enum ActiveStage {
    Handshaking {
        handshake: ClientHandshake<query::Limits>,
        pending_hello: Option<Vec<u8>>,
        opened: bool,
        received_any: bool,
    },
    Established(Box<EstablishedStage>),
}

struct ActiveConnection {
    id: u64,
    socket: Option<Box<dyn ByteSocket>>,
    stage: ActiveStage,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TimerKind {
    Handshake(u64),
    Ttl(u64),
    Retry(u64),
    Countdown(u64),
}

enum DriverInput {
    Socket(u64, SocketEvent),
    Timer(TimerKind),
}

enum SideEffect {
    Connect {
        conn_id: u64,
    },
    Send {
        conn_id: u64,
        bytes: Vec<u8>,
    },
    CloseSocket {
        socket: Box<dyn ByteSocket>,
        final_bytes: Vec<u8>,
    },
    ScheduleTimer {
        kind: TimerKind,
        delay_ms: u64,
    },
    CancelTimer(Box<dyn TimerHandle>),
}

struct TransportState {
    credential: Option<WebCredential>,
    authenticated: bool,
    queue: RequestQueue,
    next_conn_id: u64,
    next_timer_token: u64,
    active: Option<ActiveConnection>,
    handshake_timer: Option<Box<dyn TimerHandle>>,
    ttl_timer: Option<Box<dyn TimerHandle>>,
    retry_timer: Option<Box<dyn TimerHandle>>,
    countdown_timer: Option<Box<dyn TimerHandle>>,
    pending_retry_token: Option<(u64, u64)>,
    pending_countdown_token: Option<u64>,
    last_status: Option<(ConnectionPhase, Option<RetryStatus>)>,
    side_effects: VecDeque<SideEffect>,
    events: VecDeque<TransportEvent>,
}

struct TransportCore {
    url: String,
    config: TransportConfig,
    connector: Box<dyn SocketConnector>,
    clock: Box<dyn TransportClock>,
    random: Arc<dyn Random + Send + Sync>,
    on_event: Rc<dyn Fn(TransportEvent)>,
    processing: Cell<bool>,
    pending_inputs: RefCell<VecDeque<DriverInput>>,
    state: RefCell<TransportState>,
}

struct ProcessingGuard<'a>(&'a Cell<bool>);

impl Drop for ProcessingGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Async query transport driving [`RequestQueue`], `Noise_IKhfs`, and
/// [`QueryClient`] over a [`ByteSocket`].
pub struct QueryTransport {
    core: Rc<TransportCore>,
}

impl QueryTransport {
    /// Caps each WebSocket binary message to 16 KiB so pipelined or maximum-size
    /// Noise frames stay well below the web server's 64 KiB WebSocket message cap.
    pub const MAX_OUTBOUND_CHUNK: usize = 16 * 1024;

    pub fn new(
        url: String,
        config: TransportConfig,
        connector: Box<dyn SocketConnector>,
        clock: Box<dyn TransportClock>,
        random: Arc<dyn Random + Send + Sync>,
        on_event: Box<dyn Fn(TransportEvent)>,
    ) -> Self {
        Self {
            core: Rc::new(TransportCore {
                url,
                config,
                connector,
                clock,
                random,
                on_event: Rc::from(on_event),
                processing: Cell::new(false),
                pending_inputs: RefCell::new(VecDeque::new()),
                state: RefCell::new(TransportState::new()),
            }),
        }
    }

    /// Creates a transport targeting the same-origin `/ws` endpoint using the
    /// browser's `WebSocket`, `Performance`, `Date`, `setTimeout`, and
    /// `OsRandom`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] if `window`, `window.performance`, or
    /// `window.location` is unavailable or uses an unsupported scheme or empty
    /// host.
    #[cfg(target_arch = "wasm32")]
    pub fn browser(on_event: Box<dyn Fn(TransportEvent)>) -> Result<Self, TransportError> {
        let url = same_origin_ws_url()?;
        let clock = BrowserClock::new()?;
        Ok(Self::new(
            url,
            TransportConfig::default(),
            Box::new(BrowserConnector),
            Box::new(clock),
            Arc::new(taipe_wire::OsRandom),
            on_event,
        ))
    }

    pub fn url(&self) -> &str {
        &self.core.url
    }

    pub fn is_authenticated(&self) -> bool {
        self.core.state.borrow().authenticated
    }

    pub fn has_credential(&self) -> bool {
        self.core.state.borrow().credential.is_some()
    }

    pub fn phase(&self) -> ConnectionPhase {
        self.core.state.borrow().current_phase()
    }

    pub fn active_retry(&self) -> Option<RetryStatus> {
        let now_ms = self.core.clock.now_ms();
        self.core.state.borrow().queue.active_retry(now_ms)
    }

    /// Stores `credential` in linear memory only and initiates a `Noise_IKhfs`
    /// handshake over `/ws`.
    pub fn authenticate(&self, credential: WebCredential) {
        let now_ms = self.core.clock.now_ms();
        let wall = self.core.clock.wall();
        {
            let mut state = self.core.state.borrow_mut();
            state.teardown_for_reset(true);
            state.credential = Some(credential);
            state.authenticated = false;
            state.last_status = None;
            state.start_connect(now_ms, wall, &self.core.random, self.core.config);
            state.emit_status_if_changed(now_ms);
        }
        TransportCore::drain_work(&self.core);
    }

    /// Enqueues a query request in `slot`, coalescing any superseded queued or
    /// retry-waiting request in the same slot.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::NotAuthenticated`] if no credential is loaded.
    pub fn enqueue(
        &self,
        slot: RequestSlot,
        payload: QueryPayload,
    ) -> Result<QueueRequestId, TransportError> {
        let now_ms = self.core.clock.now_ms();
        let wall = self.core.clock.wall();
        let id = {
            let mut state = self.core.state.borrow_mut();
            if state.credential.is_none() {
                return Err(TransportError::NotAuthenticated);
            }
            let (id, actions) = state.queue.enqueue(slot, payload, now_ms);
            state.apply_actions(actions, now_ms, wall, &self.core.random, self.core.config);
            state.sync_timers(now_ms, self.core.config);
            state.emit_status_if_changed(now_ms);
            id
        };
        TransportCore::drain_work(&self.core);
        Ok(id)
    }

    /// Cancels waiting `BUSY`/`UNAVAILABLE` retry timers (all slots when `None`).
    pub fn cancel_retry(&self, slot: Option<RequestSlot>) {
        let now_ms = self.core.clock.now_ms();
        let wall = self.core.clock.wall();
        {
            let mut state = self.core.state.borrow_mut();
            let actions = state.queue.cancel_retry(slot, now_ms);
            state.apply_actions(actions, now_ms, wall, &self.core.random, self.core.config);
            state.sync_timers(now_ms, self.core.config);
            state.emit_status_if_changed(now_ms);
        }
        TransportCore::drain_work(&self.core);
    }

    /// Supersedes any queued, retry-waiting, or in-flight request in `slot`.
    pub fn cancel_slot(&self, slot: RequestSlot) {
        let now_ms = self.core.clock.now_ms();
        {
            let mut state = self.core.state.borrow_mut();
            state.queue.cancel_slot(slot);
            state.sync_timers(now_ms, self.core.config);
            state.emit_status_if_changed(now_ms);
        }
        TransportCore::drain_work(&self.core);
    }

    /// Advances queue timers and TTL checks against the current clock.
    pub fn tick(&self) {
        let now_ms = self.core.clock.now_ms();
        let wall = self.core.clock.wall();
        {
            let mut state = self.core.state.borrow_mut();
            let actions = state.queue.tick(now_ms);
            state.apply_actions(actions, now_ms, wall, &self.core.random, self.core.config);
            state.sync_timers(now_ms, self.core.config);
            state.emit_status_if_changed(now_ms);
        }
        TransportCore::drain_work(&self.core);
    }

    /// Sends `End::Done` if established, closes the WebSocket, cancels timers,
    /// and drops and zeroizes the held [`WebCredential`].
    pub fn disconnect(&self) {
        {
            let mut state = self.core.state.borrow_mut();
            let was_active =
                state.credential.is_some() || state.authenticated || state.active.is_some();
            state.teardown_for_reset(true);
            state.credential = None;
            state.authenticated = false;
            state.last_status = None;
            if was_active {
                state.events.push_back(TransportEvent::Disconnected);
            }
        }
        TransportCore::drain_work(&self.core);
    }
}

impl Drop for QueryTransport {
    fn drop(&mut self) {
        let side_effects: Vec<SideEffect> = {
            let mut state = self.core.state.borrow_mut();
            state.teardown_for_reset(false);
            state.credential = None;
            state.authenticated = false;
            state.events.clear();
            state.side_effects.drain(..).collect()
        };
        for effect in side_effects {
            match effect {
                SideEffect::CloseSocket { mut socket, .. } => socket.close(),
                SideEffect::CancelTimer(mut handle) => handle.cancel(),
                SideEffect::Connect { .. }
                | SideEffect::Send { .. }
                | SideEffect::ScheduleTimer { .. } => {}
            }
        }
    }
}

impl TransportCore {
    fn enqueue_input(weak: &Weak<Self>, input: DriverInput) {
        let Some(core) = weak.upgrade() else {
            return;
        };
        core.pending_inputs.borrow_mut().push_back(input);
        Self::drain_work(&core);
    }

    fn drain_work(core: &Rc<Self>) {
        if core.processing.replace(true) {
            return;
        }
        let _guard = ProcessingGuard(&core.processing);

        loop {
            let next_effect = core.state.borrow_mut().side_effects.pop_front();
            if let Some(effect) = next_effect {
                Self::execute_side_effect(core, effect);
                continue;
            }

            let next_input = core.pending_inputs.borrow_mut().pop_front();
            if let Some(input) = next_input {
                Self::handle_input(core, input);
                continue;
            }

            let next_event = core.state.borrow_mut().events.pop_front();
            if let Some(event) = next_event {
                (core.on_event)(event);
                continue;
            }

            break;
        }
    }

    fn execute_side_effect(core: &Rc<Self>, effect: SideEffect) {
        match effect {
            SideEffect::Connect { conn_id } => {
                let weak = Rc::downgrade(core);
                let on_event = Box::new(move |ev| {
                    Self::enqueue_input(&weak, DriverInput::Socket(conn_id, ev));
                });
                match core.connector.connect(&core.url, on_event) {
                    Ok(mut socket) => {
                        let mut state = core.state.borrow_mut();
                        if let Some(active) = &mut state.active
                            && active.id == conn_id
                        {
                            active.socket = Some(socket);
                        } else {
                            drop(state);
                            socket.close();
                        }
                    }
                    Err(err) => {
                        core.pending_inputs
                            .borrow_mut()
                            .push_back(DriverInput::Socket(
                                conn_id,
                                SocketEvent::Error(err.to_string()),
                            ));
                    }
                }
            }
            SideEffect::Send { conn_id, bytes } => {
                let socket = {
                    let mut state = core.state.borrow_mut();
                    state
                        .active
                        .as_mut()
                        .filter(|active| active.id == conn_id)
                        .and_then(|active| active.socket.take())
                };
                let Some(mut socket) = socket else {
                    return;
                };
                let mut send_err = None;
                for chunk in bytes.chunks(QueryTransport::MAX_OUTBOUND_CHUNK) {
                    if let Err(err) = socket.send(chunk) {
                        send_err = Some(err);
                        break;
                    }
                }
                if let Some(err) = send_err {
                    socket.close();
                    core.pending_inputs
                        .borrow_mut()
                        .push_back(DriverInput::Socket(
                            conn_id,
                            SocketEvent::Error(err.to_string()),
                        ));
                } else {
                    let mut state = core.state.borrow_mut();
                    if let Some(active) = &mut state.active
                        && active.id == conn_id
                    {
                        active.socket = Some(socket);
                    } else {
                        drop(state);
                        socket.close();
                    }
                }
            }
            SideEffect::CloseSocket {
                mut socket,
                final_bytes,
            } => {
                for chunk in final_bytes.chunks(QueryTransport::MAX_OUTBOUND_CHUNK) {
                    if socket.send(chunk).is_err() {
                        break;
                    }
                }
                socket.close();
            }
            SideEffect::ScheduleTimer { kind, delay_ms } => {
                Self::schedule_timer(core, kind, delay_ms);
            }
            SideEffect::CancelTimer(mut handle) => {
                handle.cancel();
            }
        }
    }

    fn schedule_timer(core: &Rc<Self>, kind: TimerKind, delay_ms: u64) {
        let weak = Rc::downgrade(core);
        let mut handle = core.clock.schedule(
            delay_ms,
            Box::new(move || {
                Self::enqueue_input(&weak, DriverInput::Timer(kind));
            }),
        );
        let mut state = core.state.borrow_mut();
        match kind {
            TimerKind::Handshake(conn_id)
                if state.active.as_ref().is_some_and(|a| a.id == conn_id) =>
            {
                if let Some(old) = state.handshake_timer.replace(handle) {
                    state.side_effects.push_back(SideEffect::CancelTimer(old));
                }
                return;
            }
            TimerKind::Ttl(conn_id) if state.active.as_ref().is_some_and(|a| a.id == conn_id) => {
                if let Some(old) = state.ttl_timer.replace(handle) {
                    state.side_effects.push_back(SideEffect::CancelTimer(old));
                }
                return;
            }
            TimerKind::Retry(token)
                if state
                    .pending_retry_token
                    .is_some_and(|(expected, _)| expected == token) =>
            {
                if let Some(old) = state.retry_timer.replace(handle) {
                    state.side_effects.push_back(SideEffect::CancelTimer(old));
                }
                return;
            }
            TimerKind::Countdown(token) if state.pending_countdown_token == Some(token) => {
                if let Some(old) = state.countdown_timer.replace(handle) {
                    state.side_effects.push_back(SideEffect::CancelTimer(old));
                }
                return;
            }
            TimerKind::Handshake(_)
            | TimerKind::Ttl(_)
            | TimerKind::Retry(_)
            | TimerKind::Countdown(_) => {}
        }
        drop(state);
        handle.cancel();
    }

    fn handle_input(core: &Rc<Self>, input: DriverInput) {
        let now_ms = core.clock.now_ms();
        let wall = core.clock.wall();
        let mut state = core.state.borrow_mut();
        match input {
            DriverInput::Socket(conn_id, event) => {
                state.on_socket_event(conn_id, event, now_ms, wall, &core.random, core.config);
            }
            DriverInput::Timer(kind) => {
                state.on_timer(kind, now_ms, wall, &core.random, core.config);
            }
        }
        state.sync_timers(now_ms, core.config);
        state.emit_status_if_changed(now_ms);
    }
}

impl TransportState {
    fn new() -> Self {
        Self {
            credential: None,
            authenticated: false,
            queue: RequestQueue::new(),
            next_conn_id: 1,
            next_timer_token: 1,
            active: None,
            handshake_timer: None,
            ttl_timer: None,
            retry_timer: None,
            countdown_timer: None,
            pending_retry_token: None,
            pending_countdown_token: None,
            last_status: None,
            side_effects: VecDeque::new(),
            events: VecDeque::new(),
        }
    }

    fn next_token(&mut self) -> u64 {
        let token = self.next_timer_token;
        self.next_timer_token = self.next_timer_token.saturating_add(1);
        token
    }

    fn active_conn_id(&self) -> Option<u64> {
        self.active.as_ref().map(|active| active.id)
    }

    fn current_phase(&self) -> ConnectionPhase {
        if matches!(
            self.active.as_ref().map(|active| &active.stage),
            Some(ActiveStage::Handshaking { .. })
        ) {
            ConnectionPhase::Connecting
        } else {
            self.queue.phase()
        }
    }

    fn teardown_for_reset(&mut self, send_end_done: bool) {
        let _ = self.queue.disconnect();
        self.events.clear();
        self.close_active_connection(send_end_done);
        self.cancel_handshake_timer();
        self.cancel_ttl_timer();
        self.cancel_retry_timer();
        self.cancel_countdown_timer();
    }

    fn cancel_handshake_timer(&mut self) {
        if let Some(handle) = self.handshake_timer.take() {
            self.side_effects.push_back(SideEffect::CancelTimer(handle));
        }
    }

    fn cancel_ttl_timer(&mut self) {
        if let Some(handle) = self.ttl_timer.take() {
            self.side_effects.push_back(SideEffect::CancelTimer(handle));
        }
    }

    fn cancel_retry_timer(&mut self) {
        self.pending_retry_token = None;
        if let Some(handle) = self.retry_timer.take() {
            self.side_effects.push_back(SideEffect::CancelTimer(handle));
        }
    }

    fn cancel_countdown_timer(&mut self) {
        self.pending_countdown_token = None;
        if let Some(handle) = self.countdown_timer.take() {
            self.side_effects.push_back(SideEffect::CancelTimer(handle));
        }
    }

    fn close_active_connection(&mut self, send_end_done: bool) {
        self.cancel_handshake_timer();
        self.cancel_ttl_timer();
        let Some(mut active) = self.active.take() else {
            return;
        };
        let mut final_bytes = Vec::new();
        if send_end_done
            && let ActiveStage::Established(est) = &mut active.stage
            && !est.client.is_ended()
        {
            est.client.finish();
            let mut plain = Vec::new();
            est.client.drain_output(&mut plain);
            if !plain.is_empty() {
                let _ = est.transport.seal(&plain, &mut final_bytes);
            }
        }
        if let Some(socket) = active.socket {
            self.side_effects.push_back(SideEffect::CloseSocket {
                socket,
                final_bytes,
            });
        }
    }

    fn start_connect(
        &mut self,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        if self.active.is_some() {
            return;
        }
        let Some(credential) = &self.credential else {
            return;
        };
        let (handshake, hello) = match ClientHandshake::<query::Limits>::start(
            credential.private_key(),
            credential.server_key(),
            wall,
            Arc::clone(random),
        ) {
            Ok(started) => started,
            Err(err) => {
                self.fail_handshake(err.to_string(), now_ms, wall, random, config);
                return;
            }
        };
        let conn_id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.saturating_add(1);
        self.active = Some(ActiveConnection {
            id: conn_id,
            socket: None,
            stage: ActiveStage::Handshaking {
                handshake,
                pending_hello: Some(hello),
                opened: false,
                received_any: false,
            },
        });
        self.side_effects.push_back(SideEffect::Connect { conn_id });
        self.side_effects.push_back(SideEffect::ScheduleTimer {
            kind: TimerKind::Handshake(conn_id),
            delay_ms: config.handshake_timeout_ms,
        });
    }

    fn fail_handshake(
        &mut self,
        detail: String,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        self.close_active_connection(false);
        if !self.authenticated {
            self.credential = None;
            let _ = self.queue.disconnect();
            self.cancel_retry_timer();
            self.cancel_countdown_timer();
            self.events.push_back(TransportEvent::AuthFailed(detail));
            return;
        }
        let actions = self
            .queue
            .on_transport_closed(&ConnectionLoss::HandshakeFailed(detail), now_ms);
        self.apply_actions(actions, now_ms, wall, random, config);
    }

    fn fail_protocol(
        &mut self,
        detail: String,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        self.close_active_connection(false);
        if !self.authenticated {
            self.credential = None;
            let _ = self.queue.disconnect();
            self.cancel_retry_timer();
            self.cancel_countdown_timer();
            self.events.push_back(TransportEvent::AuthFailed(detail));
            return;
        }
        let actions = self
            .queue
            .on_transport_closed(&ConnectionLoss::Protocol(detail), now_ms);
        self.apply_actions(actions, now_ms, wall, random, config);
    }

    fn on_socket_event(
        &mut self,
        conn_id: u64,
        event: SocketEvent,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        if self.active_conn_id() != Some(conn_id) {
            return;
        }

        let is_handshaking = matches!(
            self.active.as_ref().map(|a| &a.stage),
            Some(ActiveStage::Handshaking { .. })
        );

        match event {
            SocketEvent::Open => {
                if let Some(ActiveConnection {
                    stage:
                        ActiveStage::Handshaking {
                            pending_hello,
                            opened,
                            ..
                        },
                    ..
                }) = &mut self.active
                {
                    *opened = true;
                    if let Some(hello) = pending_hello.take() {
                        self.side_effects.push_back(SideEffect::Send {
                            conn_id,
                            bytes: hello,
                        });
                    }
                }
            }
            SocketEvent::Binary(bytes) => {
                if is_handshaking {
                    self.on_handshake_bytes(conn_id, &bytes, now_ms, wall, random, config);
                } else {
                    self.on_established_bytes(conn_id, &bytes, now_ms, wall, random, config);
                }
            }
            SocketEvent::ProtocolError(detail) => {
                if is_handshaking {
                    self.fail_handshake(detail, now_ms, wall, random, config);
                } else {
                    self.fail_protocol(detail, now_ms, wall, random, config);
                }
            }
            SocketEvent::Error(detail) => {
                if is_handshaking {
                    self.fail_handshake(detail, now_ms, wall, random, config);
                } else {
                    self.close_active_connection(false);
                    let actions = self
                        .queue
                        .on_transport_closed(&ConnectionLoss::UnexpectedClose, now_ms);
                    self.apply_actions(actions, now_ms, wall, random, config);
                }
            }
            SocketEvent::Closed { code, reason, .. } => {
                if is_handshaking {
                    let (opened, received_any) = match self.active.as_ref().map(|a| &a.stage) {
                        Some(ActiveStage::Handshaking {
                            opened,
                            received_any,
                            ..
                        }) => (*opened, *received_any),
                        _ => (false, false),
                    };
                    let detail = if !opened {
                        if reason.is_empty() {
                            format!("WebSocket failed to open (close code {code})")
                        } else {
                            format!("WebSocket failed to open (code {code}: {reason})")
                        }
                    } else if received_any {
                        "handshake reply was truncated".to_owned()
                    } else {
                        "connection closed before any handshake reply arrived".to_owned()
                    };
                    self.fail_handshake(detail, now_ms, wall, random, config);
                } else {
                    self.close_active_connection(false);
                    let actions = self
                        .queue
                        .on_transport_closed(&ConnectionLoss::UnexpectedClose, now_ms);
                    self.apply_actions(actions, now_ms, wall, random, config);
                }
            }
        }
    }

    fn on_handshake_bytes(
        &mut self,
        conn_id: u64,
        bytes: &[u8],
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        let finished = {
            let Some(ActiveConnection {
                stage:
                    ActiveStage::Handshaking {
                        handshake,
                        opened,
                        received_any,
                        ..
                    },
                ..
            }) = &mut self.active
            else {
                return;
            };
            if !*opened {
                self.fail_handshake(
                    "received bytes before WebSocket opened".to_owned(),
                    now_ms,
                    wall,
                    random,
                    config,
                );
                return;
            }
            if !bytes.is_empty() {
                *received_any = true;
            }
            handshake.push(bytes);
            handshake.finish()
        };

        let established = match finished {
            Ok(Some(established)) => established,
            Ok(None) => return,
            Err(err) => {
                self.fail_handshake(err.to_string(), now_ms, wall, random, config);
                return;
            }
        };

        let Established {
            transport,
            limits,
            keys,
            lifetime,
            ..
        } = established;

        let usable = lifetime.last_start(Duration::ZERO);
        let usable_ms = u64::try_from(usable.as_millis()).unwrap_or(u64::MAX);
        if usable_ms == 0 {
            self.fail_protocol(
                "server announced connection lifetime within safety margin".to_owned(),
                now_ms,
                wall,
                random,
                config,
            );
            return;
        }
        let lifetime_ms = usable_ms.saturating_add(RequestQueue::CONNECTION_TTL_MARGIN_MS);

        self.cancel_handshake_timer();
        if let Some(active) = &mut self.active
            && active.id == conn_id
        {
            active.stage = ActiveStage::Established(Box::new(EstablishedStage {
                transport,
                client: QueryClient::new(limits, keys),
                wire_to_queue: BTreeMap::new(),
            }));
        } else {
            return;
        }

        self.side_effects.push_back(SideEffect::ScheduleTimer {
            kind: TimerKind::Ttl(conn_id),
            delay_ms: usable_ms,
        });

        let first_auth = !self.authenticated;
        self.authenticated = true;
        if first_auth {
            self.events.push_back(TransportEvent::Authenticated);
        }

        let actions = self.queue.on_connected(limits, lifetime_ms, now_ms);
        self.apply_actions(actions, now_ms, wall, random, config);

        // Drain any Noise frames that arrived in the same WebSocket message as the reply.
        if self.active_conn_id() == Some(conn_id) {
            self.pump_established_inbound(conn_id, now_ms, wall, random, config);
        }
    }

    fn on_established_bytes(
        &mut self,
        conn_id: u64,
        bytes: &[u8],
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        if let Some(ActiveConnection {
            stage: ActiveStage::Established(est),
            ..
        }) = &mut self.active
        {
            est.transport.push(bytes);
        } else {
            return;
        }
        self.pump_established_inbound(conn_id, now_ms, wall, random, config);
    }

    fn pump_established_inbound(
        &mut self,
        conn_id: u64,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        let open_res = {
            let Some(ActiveConnection {
                stage: ActiveStage::Established(est),
                ..
            }) = &mut self.active
            else {
                return;
            };
            let mut plain = Vec::new();
            let res = est.transport.open(&mut plain);
            if res.is_ok() && !plain.is_empty() {
                est.client.push(&plain);
            }
            res
        };

        if let Err(err) = open_res {
            self.fail_protocol(err.to_string(), now_ms, wall, random, config);
            return;
        }

        loop {
            if self.active_conn_id() != Some(conn_id) {
                break;
            }
            let next = {
                let Some(ActiveConnection {
                    stage: ActiveStage::Established(est),
                    ..
                }) = &mut self.active
                else {
                    break;
                };
                est.client.next_event()
            };

            match next {
                Ok(None) => break,
                Err(err) => {
                    self.fail_protocol(err.to_string(), now_ms, wall, random, config);
                    break;
                }
                Ok(Some(QueryEvent::End(reason))) => {
                    self.close_active_connection(false);
                    let actions = self.queue.on_server_end(reason, now_ms);
                    self.apply_actions(actions, now_ms, wall, random, config);
                    break;
                }
                Ok(Some(event)) => {
                    let (wire_id, response) = match event {
                        QueryEvent::List { id, answer } => (id, answer.map(QueryAnswer::List)),
                        QueryEvent::Search { id, answer } => (id, answer.map(QueryAnswer::Search)),
                        QueryEvent::Show { id, answer } => (id, answer.map(QueryAnswer::Show)),
                        QueryEvent::End(_) => unreachable!(),
                    };
                    let queue_id = {
                        let Some(ActiveConnection {
                            stage: ActiveStage::Established(est),
                            ..
                        }) = &mut self.active
                        else {
                            break;
                        };
                        est.wire_to_queue.remove(&wire_id)
                    };
                    let Some(queue_id) = queue_id else {
                        self.fail_protocol(
                            format!("unsolicited response for wire id {wire_id}"),
                            now_ms,
                            wall,
                            random,
                            config,
                        );
                        break;
                    };
                    let actions = self
                        .queue
                        .on_response(queue_id, response, now_ms, &**random);
                    self.apply_actions(actions, now_ms, wall, random, config);
                }
            }
        }
    }

    fn on_timer(
        &mut self,
        kind: TimerKind,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        match kind {
            TimerKind::Handshake(conn_id) => {
                if self.active_conn_id() != Some(conn_id) {
                    return;
                }
                let received_any = match self.active.as_ref().map(|a| &a.stage) {
                    Some(ActiveStage::Handshaking { received_any, .. }) => *received_any,
                    _ => return,
                };
                self.handshake_timer = None;
                let detail = if received_any {
                    "handshake reply was truncated".to_owned()
                } else {
                    "server did not answer the handshake in time; check server key, identity, allowances, or system clock".to_owned()
                };
                self.fail_handshake(detail, now_ms, wall, random, config);
            }
            TimerKind::Ttl(conn_id) => {
                if self.active_conn_id() != Some(conn_id) {
                    return;
                }
                self.ttl_timer = None;
                let actions = self.queue.tick(now_ms);
                self.apply_actions(actions, now_ms, wall, random, config);
                if self.active_conn_id() == Some(conn_id)
                    && let ConnectionPhase::Ready { expires_at_ms, .. } = self.queue.phase()
                {
                    let delay_ms = expires_at_ms
                        .saturating_sub(RequestQueue::CONNECTION_TTL_MARGIN_MS)
                        .saturating_sub(now_ms)
                        .max(1);
                    self.side_effects.push_back(SideEffect::ScheduleTimer {
                        kind: TimerKind::Ttl(conn_id),
                        delay_ms,
                    });
                }
            }
            TimerKind::Retry(token) => {
                if self
                    .pending_retry_token
                    .is_none_or(|(expected, _)| expected != token)
                {
                    return;
                }
                self.pending_retry_token = None;
                self.retry_timer = None;
                let actions = self.queue.tick(now_ms);
                self.apply_actions(actions, now_ms, wall, random, config);
            }
            TimerKind::Countdown(token) => {
                if self.pending_countdown_token != Some(token) {
                    return;
                }
                self.pending_countdown_token = None;
                self.countdown_timer = None;
            }
        }
    }

    fn apply_actions(
        &mut self,
        actions: Vec<QueueAction>,
        now_ms: u64,
        wall: Timestamp,
        random: &Arc<dyn Random + Send + Sync>,
        config: TransportConfig,
    ) {
        let mut queue = VecDeque::from(actions);
        while let Some(action) = queue.pop_front() {
            match action {
                QueueAction::Connect => {
                    self.start_connect(now_ms, wall, random, config);
                }
                QueueAction::CloseConnection => {
                    self.close_active_connection(true);
                }
                QueueAction::Send { id, payload } => {
                    let follow_up = self.send_request(id, &payload, now_ms, random);
                    queue.extend(follow_up);
                }
                QueueAction::Deliver { id, slot, outcome } => {
                    self.events
                        .push_back(TransportEvent::Deliver { id, slot, outcome });
                }
            }
        }
    }

    fn send_request(
        &mut self,
        queue_id: QueueRequestId,
        payload: &QueryPayload,
        now_ms: u64,
        random: &Arc<dyn Random + Send + Sync>,
    ) -> Vec<QueueAction> {
        let Some(ActiveConnection {
            id: conn_id,
            stage: ActiveStage::Established(est),
            ..
        }) = &mut self.active
        else {
            return Vec::new();
        };
        let conn_id = *conn_id;

        let sent = match payload {
            QueryPayload::List(args) => est.client.list(*args),
            QueryPayload::Search { topic, args } => est.client.search(*topic, args),
            QueryPayload::Show { topic, args } => est.client.show(*topic, args),
        };

        let wire_id = match sent {
            Ok(wire_id) => wire_id,
            Err(SendError::TooLarge) => {
                return self.queue.on_response(
                    queue_id,
                    Err(Failure::Invalid(
                        "request exceeds maximum wire message size".to_owned(),
                    )),
                    now_ms,
                    &**random,
                );
            }
            Err(SendError::NotReady) => {
                self.close_active_connection(false);
                return self.queue.on_transport_closed(
                    &ConnectionLoss::Protocol("query client not ready to send".to_owned()),
                    now_ms,
                );
            }
        };

        est.wire_to_queue.insert(wire_id, queue_id);
        let mut plain = Vec::new();
        est.client.drain_output(&mut plain);
        let mut sealed = Vec::new();
        if let Err(err) = est.transport.seal(&plain, &mut sealed) {
            self.close_active_connection(false);
            return self
                .queue
                .on_transport_closed(&ConnectionLoss::Protocol(err.to_string()), now_ms);
        }
        if !sealed.is_empty() {
            self.side_effects.push_back(SideEffect::Send {
                conn_id,
                bytes: sealed,
            });
        }
        Vec::new()
    }

    fn sync_timers(&mut self, now_ms: u64, config: TransportConfig) {
        match self.queue.next_deadline_ms() {
            None => {
                self.cancel_retry_timer();
                self.cancel_countdown_timer();
            }
            Some(target_ms) => {
                let already_scheduled = self
                    .pending_retry_token
                    .is_some_and(|(_, scheduled_ms)| scheduled_ms == target_ms);
                if !already_scheduled {
                    self.cancel_retry_timer();
                    let token = self.next_token();
                    self.pending_retry_token = Some((token, target_ms));
                    self.side_effects.push_back(SideEffect::ScheduleTimer {
                        kind: TimerKind::Retry(token),
                        delay_ms: target_ms.saturating_sub(now_ms),
                    });
                }

                if let Some(interval_ms) = config.retry_countdown_interval_ms.filter(|&ms| ms > 0) {
                    let remaining_ms = target_ms.saturating_sub(now_ms);
                    if remaining_ms > 0 && self.pending_countdown_token.is_none() {
                        let token = self.next_token();
                        self.pending_countdown_token = Some(token);
                        self.side_effects.push_back(SideEffect::ScheduleTimer {
                            kind: TimerKind::Countdown(token),
                            delay_ms: interval_ms.min(remaining_ms),
                        });
                    } else if remaining_ms == 0 {
                        self.cancel_countdown_timer();
                    }
                }
            }
        }
    }

    fn emit_status_if_changed(&mut self, now_ms: u64) {
        let phase = self.current_phase();
        let active_retry = self.queue.active_retry(now_ms);
        let current = (phase, active_retry);
        if self.last_status != Some(current) {
            self.last_status = Some(current);
            self.events.push_back(TransportEvent::StatusChanged {
                phase,
                active_retry,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::Arc;

    use taipe_core::log::TopicId;
    use taipe_core::registry::{Capabilities, ListedTopic, TopicPage};
    use taipe_core::search::{Page, Query, Shown};
    use taipe_wire::auth::{ConnectionKeys, RequestKey, ResponseKey};
    use taipe_wire::noise::{HelloReader, KEY_LEN, ServerKey, ServerKeys, StartNonce};
    use taipe_wire::query::{
        Answer, CloseReason, Limits, ListArgs, QueryServer, Reason, Request, SearchArgs, ShowArgs,
        Unauthenticated,
    };
    use taipe_wire::{OsRandom, Random};
    use zeroize::Zeroizing;

    use super::*;
    use crate::queue::{QueueError, RetryReason};

    struct ScheduledTimer {
        id: u64,
        due_ms: u64,
        cancelled: Rc<Cell<bool>>,
        callback: Option<Box<dyn FnOnce()>>,
    }

    struct ManualTimerHandle {
        cancelled: Rc<Cell<bool>>,
    }

    impl TimerHandle for ManualTimerHandle {
        fn cancel(&mut self) {
            self.cancelled.set(true);
        }
    }

    impl Drop for ManualTimerHandle {
        fn drop(&mut self) {
            self.cancelled.set(true);
        }
    }

    struct ManualClockInner {
        now_ms: u64,
        wall_base_ms: i64,
        next_timer_id: u64,
        timers: Vec<ScheduledTimer>,
    }

    #[derive(Clone)]
    struct ManualClock(Rc<RefCell<ManualClockInner>>);

    impl ManualClock {
        fn new(start_ms: u64) -> Self {
            Self(Rc::new(RefCell::new(ManualClockInner {
                now_ms: start_ms,
                wall_base_ms: 1_800_000_000_000,
                next_timer_id: 1,
                timers: Vec::new(),
            })))
        }

        fn set_now_ms(&self, now_ms: u64) {
            self.0.borrow_mut().now_ms = now_ms;
        }

        fn pending_timer_due_ms(&self) -> Vec<u64> {
            let mut inner = self.0.borrow_mut();
            inner.timers.retain(|t| !t.cancelled.get());
            let mut due: Vec<u64> = inner.timers.iter().map(|t| t.due_ms).collect();
            due.sort_unstable();
            due
        }

        fn fire_earliest_timer_at(&self, now_ms: u64) -> bool {
            let cb = {
                let mut inner = self.0.borrow_mut();
                inner.timers.retain(|t| !t.cancelled.get());
                let Some(pos) = inner
                    .timers
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, t)| (t.due_ms, t.id))
                    .map(|(idx, _)| idx)
                else {
                    return false;
                };
                inner.now_ms = now_ms;
                let mut timer = inner.timers.remove(pos);
                timer.callback.take()
            };
            if let Some(cb) = cb {
                cb();
                true
            } else {
                false
            }
        }

        fn advance(&self, delta_ms: u64) {
            let target = self.0.borrow().now_ms.saturating_add(delta_ms);
            self.advance_to(target);
        }

        fn advance_to(&self, target_ms: u64) {
            loop {
                let next_due = {
                    let mut inner = self.0.borrow_mut();
                    inner.timers.retain(|t| !t.cancelled.get());
                    inner
                        .timers
                        .iter()
                        .filter(|t| t.due_ms <= target_ms)
                        .min_by_key(|t| (t.due_ms, t.id))
                        .map(|t| (t.due_ms, t.id))
                };
                let Some((due_ms, id)) = next_due else {
                    self.0.borrow_mut().now_ms = target_ms;
                    break;
                };
                let cb = {
                    let mut inner = self.0.borrow_mut();
                    inner.now_ms = inner.now_ms.max(due_ms);
                    let pos = inner.timers.iter().position(|t| t.id == id).unwrap();
                    let mut timer = inner.timers.remove(pos);
                    if timer.cancelled.get() {
                        None
                    } else {
                        timer.callback.take()
                    }
                };
                if let Some(cb) = cb {
                    cb();
                }
            }
        }
    }

    impl TransportClock for ManualClock {
        fn now_ms(&self) -> u64 {
            self.0.borrow().now_ms
        }

        fn wall(&self) -> Timestamp {
            let inner = self.0.borrow();
            let ms = inner
                .wall_base_ms
                .saturating_add(i64::try_from(inner.now_ms).unwrap_or(0));
            Timestamp::from_millisecond(ms).unwrap()
        }

        fn schedule(&self, delay_ms: u64, callback: Box<dyn FnOnce()>) -> Box<dyn TimerHandle> {
            let mut inner = self.0.borrow_mut();
            let id = inner.next_timer_id;
            inner.next_timer_id += 1;
            let due_ms = inner.now_ms.saturating_add(delay_ms);
            let cancelled = Rc::new(Cell::new(false));
            inner.timers.push(ScheduledTimer {
                id,
                due_ms,
                cancelled: Rc::clone(&cancelled),
                callback: Some(callback),
            });
            Box::new(ManualTimerHandle { cancelled })
        }
    }

    #[derive(Clone, Copy)]
    enum PeerMode {
        Normal,
        Silent,
        CloseBeforeReply,
        TruncatedReply,
        ForgedMac,
        MissingMac,
        CorruptFrame,
    }

    struct MockPeerConn {
        sink: Rc<dyn Fn(SocketEvent)>,
        hello_reader: HelloReader,
        transport: Option<Transport>,
        server: Option<QueryServer>,
        response_key: Option<ResponseKey>,
        inbound_plain: Vec<u8>,
        closed_by_client: bool,
        close_reason: Option<CloseReason>,
        received_requests: Vec<u64>,
        outbound_chunk_sizes: Vec<usize>,
        established_send_attempts: usize,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum MockFault {
        None,
        Connect,
        HelloSend,
        EstablishedSend,
    }

    struct MockNetworkInner {
        server_key: ServerKey,
        limits: Limits,
        lifetime_ns: u64,
        mode: PeerMode,
        connections: Vec<Rc<RefCell<MockPeerConn>>>,
        auto_answer: bool,
        defer_open: bool,
        fault: MockFault,
        inbound_chunk_size: Option<usize>,
    }

    #[derive(Clone)]
    struct MockNetwork(Rc<RefCell<MockNetworkInner>>);

    impl MockNetwork {
        fn new(server_private: [u8; KEY_LEN], limits: Limits, lifetime_ns: u64) -> Self {
            Self(Rc::new(RefCell::new(MockNetworkInner {
                server_key: ServerKey::new(Zeroizing::new(server_private)),
                limits,
                lifetime_ns,
                mode: PeerMode::Normal,
                connections: Vec::new(),
                auto_answer: true,
                defer_open: false,
                fault: MockFault::None,
                inbound_chunk_size: None,
            })))
        }

        fn set_mode(&self, mode: PeerMode) {
            self.0.borrow_mut().mode = mode;
        }

        fn set_lifetime_ns(&self, lifetime_ns: u64) {
            self.0.borrow_mut().lifetime_ns = lifetime_ns;
        }

        fn set_auto_answer(&self, auto: bool) {
            self.0.borrow_mut().auto_answer = auto;
        }

        fn set_defer_open(&self, defer: bool) {
            self.0.borrow_mut().defer_open = defer;
        }

        fn set_fault(&self, fault: MockFault) {
            self.0.borrow_mut().fault = fault;
        }

        fn set_inbound_chunk_size(&self, chunk_size: Option<usize>) {
            self.0.borrow_mut().inbound_chunk_size = chunk_size;
        }

        fn push_binary_events(
            out: &mut Vec<SocketEvent>,
            bytes: Vec<u8>,
            chunk_size: Option<usize>,
        ) {
            match chunk_size {
                Some(size) if size > 0 => {
                    for chunk in bytes.chunks(size) {
                        out.push(SocketEvent::Binary(chunk.to_vec()));
                    }
                }
                _ => out.push(SocketEvent::Binary(bytes)),
            }
        }

        fn emit_on_last(&self, event: SocketEvent) {
            let sink = Rc::clone(&self.last_conn().borrow().sink);
            sink(event);
        }

        fn emit_binary(sink: &Rc<dyn Fn(SocketEvent)>, bytes: &[u8], chunk_size: Option<usize>) {
            match chunk_size {
                Some(size) if size > 0 => {
                    for chunk in bytes.chunks(size) {
                        sink(SocketEvent::Binary(chunk.to_vec()));
                    }
                }
                _ => sink(SocketEvent::Binary(bytes.to_vec())),
            }
        }

        fn connection_count(&self) -> usize {
            self.0.borrow().connections.len()
        }

        fn last_conn(&self) -> Rc<RefCell<MockPeerConn>> {
            Rc::clone(self.0.borrow().connections.last().unwrap())
        }

        fn server_end_last(&self, reason: Reason) {
            let conn = self.last_conn();
            let (sink, bytes) = {
                let mut c = conn.borrow_mut();
                let (close_reason, plain) = {
                    let Some(server) = c.server.as_mut() else {
                        return;
                    };
                    server.close(reason);
                    let mut plain = Vec::new();
                    server.drain_output(&mut plain);
                    (server.close_reason(), plain)
                };
                c.close_reason = close_reason;
                let mut sealed = Vec::new();
                c.transport
                    .as_mut()
                    .unwrap()
                    .seal(&plain, &mut sealed)
                    .unwrap();
                (Rc::clone(&c.sink), sealed)
            };
            if !bytes.is_empty() {
                sink(SocketEvent::Binary(bytes));
            }
        }

        fn drop_last_abruptly(&self) {
            let conn = self.last_conn();
            let sink = Rc::clone(&conn.borrow().sink);
            sink(SocketEvent::Closed {
                code: 1006,
                reason: String::new(),
                was_clean: false,
            });
        }

        fn fail_next_request_on_last(&self, failure: Unauthenticated) {
            let conn = self.last_conn();
            let (sink, bytes) = {
                let mut c = conn.borrow_mut();
                let buffered = std::mem::take(&mut c.inbound_plain);
                let Some(server) = c.server.as_mut() else {
                    return;
                };
                if !buffered.is_empty() {
                    server.push(&buffered);
                }
                let Some(req) = server.next_request().unwrap() else {
                    return;
                };
                let reply = match req {
                    Request::List { reply, .. }
                    | Request::Search { reply, .. }
                    | Request::Show { reply, .. } => reply,
                };
                server.fail(reply, failure);
                let mut plain = Vec::new();
                server.drain_output(&mut plain);
                let mut sealed = Vec::new();
                c.transport
                    .as_mut()
                    .unwrap()
                    .seal(&plain, &mut sealed)
                    .unwrap();
                (Rc::clone(&c.sink), sealed)
            };
            if !bytes.is_empty() {
                sink(SocketEvent::Binary(bytes));
            }
        }

        fn answer_all_pending_on_last(&self) {
            let conn = self.last_conn();
            let (mode, chunk_size) = {
                let net = self.0.borrow();
                (net.mode, net.inbound_chunk_size)
            };
            let (sink, bytes) = {
                let mut c = conn.borrow_mut();
                Self::drain_server_requests(&mut c, mode)
            };
            if !bytes.is_empty() {
                Self::emit_binary(&sink, &bytes, chunk_size);
            }
        }

        fn drain_server_requests(
            c: &mut MockPeerConn,
            mode: PeerMode,
        ) -> (Rc<dyn Fn(SocketEvent)>, Vec<u8>) {
            let sink = Rc::clone(&c.sink);
            let mut sealed = Vec::new();
            let buffered = std::mem::take(&mut c.inbound_plain);
            let (Some(server), Some(transport), Some(response_key)) = (
                c.server.as_mut(),
                c.transport.as_mut(),
                c.response_key.as_ref(),
            ) else {
                return (sink, sealed);
            };
            if !buffered.is_empty() {
                server.push(&buffered);
            }
            while let Some(req) = server.next_request().unwrap() {
                let sent = req.sent().clone();
                c.received_requests.push(sent.id);
                let (reply, answer) = match req {
                    Request::List { reply, .. } => (
                        reply,
                        Answer::List(TopicPage {
                            topics: vec![ListedTopic {
                                id: TopicId([0xaa; 16]),
                                name: "agents".to_owned(),
                                capabilities: Capabilities {
                                    read: true,
                                    search: true,
                                },
                            }],
                            more: false,
                        }),
                    ),
                    Request::Search { reply, .. } => (
                        reply,
                        Answer::Search(Page {
                            hits: Vec::new(),
                            next: None,
                        }),
                    ),
                    Request::Show { reply, .. } => (
                        reply,
                        Answer::Show(Shown {
                            entries: Vec::new(),
                            more_before: false,
                            more_after: false,
                        }),
                    ),
                };

                match mode {
                    PeerMode::ForgedMac => {
                        let wrong_key = ResponseKey::new(Zeroizing::new([0xee; ResponseKey::LEN]));
                        let forged = answer
                            .authenticate(&wrong_key, sent.id, &sent.hash)
                            .unwrap();
                        server.answer(reply, forged);
                    }
                    PeerMode::MissingMac => {
                        let auth = answer
                            .authenticate(response_key, sent.id, &sent.hash)
                            .unwrap();
                        let mut raw = Vec::new();
                        let len = auth.message().len();
                        let mut v = len;
                        loop {
                            let mut byte = u8::try_from(v & 0x7f).unwrap();
                            v >>= 7;
                            if v != 0 {
                                byte |= 0x80;
                            }
                            raw.push(byte);
                            if v == 0 {
                                break;
                            }
                        }
                        raw.extend_from_slice(auth.message());
                        // Send a second response message instead of the required Mac.
                        let second = raw.clone();
                        raw.extend_from_slice(&second);
                        transport.seal(&raw, &mut sealed).unwrap();
                        return (sink, sealed);
                    }
                    _ => {
                        let auth = answer
                            .authenticate(response_key, sent.id, &sent.hash)
                            .unwrap();
                        server.answer(reply, auth);
                    }
                }
            }
            let mut plain = Vec::new();
            server.drain_output(&mut plain);
            if !plain.is_empty() {
                transport.seal(&plain, &mut sealed).unwrap();
                if matches!(mode, PeerMode::CorruptFrame) && sealed.len() > 4 {
                    sealed[4] ^= 0xff;
                }
            }
            c.close_reason = server.close_reason();
            (sink, sealed)
        }
        #[expect(
            clippy::too_many_arguments,
            reason = "test helper splits MockSocket::send handshake path"
        )]
        fn handle_hello_bytes(
            c: &mut MockPeerConn,
            bytes: &[u8],
            mode: PeerMode,
            limits: Limits,
            lifetime_ns: u64,
            server_key: ServerKey,
            inbound_chunk_size: Option<usize>,
            to_deliver: &mut Vec<SocketEvent>,
        ) {
            c.hello_reader.push(bytes);
            match mode {
                PeerMode::Silent => {}
                PeerMode::CloseBeforeReply => {
                    to_deliver.push(SocketEvent::Closed {
                        code: 1006,
                        reason: String::new(),
                        was_clean: false,
                    });
                }
                _ if c.hello_reader.is_reached() => {
                    let random: Arc<dyn Random + Send + Sync> = Arc::new(OsRandom);
                    let opened = ServerKeys::from(server_key).open::<Limits>(
                        c.hello_reader.held(),
                        &[0],
                        &random,
                    );
                    if let Some(opened) = opened {
                        c.hello_reader.told(opened.len);
                        if c.hello_reader.is_whole() {
                            let keys = ConnectionKeys {
                                request: RequestKey::new(Zeroizing::new([3; RequestKey::LEN])),
                                response: ResponseKey::new(Zeroizing::new([4; ResponseKey::LEN])),
                            };
                            let answered = opened
                                .reply(
                                    &limits,
                                    &keys,
                                    lifetime_ns,
                                    StartNonce([0; StartNonce::LEN]),
                                    &*random,
                                )
                                .unwrap();
                            let (transport, reply) = answered.answer.into_parts(Rc::new(OsRandom));
                            if matches!(mode, PeerMode::TruncatedReply) {
                                to_deliver.push(SocketEvent::Binary(reply[..100].to_vec()));
                                to_deliver.push(SocketEvent::Closed {
                                    code: 1006,
                                    reason: String::new(),
                                    was_clean: false,
                                });
                            } else {
                                c.transport = Some(transport);
                                c.server = Some(QueryServer::new(limits));
                                c.response_key = Some(keys.response);
                                Self::push_binary_events(to_deliver, reply, inbound_chunk_size);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    struct MockSocket {
        network: MockNetwork,
        conn: Rc<RefCell<MockPeerConn>>,
    }

    impl ByteSocket for MockSocket {
        fn send(&mut self, bytes: &[u8]) -> Result<(), TransportError> {
            assert!(
                bytes.len() <= QueryTransport::MAX_OUTBOUND_CHUNK,
                "outbound chunk exceeded cap: {}",
                bytes.len()
            );
            let (mode, auto_answer, limits, lifetime_ns, server_key, fault, inbound_chunk_size) = {
                let net = self.network.0.borrow();
                (
                    net.mode,
                    net.auto_answer,
                    net.limits,
                    net.lifetime_ns,
                    net.server_key.clone(),
                    net.fault,
                    net.inbound_chunk_size,
                )
            };

            let mut to_deliver: Vec<SocketEvent> = Vec::new();
            let sink = {
                let mut c = self.conn.borrow_mut();
                c.outbound_chunk_sizes.push(bytes.len());
                let sink = Rc::clone(&c.sink);
                if c.transport.is_none() {
                    if fault == MockFault::HelloSend {
                        return Err(TransportError::SocketSend("hello send failed".to_owned()));
                    }
                    MockNetwork::handle_hello_bytes(
                        &mut c,
                        bytes,
                        mode,
                        limits,
                        lifetime_ns,
                        server_key,
                        inbound_chunk_size,
                        &mut to_deliver,
                    );
                } else {
                    c.established_send_attempts += 1;
                    if fault == MockFault::EstablishedSend {
                        return Err(TransportError::SocketSend(
                            "established send failed".to_owned(),
                        ));
                    }
                    let transport = c.transport.as_mut().unwrap();
                    transport.push(bytes);
                    let mut plain = Vec::new();
                    transport.open(&mut plain).unwrap();
                    c.inbound_plain.extend_from_slice(&plain);
                    if auto_answer {
                        let (_, out) = MockNetwork::drain_server_requests(&mut c, mode);
                        if !out.is_empty() {
                            MockNetwork::push_binary_events(
                                &mut to_deliver,
                                out,
                                inbound_chunk_size,
                            );
                        }
                    }
                }
                sink
            };

            for ev in to_deliver {
                sink(ev);
            }
            Ok(())
        }

        fn close(&mut self) {
            let mut c = self.conn.borrow_mut();
            c.closed_by_client = true;
            let buffered = std::mem::take(&mut c.inbound_plain);
            if let Some(server) = c.server.as_mut() {
                if !buffered.is_empty() {
                    server.push(&buffered);
                }
                while server.next_request().ok().flatten().is_some() {}
                c.close_reason = server.close_reason();
            }
        }
    }

    impl SocketConnector for MockNetwork {
        fn connect(
            &self,
            _url: &str,
            on_event: Box<dyn Fn(SocketEvent)>,
        ) -> Result<Box<dyn ByteSocket>, TransportError> {
            let (defer_open, fault) = {
                let inner = self.0.borrow();
                (inner.defer_open, inner.fault)
            };
            if fault == MockFault::Connect {
                return Err(TransportError::SocketOpen("connect refused".to_owned()));
            }
            let sink: Rc<dyn Fn(SocketEvent)> = Rc::from(on_event);
            let conn = {
                let mut inner = self.0.borrow_mut();
                let conn = Rc::new(RefCell::new(MockPeerConn {
                    sink: Rc::clone(&sink),
                    hello_reader: HelloReader::default(),
                    transport: None,
                    server: None,
                    response_key: None,
                    inbound_plain: Vec::new(),
                    closed_by_client: false,
                    close_reason: None,
                    received_requests: Vec::new(),
                    outbound_chunk_sizes: Vec::new(),
                    established_send_attempts: 0,
                }));
                inner.connections.push(Rc::clone(&conn));
                conn
            };
            if !defer_open {
                sink(SocketEvent::Open);
            }
            Ok(Box::new(MockSocket {
                network: self.clone(),
                conn,
            }))
        }
    }

    fn test_credential(server_private: [u8; KEY_LEN]) -> WebCredential {
        let server_key = ServerKey::new(Zeroizing::new(server_private));
        WebCredential::new(Zeroizing::new([0x11; KEY_LEN]), *server_key.public())
    }

    fn search_payload(term: &str) -> QueryPayload {
        QueryPayload::Search {
            topic: None,
            args: SearchArgs {
                query: Query {
                    terms: vec![term.to_owned()],
                    ..Query::default()
                },
            },
        }
    }

    fn show_payload(entry: &str) -> QueryPayload {
        QueryPayload::Show {
            topic: None,
            args: ShowArgs {
                entry: entry.to_owned(),
                before: 2,
                after: 2,
                from: None,
            },
        }
    }

    #[test]
    fn maps_http_and_https_locations_to_same_origin_ws_url() {
        assert_eq!(
            ws_url_for_location("https:", "taipe.example.com").unwrap(),
            "wss://taipe.example.com/ws"
        );
        assert_eq!(
            ws_url_for_location("http:", "127.0.0.1:8080").unwrap(),
            "ws://127.0.0.1:8080/ws"
        );
        assert_eq!(
            ws_url_for_location("https:", "[::1]:8443").unwrap(),
            "wss://[::1]:8443/ws"
        );
        assert_eq!(
            ws_url_for_location("HTTPS:", "example.com").unwrap(),
            "wss://example.com/ws"
        );
        assert!(matches!(
            ws_url_for_location("file:", "localhost"),
            Err(TransportError::UnsupportedProtocol(_))
        ));
        assert!(matches!(
            ws_url_for_location("https", "example.com"),
            Err(TransportError::UnsupportedProtocol(_))
        ));
        assert_eq!(
            ws_url_for_location("https:", ""),
            Err(TransportError::InvalidHost)
        );
        assert_eq!(
            ws_url_for_location("https:", "evil.com/path"),
            Err(TransportError::InvalidHost)
        );
        assert_eq!(
            ws_url_for_location("https:", "user@example.com"),
            Err(TransportError::InvalidHost)
        );
    }

    #[test]
    fn completes_noise_handshake_queries_and_disconnects_with_end_done() {
        let server_priv = [0x42; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        let clock = ManualClock::new(1_000);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let events_sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock),
            Arc::new(OsRandom),
            Box::new(move |ev| events_sink.borrow_mut().push(ev)),
        );

        assert!(!transport.has_credential());
        assert_eq!(
            transport.enqueue(
                RequestSlot::Topics,
                QueryPayload::List(ListArgs { after: None })
            ),
            Err(TransportError::NotAuthenticated)
        );

        transport.authenticate(test_credential(server_priv));
        assert!(transport.is_authenticated());
        assert!(transport.has_credential());
        assert!(
            events
                .borrow()
                .iter()
                .any(|ev| matches!(ev, TransportEvent::Authenticated))
        );

        let list_id = transport
            .enqueue(
                RequestSlot::Topics,
                QueryPayload::List(ListArgs { after: None }),
            )
            .unwrap();
        let delivered = events.borrow().iter().find_map(|ev| match ev {
            TransportEvent::Deliver {
                id,
                slot: RequestSlot::Topics,
                outcome: Ok(QueryAnswer::List(page)),
            } if *id == list_id => Some(page.clone()),
            _ => None,
        });
        let page = delivered.expect("verified List response delivered");
        assert_eq!(page.topics.len(), 1);
        assert_eq!(page.topics[0].name, "agents");

        let conn = network.last_conn();
        transport.disconnect();
        assert!(!transport.is_authenticated());
        assert!(!transport.has_credential());
        assert!(conn.borrow().closed_by_client);
        assert_eq!(conn.borrow().close_reason, Some(CloseReason::Done));
        assert_eq!(
            transport.enqueue(RequestSlot::Search, search_payload("after")),
            Err(TransportError::NotAuthenticated)
        );
    }

    #[test]
    fn rejects_forged_mac_missing_mac_and_corrupt_frames_without_delivering_data() {
        for mode in [
            PeerMode::ForgedMac,
            PeerMode::MissingMac,
            PeerMode::CorruptFrame,
        ] {
            let server_priv = [0x43; KEY_LEN];
            let network =
                MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
            network.set_mode(mode);
            let clock = ManualClock::new(1_000);
            let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
            let events_sink = Rc::clone(&events);

            let transport = QueryTransport::new(
                "wss://example.com/ws".to_owned(),
                TransportConfig::default(),
                Box::new(network),
                Box::new(clock),
                Arc::new(OsRandom),
                Box::new(move |ev| events_sink.borrow_mut().push(ev)),
            );

            transport.authenticate(test_credential(server_priv));
            let id = transport
                .enqueue(
                    RequestSlot::Topics,
                    QueryPayload::List(ListArgs { after: None }),
                )
                .unwrap();

            let outcome = events
                .borrow()
                .iter()
                .find_map(|ev| match ev {
                    TransportEvent::Deliver {
                        id: got, outcome, ..
                    } if *got == id => Some(outcome.clone()),
                    _ => None,
                })
                .expect("protocol error delivered");
            assert!(matches!(
                outcome,
                Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::Protocol(_)
                )))
            ));
        }
    }

    #[test]
    fn fails_handshake_on_timeout_close_and_truncation() {
        for mode in [
            PeerMode::Silent,
            PeerMode::CloseBeforeReply,
            PeerMode::TruncatedReply,
        ] {
            let server_priv = [0x44; KEY_LEN];
            let network =
                MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
            network.set_mode(mode);
            let clock = ManualClock::new(0);
            let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
            let events_sink = Rc::clone(&events);

            let transport = QueryTransport::new(
                "wss://example.com/ws".to_owned(),
                TransportConfig::default(),
                Box::new(network),
                Box::new(clock.clone()),
                Arc::new(OsRandom),
                Box::new(move |ev| events_sink.borrow_mut().push(ev)),
            );

            transport.authenticate(test_credential(server_priv));
            if matches!(mode, PeerMode::Silent) {
                clock.advance(TransportConfig::DEFAULT_HANDSHAKE_TIMEOUT_MS);
            }
            assert!(!transport.is_authenticated());
            assert!(!transport.has_credential());
            assert!(
                events
                    .borrow()
                    .iter()
                    .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
            );
        }
    }

    #[test]
    fn enforces_max_in_flight_coalescing_and_ttl_margin() {
        let server_priv = [0x45; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 1 }, 60_000_000_000);
        network.set_auto_answer(false);
        let clock = ManualClock::new(1_000);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let events_sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| events_sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let id1 = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        let _id2 = transport
            .enqueue(RequestSlot::Show, show_payload("yyyyyyyy"))
            .unwrap();
        let id3 = transport
            .enqueue(RequestSlot::Show, show_payload("xxxxxxxx"))
            .unwrap();

        network.answer_all_pending_on_last();
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == id1
        )));

        clock.advance(60_000 - RequestQueue::CONNECTION_TTL_MARGIN_MS - 1);
        assert!(matches!(transport.phase(), ConnectionPhase::Ready { .. }));
        let before_margin_id = transport
            .enqueue(RequestSlot::Search, search_payload("before_margin"))
            .unwrap();
        assert_eq!(network.connection_count(), 1);

        clock.advance(1);
        assert!(matches!(
            transport.phase(),
            ConnectionPhase::Draining { .. }
        ));
        let search_id = transport
            .enqueue(RequestSlot::Search, search_payload("after_ttl"))
            .unwrap();
        assert_eq!(network.connection_count(), 1);

        let conn1 = network.last_conn();
        network.answer_all_pending_on_last();
        assert_eq!(network.connection_count(), 2);
        assert!(conn1.borrow().closed_by_client);
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(_)), .. } if *id == id3
        )));
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == before_margin_id
        )));

        network.answer_all_pending_on_last();
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == search_id
        )));
    }

    #[test]
    fn reconnects_and_retries_once_on_end_and_handles_busy_countdown_cancel() {
        let server_priv = [0x46; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let clock = ManualClock::new(1_000);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let events_sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| events_sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let id = transport
            .enqueue(RequestSlot::Search, search_payload("idle"))
            .unwrap();
        network.server_end_last(Reason::Idle);
        assert_eq!(network.connection_count(), 2);
        assert!(transport.is_authenticated());
        network.answer_all_pending_on_last();
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id: got, outcome: Ok(QueryAnswer::Search(_)), .. } if *got == id
        )));

        let id2 = transport
            .enqueue(RequestSlot::Search, search_payload("drop"))
            .unwrap();
        network.drop_last_abruptly();
        assert_eq!(network.connection_count(), 3);
        network.answer_all_pending_on_last();
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id: got, outcome: Ok(QueryAnswer::Search(_)), .. } if *got == id2
        )));

        let id3 = transport
            .enqueue(RequestSlot::Search, search_payload("busy"))
            .unwrap();
        network.fail_next_request_on_last(Unauthenticated::Busy {
            retry_after_ms: 1_000,
        });
        let retry = transport.active_retry().expect("busy retry active");
        assert_eq!(retry.reason, RetryReason::Busy);
        assert_eq!(retry.remaining_ms, 1_000);

        clock.advance(250);
        assert_eq!(transport.active_retry().unwrap().remaining_ms, 750);

        transport.cancel_retry(Some(RequestSlot::Search));
        assert!(transport.active_retry().is_none());
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id: got,
                outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
                ..
            } if *got == id3
        )));
    }

    #[test]
    fn post_auth_reconnect_failure_keeps_credential_and_reentrant_enqueue_works() {
        let server_priv = [0x47; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        let clock = ManualClock::new(1_000);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let transport_slot: Rc<RefCell<Option<Rc<QueryTransport>>>> = Rc::new(RefCell::new(None));

        let events_sink = Rc::clone(&events);
        let transport_ref = Rc::clone(&transport_slot);
        let transport = Rc::new(QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| {
                if matches!(ev, TransportEvent::Authenticated)
                    && let Some(t) = transport_ref.borrow().as_ref()
                {
                    let _ = t.enqueue(
                        RequestSlot::Topics,
                        QueryPayload::List(ListArgs { after: None }),
                    );
                }
                events_sink.borrow_mut().push(ev);
            }),
        ));
        *transport_slot.borrow_mut() = Some(Rc::clone(&transport));

        transport.authenticate(test_credential(server_priv));
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                slot: RequestSlot::Topics,
                outcome: Ok(QueryAnswer::List(_)),
                ..
            }
        )));

        network.server_end_last(Reason::Idle);
        network.set_mode(PeerMode::CloseBeforeReply);
        let failed_id = transport
            .enqueue(RequestSlot::Search, search_payload("offline"))
            .unwrap();
        assert!(transport.is_authenticated());
        assert!(transport.has_credential());
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::HandshakeFailed(_)
                ))),
                ..
            } if *id == failed_id
        )));

        network.set_mode(PeerMode::Normal);
        let ok_id = transport
            .enqueue(RequestSlot::Search, search_payload("recovered"))
            .unwrap();
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Ok(QueryAnswer::Search(_)),
                ..
            } if *id == ok_id
        )));
        *transport_slot.borrow_mut() = None;
    }

    #[test]
    fn rejects_zero_usable_lifetime_and_handles_oversized_request_and_cancel_slot() {
        let server_priv = [0x48; KEY_LEN];
        for lifetime_ns in [5_000_000_000, 10_000_000_000] {
            let short_net = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, lifetime_ns);
            let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&events);
            let short_transport = QueryTransport::new(
                "wss://example.com/ws".to_owned(),
                TransportConfig::default(),
                Box::new(short_net),
                Box::new(ManualClock::new(0)),
                Arc::new(OsRandom),
                Box::new(move |ev| sink.borrow_mut().push(ev)),
            );
            short_transport.authenticate(test_credential(server_priv));
            assert!(!short_transport.is_authenticated());
            assert!(!short_transport.has_credential());
            assert!(
                events
                    .borrow()
                    .iter()
                    .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
            );
        }

        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let clock = ManualClock::new(1_000);
        let events2: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink2 = Rc::clone(&events2);
        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| sink2.borrow_mut().push(ev)),
        );
        transport.authenticate(test_credential(server_priv));

        let huge_payload = QueryPayload::Search {
            topic: None,
            args: SearchArgs {
                query: Query {
                    terms: vec!["x".repeat(256); 300],
                    ..Query::default()
                },
            },
        };
        let huge_id = transport
            .enqueue(RequestSlot::Search, huge_payload)
            .unwrap();
        assert!(events2.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Err(DeliverError::Failure(Failure::Invalid(_))),
                ..
            } if *id == huge_id
        )));

        let cancel_id = transport
            .enqueue(RequestSlot::Search, search_payload("cancel_slot"))
            .unwrap();
        network.fail_next_request_on_last(Unauthenticated::Busy {
            retry_after_ms: 1_000,
        });
        assert!(transport.active_retry().is_some());
        transport.cancel_slot(RequestSlot::Search);
        assert!(transport.active_retry().is_none());
        clock.advance(2_000);
        assert!(!events2.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == cancel_id
        )));

        network.server_end_last(Reason::Idle);
        network.set_lifetime_ns(10_000_000_000);
        let post_auth_short_id = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        assert_eq!(network.connection_count(), 2);
        assert!(transport.is_authenticated());
        assert!(events2.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::Protocol(_)
                ))),
                ..
            } if *id == post_auth_short_id
        )));
    }

    #[test]
    fn rearms_ttl_timer_on_early_wakeup_and_handles_explicit_tick_and_zero_countdown() {
        let server_priv = [0x49; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let clock = ManualClock::new(1_000);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig {
                handshake_timeout_ms: TransportConfig::DEFAULT_HANDSHAKE_TIMEOUT_MS,
                retry_countdown_interval_ms: Some(0),
            },
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let _in_flight = transport
            .enqueue(RequestSlot::Search, search_payload("early_ttl"))
            .unwrap();
        assert_eq!(clock.pending_timer_due_ms(), vec![51_000]);
        assert!(clock.fire_earliest_timer_at(50_999));
        assert!(matches!(transport.phase(), ConnectionPhase::Ready { .. }));
        assert_eq!(clock.pending_timer_due_ms(), vec![51_000]);

        clock.advance_to(51_000);
        assert!(matches!(
            transport.phase(),
            ConnectionPhase::Draining { .. }
        ));
        network.answer_all_pending_on_last();
        assert_eq!(transport.phase(), ConnectionPhase::IdleClosed);

        let busy_id = transport
            .enqueue(RequestSlot::Search, search_payload("tick_retry"))
            .unwrap();
        network.fail_next_request_on_last(Unauthenticated::Busy {
            retry_after_ms: 500,
        });
        assert_eq!(clock.pending_timer_due_ms(), vec![51_500, 101_000]);
        clock.set_now_ms(51_500);
        transport.tick();
        assert!(transport.active_retry().is_none());
        network.answer_all_pending_on_last();
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == busy_id
        )));
    }

    type StatusLog = Rc<RefCell<Vec<(ConnectionPhase, Option<RetryStatus>)>>>;

    #[test]
    fn reports_connecting_phase_during_handshake_and_emits_status_sequence() {
        let server_priv = [0x4a; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_defer_open(true);
        network.set_auto_answer(false);
        let clock = ManualClock::new(1_000);
        let statuses: StatusLog = Rc::new(RefCell::new(Vec::new()));
        let statuses_sink = Rc::clone(&statuses);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| {
                if let TransportEvent::StatusChanged {
                    phase,
                    active_retry,
                } = ev
                {
                    statuses_sink.borrow_mut().push((phase, active_retry));
                }
            }),
        );

        transport.authenticate(test_credential(server_priv));
        assert_eq!(transport.phase(), ConnectionPhase::Connecting);
        assert_eq!(
            *statuses.borrow(),
            vec![(ConnectionPhase::Connecting, None)]
        );

        network.emit_on_last(SocketEvent::Open);
        assert!(matches!(transport.phase(), ConnectionPhase::Ready { .. }));

        let _id = transport
            .enqueue(RequestSlot::Search, search_payload("status_seq"))
            .unwrap();
        network.fail_next_request_on_last(Unauthenticated::Busy {
            retry_after_ms: 500,
        });
        clock.advance(250);
        clock.advance(250);
        clock.advance(49_500);
        network.answer_all_pending_on_last();

        let recorded = statuses.borrow();
        assert!(matches!(recorded[0], (ConnectionPhase::Connecting, None)));
        assert!(matches!(recorded[1], (ConnectionPhase::Ready { .. }, None)));
        assert!(matches!(
            recorded[2],
            (
                ConnectionPhase::Ready { .. },
                Some(RetryStatus {
                    reason: RetryReason::Busy,
                    remaining_ms: 500,
                    ..
                })
            )
        ));
        assert!(matches!(
            recorded[3],
            (
                ConnectionPhase::Ready { .. },
                Some(RetryStatus {
                    reason: RetryReason::Busy,
                    remaining_ms: 250,
                    ..
                })
            )
        ));
        assert!(
            recorded
                .iter()
                .any(|s| matches!(s, (ConnectionPhase::Draining { .. }, None)))
        );
        assert!(matches!(
            recorded.last(),
            Some((ConnectionPhase::IdleClosed, None))
        ));
    }

    #[test]
    fn reentrant_disconnect_and_authenticate_clear_stale_queued_events() {
        let server_priv = [0x4b; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let transport_slot: Rc<RefCell<Option<Rc<QueryTransport>>>> = Rc::new(RefCell::new(None));
        let action: Rc<Cell<u8>> = Rc::new(Cell::new(1));

        let events_sink = Rc::clone(&events);
        let transport_ref = Rc::clone(&transport_slot);
        let action_ref = Rc::clone(&action);
        let transport = Rc::new(QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| {
                events_sink.borrow_mut().push(ev.clone());
                if matches!(ev, TransportEvent::Deliver { .. })
                    && let Some(t) = transport_ref.borrow().as_ref()
                {
                    match action_ref.replace(0) {
                        1 => t.disconnect(),
                        2 => t.authenticate(test_credential(server_priv)),
                        _ => {}
                    }
                }
            }),
        ));
        *transport_slot.borrow_mut() = Some(Rc::clone(&transport));

        transport.authenticate(test_credential(server_priv));
        let first_id = transport
            .enqueue(RequestSlot::Search, search_payload("one"))
            .unwrap();
        let second_id = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        network.answer_all_pending_on_last();

        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == first_id
        )));
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == second_id
        )));
        assert!(matches!(
            events.borrow().last(),
            Some(TransportEvent::Disconnected)
        ));

        events.borrow_mut().clear();
        action.set(2);
        transport.authenticate(test_credential(server_priv));
        let old_first = transport
            .enqueue(RequestSlot::Search, search_payload("old1"))
            .unwrap();
        let old_second = transport
            .enqueue(RequestSlot::Show, show_payload("yyyyyyyy"))
            .unwrap();
        network.answer_all_pending_on_last();

        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == old_first
        )));
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == old_second
        )));
        *transport_slot.borrow_mut() = None;
    }

    #[test]
    fn failed_send_closes_socket_and_skips_subsequent_queued_send() {
        let server_priv = [0x4c; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_defer_open(true);
        network.set_fault(MockFault::EstablishedSend);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let first_id = transport
            .enqueue(RequestSlot::Search, search_payload("first"))
            .unwrap();
        let second_id = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();

        let conn1 = network.last_conn();
        network.emit_on_last(SocketEvent::Open);

        assert_eq!(conn1.borrow().established_send_attempts, 1);
        assert!(conn1.borrow().closed_by_client);
        assert_eq!(network.connection_count(), 2);

        network.set_fault(MockFault::None);
        network.set_defer_open(false);
        network.emit_on_last(SocketEvent::Open);

        let recorded = events.borrow();
        assert!(recorded.iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == first_id
        )));
        assert!(recorded.iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(_)), .. } if *id == second_id
        )));
    }

    #[test]
    fn chunks_outbound_requests_over_16k_and_reassembles_split_inbound_frames() {
        let server_priv = [0x4d; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_inbound_chunk_size(Some(400));
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        assert!(transport.is_authenticated());
        let before_chunks = network.last_conn().borrow().outbound_chunk_sizes.len();

        let large_query = QueryPayload::Search {
            topic: None,
            args: SearchArgs {
                query: Query {
                    terms: vec!["a".repeat(256); 80],
                    ..Query::default()
                },
            },
        };
        let large_id = transport.enqueue(RequestSlot::Search, large_query).unwrap();

        let chunk_sizes =
            network.last_conn().borrow().outbound_chunk_sizes[before_chunks..].to_vec();
        assert!(chunk_sizes.len() >= 2, "chunk_sizes={chunk_sizes:?}");
        assert!(
            chunk_sizes
                .iter()
                .all(|&sz| sz > 0 && sz <= QueryTransport::MAX_OUTBOUND_CHUNK)
        );
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == large_id
        )));
    }

    #[test]
    fn handles_pre_open_connect_and_hello_send_failures() {
        let server_priv = [0x4e; KEY_LEN];

        for pre_open_event in [
            SocketEvent::ProtocolError("text frame".to_owned()),
            SocketEvent::Error("ws error".to_owned()),
            SocketEvent::Closed {
                code: 1006,
                reason: String::new(),
                was_clean: false,
            },
            SocketEvent::Closed {
                code: 1008,
                reason: "origin denied".to_owned(),
                was_clean: true,
            },
            SocketEvent::Binary(vec![1, 2, 3]),
        ] {
            let network =
                MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
            network.set_defer_open(true);
            let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&events);
            let transport = QueryTransport::new(
                "wss://example.com/ws".to_owned(),
                TransportConfig::default(),
                Box::new(network.clone()),
                Box::new(ManualClock::new(0)),
                Arc::new(OsRandom),
                Box::new(move |ev| sink.borrow_mut().push(ev)),
            );
            transport.authenticate(test_credential(server_priv));
            network.emit_on_last(pre_open_event);
            assert!(!transport.is_authenticated());
            assert!(!transport.has_credential());
            assert_eq!(network.connection_count(), 1);
            assert!(
                events
                    .borrow()
                    .iter()
                    .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
            );
        }

        for fault in [MockFault::Connect, MockFault::HelloSend] {
            let network =
                MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
            network.set_fault(fault);
            let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&events);
            let transport = QueryTransport::new(
                "wss://example.com/ws".to_owned(),
                TransportConfig::default(),
                Box::new(network),
                Box::new(ManualClock::new(0)),
                Arc::new(OsRandom),
                Box::new(move |ev| sink.borrow_mut().push(ev)),
            );
            transport.authenticate(test_credential(server_priv));
            assert!(!transport.is_authenticated());
            assert!(!transport.has_credential());
            assert!(
                events
                    .borrow()
                    .iter()
                    .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
            );
        }
    }

    #[test]
    fn handles_protocol_error_without_auto_retry() {
        let server_priv = [0x4f; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);
        let transport = QueryTransport::new(
            "wss://example.com/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );
        transport.authenticate(test_credential(server_priv));
        let proto_id = transport
            .enqueue(RequestSlot::Search, search_payload("proto_err"))
            .unwrap();
        network.emit_on_last(SocketEvent::ProtocolError(
            "unexpected non-binary WebSocket message".to_owned(),
        ));
        assert_eq!(network.connection_count(), 1);
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::Protocol(_)
                ))),
                ..
            } if *id == proto_id
        )));

        network.set_defer_open(true);
        let reconnect_proto_id = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        network.emit_on_last(SocketEvent::ProtocolError(
            "unexpected non-binary WebSocket message".to_owned(),
        ));
        assert_eq!(network.connection_count(), 2);
        assert!(transport.is_authenticated());
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::HandshakeFailed(_)
                ))),
                ..
            } if *id == reconnect_proto_id
        )));
    }
}
