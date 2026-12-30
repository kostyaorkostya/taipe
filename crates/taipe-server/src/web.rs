//! The `web` server process: single-threaded non-blocking `poll(2)` driver
//! serving embedded static assets over HTTP/1.1 and bridging RFC 6455
//! WebSocket binary streams over the starter-created `web-bridge` mux channel.

use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::Beat as _;
use taipe_core::clock::{Clock, Instant};
use taipe_ipc::IncarnationId;
use taipe_metrics::MetricsWrite;
use taipe_metrics::table::{
    WEB_HTTP_REQUESTS, WEB_ORIGIN_REJECTIONS, WEB_WS_BYTES, WEB_WS_CONNECTIONS, WebDirection,
    WebStatusClass,
};
use taipe_roles::heartbeat::{Beating, ProcessHeartbeat};
use taipe_web::{
    AssetBundle, CloseReason, HttpConfig, HttpEvent, HttpServer, Mux, MuxConfig, MuxConfigError,
    MuxEnd, MuxError, MuxEvent, Origin, WsConfig, WsConn, WsInputEvent, WsTxChunk,
};
use tracing::warn;

/// Runtime configuration for the `web` server poll loop.
#[derive(Clone, Debug)]
pub struct WebConfig {
    pub max_connections: NonZeroUsize,
    pub allowed_origins: Vec<Origin>,
    pub http_read_timeout: Duration,
    pub http_write_timeout: Duration,
    pub ws_write_timeout: Duration,
    pub post_eof_flush_timeout: Duration,
}

impl WebConfig {
    pub const DEFAULT_HTTP_READ_TIMEOUT: Duration = Duration::from_secs(10);
    pub const DEFAULT_HTTP_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
    pub const DEFAULT_WS_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
    pub const DEFAULT_POST_EOF_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

    pub fn new(max_connections: NonZeroUsize, allowed_origins: Vec<Origin>) -> Self {
        Self {
            max_connections,
            allowed_origins,
            http_read_timeout: Self::DEFAULT_HTTP_READ_TIMEOUT,
            http_write_timeout: Self::DEFAULT_HTTP_WRITE_TIMEOUT,
            ws_write_timeout: Self::DEFAULT_WS_WRITE_TIMEOUT,
            post_eof_flush_timeout: Self::DEFAULT_POST_EOF_FLUSH_TIMEOUT,
        }
    }
}

/// Fatal error terminating the `web` server process.
///
/// Format strings intentionally omit untrusted HTTP/WS peer input so reports
/// stay below the journald single-datagram ceiling without `Syscalls::Ancillary`.
#[derive(Debug, thiserror::Error)]
pub enum WebError {
    #[error(transparent)]
    MuxConfig(#[from] MuxConfigError),
    #[error("web-bridge protocol error: {0}")]
    Mux(#[from] MuxError),
    #[error("web-bridge channel closed unexpectedly")]
    MuxClosed,
    #[error("web server I/O error: {0}")]
    Io(#[from] io::Error),
}

enum HttpPhase {
    ReadingHead { deadline: Instant },
    WritingResponse { deadline: Instant },
}

struct HttpConn {
    server: HttpServer,
    phase: HttpPhase,
}

struct WsBridge {
    stream_id: u64,
    ws: WsConn,
    upgrade_response: Vec<u8>,
    upgrade_pos: usize,
    to_mux: Vec<u8>,
    to_mux_pos: usize,
    remote_eof: bool,
    mux_reset: bool,
    mux_closed: bool,
    write_deadline: Option<Instant>,
}

impl WsBridge {
    fn to_mux_pending(&self) -> &[u8] {
        &self.to_mux[self.to_mux_pos..]
    }

    fn advance_to_mux(&mut self, n: usize) {
        self.to_mux_pos += n;
        if self.to_mux_pos >= self.to_mux.len() {
            self.to_mux.clear();
            self.to_mux_pos = 0;
        }
    }

    fn wants_read(&self, mux: &Mux, mux_open: bool) -> bool {
        mux_open
            && !self.remote_eof
            && !self.mux_reset
            && !self.mux_closed
            && !self.ws.is_rx_closed()
            && self.to_mux_pending().is_empty()
            && mux.can_send_data()
            && mux.stream_send_credit(self.stream_id) > 0
    }

    fn wants_write(&mut self, mux: &Mux) -> bool {
        if self.upgrade_pos < self.upgrade_response.len() {
            return true;
        }
        if self.mux_reset || self.ws.is_tx_done() {
            return false;
        }
        let recv_len = mux.recv_len(self.stream_id);
        self.ws.poll_tx(recv_len, self.remote_eof).is_some()
    }
}

enum ConnState {
    Http(HttpConn),
    Ws(Box<WsBridge>),
}

struct Connection {
    stream: UnixStream,
    state: ConnState,
}

impl Connection {
    fn is_ws(&self) -> bool {
        matches!(self.state, ConnState::Ws(_))
    }

    fn ws_mut(&mut self) -> Option<&mut WsBridge> {
        match &mut self.state {
            ConnState::Ws(ws) => Some(ws),
            ConnState::Http(_) => None,
        }
    }
}

/// Runs the `web` server process on `listener` and `mux_stream` until `stop`
/// signals shutdown and active WebSocket connections finish draining, or until
/// the `web-bridge` channel fails.
#[expect(
    clippy::too_many_arguments,
    reason = "each is a part the process hands the web server"
)]
pub fn serve_web(
    listener: &UnixListener,
    mux_stream: UnixStream,
    assets: &AssetBundle,
    incarnation: IncarnationId,
    config: WebConfig,
    stop: impl AsFd,
    clock: &dyn Clock,
    metrics: &dyn MetricsWrite,
    heartbeat: &dyn ProcessHeartbeat,
    every: Duration,
) -> Result<(), WebError> {
    let mut driver = WebDriver::new(
        listener,
        mux_stream,
        assets,
        incarnation,
        config,
        stop.as_fd(),
        clock,
        metrics,
        heartbeat,
        every,
    )?;
    driver.run()
}

struct WebDriver<'a> {
    listener: &'a UnixListener,
    mux_stream: Option<UnixStream>,
    mux: Mux,
    assets: &'a AssetBundle,
    config: WebConfig,
    http_config: HttpConfig,
    stop: BorrowedFd<'a>,
    clock: &'a dyn Clock,
    metrics: &'a dyn MetricsWrite,
    beating: Beating<'a>,
    served_announced: bool,
    stopping: bool,
    post_eof_deadline: Option<Instant>,
    accept_backoff_until: Option<Instant>,
    connections: Vec<Connection>,
    active_ws: usize,
    rr_cursor: usize,
}

impl<'a> WebDriver<'a> {
    const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);
    const READ_SCRATCH: usize = 16 << 10;
    const MUX_READ_SCRATCH: usize = 32 << 10;

    #[expect(
        clippy::too_many_arguments,
        reason = "each is a part the process hands the web server"
    )]
    fn new(
        listener: &'a UnixListener,
        mux_stream: UnixStream,
        assets: &'a AssetBundle,
        incarnation: IncarnationId,
        config: WebConfig,
        stop: BorrowedFd<'a>,
        clock: &'a dyn Clock,
        metrics: &'a dyn MetricsWrite,
        heartbeat: &'a dyn ProcessHeartbeat,
        every: Duration,
    ) -> Result<Self, WebError> {
        listener.set_nonblocking(true)?;
        mux_stream.set_nonblocking(true)?;
        let mux_config = MuxConfig::for_max_streams(config.max_connections.get())?;
        let mux = Mux::new(MuxEnd::Web, incarnation.0, mux_config)?;
        let http_config = HttpConfig {
            allowed_origins: config.allowed_origins.clone(),
            ..HttpConfig::default()
        };
        let capacity = config.max_connections.get();
        Ok(Self {
            listener,
            mux_stream: Some(mux_stream),
            mux,
            assets,
            config,
            http_config,
            stop,
            clock,
            metrics,
            beating: Beating::new(heartbeat, every),
            served_announced: false,
            stopping: false,
            post_eof_deadline: None,
            accept_backoff_until: None,
            connections: Vec::with_capacity(capacity.min(256)),
            active_ws: 0,
            rr_cursor: 0,
        })
    }

    fn run(&mut self) -> Result<(), WebError> {
        let mut mux_events = Vec::new();
        let mut mux_buf = vec![0u8; Self::MUX_READ_SCRATCH];
        let mut conn_buf = vec![0u8; Self::READ_SCRATCH];

        loop {
            if self.step(&mut mux_buf, &mut mux_events, &mut conn_buf)? {
                return Ok(());
            }
        }
    }

    fn step(
        &mut self,
        mux_buf: &mut [u8],
        mux_events: &mut Vec<MuxEvent>,
        conn_buf: &mut [u8],
    ) -> Result<bool, WebError> {
        let now = self.clock.now();
        self.expire_connections(now)?;
        self.flush_ws_to_mux()?;
        self.flush_mux_outbound()?;

        if let Some(deadline) = self.post_eof_deadline
            && (self.connections.is_empty() || now >= deadline)
        {
            self.close_all_connections();
            return Ok(true);
        }

        if self.mux.is_greeted() && !self.served_announced {
            self.served_announced = true;
            self.beating.serve();
        }

        let timeout = self.next_timeout(now);
        self.beating.beat();

        let Some((stopped, mux_ready, accept_ready, conn_revents)) =
            self.poll_once(timeout.as_ref(), now)?
        else {
            return Ok(false);
        };

        let now = self.clock.now();
        let mut connections_removed = false;
        if stopped && !self.stopping {
            let before = self.connections.len();
            self.begin_stop();
            connections_removed |= self.connections.len() != before;
            if !self.mux.is_greeted() {
                self.close_all_connections();
                return Ok(true);
            }
        }

        if let Some(rev) = mux_ready {
            if rev.contains(PollFlags::OUT) {
                self.flush_mux_outbound()?;
            }
            if rev.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
                let before = self.connections.len();
                self.read_mux(mux_buf, mux_events, now)?;
                connections_removed |= self.connections.len() != before;
            }
        }

        if accept_ready && !self.stopping {
            self.accept_ready(now);
        }

        if !connections_removed {
            self.advance_connections(&conn_revents, conn_buf, now)?;
        }
        self.flush_ws_to_mux()?;
        self.flush_mux_outbound()?;
        Ok(false)
    }

    #[expect(
        clippy::type_complexity,
        reason = "internal poll return tuple matching single call site"
    )]
    fn poll_once(
        &mut self,
        timeout: Option<&Timespec>,
        now: Instant,
    ) -> Result<Option<(bool, Option<PollFlags>, bool, Vec<PollFlags>)>, WebError> {
        let watch_stop = !self.stopping;
        let accepting = self.should_accept(now);
        let mux_present = self.mux_stream.is_some();
        let mux_wants_write = mux_present && self.mux.outbound_len() > 0;

        let mut polled = Vec::with_capacity(
            usize::from(watch_stop)
                + usize::from(mux_present)
                + usize::from(accepting)
                + self.connections.len(),
        );
        if watch_stop {
            polled.push(PollFd::new(&self.stop, PollFlags::IN));
        }
        if let Some(mux_stream) = &self.mux_stream {
            let mut flags = PollFlags::IN;
            if mux_wants_write {
                flags |= PollFlags::OUT;
            }
            polled.push(PollFd::new(mux_stream, flags));
        }
        if accepting {
            polled.push(PollFd::new(self.listener, PollFlags::IN));
        }
        let mut flags_list = Vec::with_capacity(self.connections.len());
        for conn in &mut self.connections {
            flags_list.push(Self::conn_poll_flags(
                conn,
                &self.mux,
                self.mux_stream.is_some(),
            ));
        }
        for (conn, flags) in self.connections.iter().zip(flags_list) {
            polled.push(PollFd::new(&conn.stream, flags));
        }
        match poll(&mut polled, timeout) {
            Ok(_) => {}
            Err(rustix::io::Errno::INTR) => return Ok(None),
            Err(err) => return Err(WebError::Io(err.into())),
        }
        let mut idx = 0;
        let stopped = if watch_stop {
            let ready = !polled[idx].revents().is_empty();
            idx += 1;
            ready
        } else {
            false
        };
        let mux_ready = if mux_present {
            let rev = polled[idx].revents();
            idx += 1;
            Some(rev)
        } else {
            None
        };
        let accept_ready = if accepting {
            let ready = !polled[idx].revents().is_empty();
            idx += 1;
            ready
        } else {
            false
        };
        let conn_revents: Vec<PollFlags> = polled[idx..].iter().map(PollFd::revents).collect();
        Ok(Some((stopped, mux_ready, accept_ready, conn_revents)))
    }

    fn should_accept(&self, now: Instant) -> bool {
        self.served_announced
            && !self.stopping
            && self.mux_stream.is_some()
            && self.connections.len() < self.config.max_connections.get()
            && self.accept_backoff_until.is_none_or(|until| now >= until)
    }

    fn conn_poll_flags(conn: &mut Connection, mux: &Mux, mux_open: bool) -> PollFlags {
        match &mut conn.state {
            ConnState::Http(http) => match http.phase {
                HttpPhase::ReadingHead { .. } => PollFlags::IN,
                HttpPhase::WritingResponse { .. } => PollFlags::OUT,
            },
            ConnState::Ws(ws) => {
                let mut flags = PollFlags::empty();
                if ws.wants_read(mux, mux_open) {
                    flags |= PollFlags::IN;
                }
                if ws.wants_write(mux) {
                    flags |= PollFlags::OUT;
                }
                flags
            }
        }
    }

    fn next_timeout(&mut self, now: Instant) -> Option<Timespec> {
        let mut wait = self.beating.due(now);
        let mut consider = |deadline: Instant| {
            let dur = deadline.saturating_duration_since(now);
            wait = Some(match wait {
                Some(cur) => cur.min(dur),
                None => dur,
            });
        };
        if let Some(until) = self.accept_backoff_until
            && until > now
        {
            consider(until);
        }
        if let Some(deadline) = self.post_eof_deadline {
            consider(deadline);
        }
        for conn in &self.connections {
            match &conn.state {
                ConnState::Http(http) => match http.phase {
                    HttpPhase::ReadingHead { deadline }
                    | HttpPhase::WritingResponse { deadline } => consider(deadline),
                },
                ConnState::Ws(ws) => {
                    if let Some(deadline) = ws.write_deadline {
                        consider(deadline);
                    }
                }
            }
        }
        wait.and_then(|dur| Timespec::try_from(dur).ok())
    }

    fn begin_stop(&mut self) {
        self.stopping = true;
        self.connections.retain(|conn| {
            !matches!(
                conn.state,
                ConnState::Http(HttpConn {
                    phase: HttpPhase::ReadingHead { .. },
                    ..
                })
            )
        });
    }

    fn close_all_connections(&mut self) {
        self.connections.clear();
        self.active_ws = 0;
        self.metrics.set(WEB_WS_CONNECTIONS, 0);
    }

    fn update_ws_gauge(&mut self) {
        let count = self.connections.iter().filter(|c| c.is_ws()).count();
        if count != self.active_ws {
            self.active_ws = count;
            self.metrics.set(WEB_WS_CONNECTIONS, count as u64);
        }
    }

    fn expire_connections(&mut self, now: Instant) -> Result<(), WebError> {
        let mut i = 0;
        while i < self.connections.len() {
            let expired = match &mut self.connections[i].state {
                ConnState::Http(http) => match http.phase {
                    HttpPhase::ReadingHead { deadline }
                    | HttpPhase::WritingResponse { deadline } => now >= deadline,
                },
                ConnState::Ws(ws) => {
                    let wants_write = ws.wants_write(&self.mux);
                    if wants_write {
                        let deadline = *ws
                            .write_deadline
                            .get_or_insert(now + self.config.ws_write_timeout);
                        now >= deadline
                    } else {
                        ws.write_deadline = None;
                        false
                    }
                }
            };
            if expired {
                let conn = self.connections.swap_remove(i);
                self.close_dropped_conn(conn)?;
            } else {
                i += 1;
            }
        }
        self.update_ws_gauge();
        Ok(())
    }

    fn close_dropped_conn(&mut self, conn: Connection) -> Result<(), WebError> {
        if let ConnState::Ws(ws) = conn.state
            && !ws.mux_closed
            && self.mux_stream.is_some()
        {
            self.close_mux_stream(ws.stream_id, CloseReason::Reset)?;
        }
        Ok(())
    }

    fn close_mux_stream(&mut self, stream_id: u64, reason: CloseReason) -> Result<(), WebError> {
        if let Err(err) = self.mux.close_stream(stream_id, reason)
            && self.mux.is_failed()
        {
            return Err(WebError::Mux(err));
        }
        Ok(())
    }

    fn flush_mux_outbound(&mut self) -> Result<(), WebError> {
        let Some(mux_stream) = self.mux_stream.as_mut() else {
            return Ok(());
        };
        while self.mux.outbound_len() > 0 {
            let slice = self.mux.outbound_slice();
            match mux_stream.write(slice) {
                Ok(0) => {
                    return if self.stopping {
                        Ok(())
                    } else {
                        Err(WebError::MuxClosed)
                    };
                }
                Ok(n) => self.mux.consume_outbound(n),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => {
                    return if self.stopping {
                        Ok(())
                    } else {
                        Err(WebError::Io(err))
                    };
                }
            }
        }
        Ok(())
    }

    fn read_mux(
        &mut self,
        buf: &mut [u8],
        events: &mut Vec<MuxEvent>,
        now: Instant,
    ) -> Result<(), WebError> {
        let Some(mux_stream) = self.mux_stream.as_mut() else {
            return Ok(());
        };
        let read = loop {
            match mux_stream.read(buf) {
                Ok(n) => break n,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => {
                    self.close_all_connections();
                    return Err(WebError::Io(err));
                }
            }
        };
        if read == 0 {
            if self.stopping {
                let _ = self.mux.finish_input();
                // Drop the mux fd immediately upon EOF before flushing
                // buffered RemoteEof bytes to browsers so query-front sees EOF
                // on an empty receive queue.
                self.mux_stream = None;
                self.connections
                    .retain(|conn| matches!(&conn.state, ConnState::Ws(ws) if ws.remote_eof));
                self.update_ws_gauge();
                self.post_eof_deadline = Some(now + self.config.post_eof_flush_timeout);
                return Ok(());
            }
            self.close_all_connections();
            return match self.mux.finish_input() {
                Ok(()) => Err(WebError::MuxClosed),
                Err(err) => Err(WebError::Mux(err)),
            };
        }
        events.clear();
        if let Err(err) = self.mux.push_input(&buf[..read], events) {
            self.close_all_connections();
            return Err(WebError::Mux(err));
        }
        for &event in events.iter() {
            match event {
                MuxEvent::Greeted
                | MuxEvent::StreamOpened(_)
                | MuxEvent::StreamData(_)
                | MuxEvent::StreamWindow(_) => {}
                MuxEvent::StreamEof(id) => {
                    for conn in &mut self.connections {
                        if let Some(ws) = conn.ws_mut()
                            && ws.stream_id == id
                        {
                            ws.remote_eof = true;
                            ws.to_mux.clear();
                            ws.to_mux_pos = 0;
                            break;
                        }
                    }
                }
                MuxEvent::StreamReset(id) => {
                    for conn in &mut self.connections {
                        if let Some(ws) = conn.ws_mut()
                            && ws.stream_id == id
                        {
                            ws.mux_reset = true;
                            ws.mux_closed = true;
                            ws.to_mux.clear();
                            ws.to_mux_pos = 0;
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn accept_ready(&mut self, now: Instant) {
        while self.connections.len() < self.config.max_connections.get() {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    if stream.set_nonblocking(true).is_err() {
                        continue;
                    }
                    self.connections.push(Connection {
                        stream,
                        state: ConnState::Http(HttpConn {
                            server: HttpServer::new(),
                            phase: HttpPhase::ReadingHead {
                                deadline: now + self.config.http_read_timeout,
                            },
                        }),
                    });
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                    ) => {}
                Err(err) => {
                    warn!(kind = ?err.kind(), "cannot accept a connection");
                    self.accept_backoff_until = Some(now + Self::ACCEPT_BACKOFF);
                    break;
                }
            }
        }
    }

    fn advance_connections(
        &mut self,
        revents: &[PollFlags],
        buf: &mut [u8],
        now: Instant,
    ) -> Result<(), WebError> {
        let len = revents.len().min(self.connections.len());
        let mut to_remove = Vec::new();
        for offset in 0..len {
            let idx = (self.rr_cursor + offset) % len;
            let rev = revents[idx];
            if rev.is_empty() {
                if let ConnState::Ws(ws) = &self.connections[idx].state
                    && ws.mux_reset
                    && ws.upgrade_pos >= ws.upgrade_response.len()
                {
                    to_remove.push(idx);
                }
                continue;
            }
            let keep = self.advance_one(idx, rev, buf, now)?;
            if !keep {
                to_remove.push(idx);
            }
        }
        if len > 0 {
            self.rr_cursor = (self.rr_cursor + 1) % len;
        }
        to_remove.sort_unstable_by(|a, b| b.cmp(a));
        to_remove.dedup();
        for idx in to_remove {
            let conn = self.connections.swap_remove(idx);
            self.close_dropped_conn(conn)?;
        }
        self.update_ws_gauge();
        Ok(())
    }

    fn advance_one(
        &mut self,
        idx: usize,
        rev: PollFlags,
        buf: &mut [u8],
        now: Instant,
    ) -> Result<bool, WebError> {
        let is_http = matches!(self.connections[idx].state, ConnState::Http(_));
        if is_http {
            self.advance_http(idx, rev, buf, now)
        } else {
            self.advance_ws(idx, rev, buf, now)
        }
    }

    fn advance_http(
        &mut self,
        idx: usize,
        rev: PollFlags,
        buf: &mut [u8],
        now: Instant,
    ) -> Result<bool, WebError> {
        let reading = matches!(
            self.connections[idx].state,
            ConnState::Http(HttpConn {
                phase: HttpPhase::ReadingHead { .. },
                ..
            })
        );
        if reading && rev.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
            let n = loop {
                match self.connections[idx].stream.read(buf) {
                    Ok(n) => break n,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(true),
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => return Ok(false),
                }
            };
            if n == 0 {
                return Ok(false);
            }
            let can_open = self.mux.can_open_stream();
            let event = match &mut self.connections[idx].state {
                ConnState::Http(http) => {
                    http.server
                        .push_input(&buf[..n], &self.http_config, self.assets, can_open)
                }
                ConnState::Ws(_) => unreachable!(),
            };
            match event {
                HttpEvent::NeedMore => return Ok(true),
                HttpEvent::Response {
                    status,
                    origin_rejected,
                } => {
                    if let Some(class) = WebStatusClass::from_status(status) {
                        self.metrics.add(WEB_HTTP_REQUESTS.at(class), 1);
                    }
                    if origin_rejected {
                        self.metrics.add(WEB_ORIGIN_REJECTIONS, 1);
                    }
                    if let ConnState::Http(http) = &mut self.connections[idx].state {
                        http.phase = HttpPhase::WritingResponse {
                            deadline: now + self.config.http_write_timeout,
                        };
                    }
                    return self.write_http_response(idx);
                }
                HttpEvent::Upgrade { response, trailing } => {
                    self.metrics
                        .add(WEB_HTTP_REQUESTS.at(WebStatusClass::Informational), 1);
                    let stream_id = match self.mux.open_stream() {
                        Ok(id) => id,
                        Err(err) => {
                            if self.mux.is_failed() {
                                self.close_all_connections();
                                return Err(WebError::Mux(err));
                            }
                            return Ok(false);
                        }
                    };
                    let mut ws = WsConn::new(WsConfig::default());
                    let mut to_mux = Vec::new();
                    let mut mux_closed = false;
                    if !trailing.is_empty() {
                        let ev = ws.push_input(&trailing, &mut to_mux);
                        if matches!(ev, WsInputEvent::PeerClosed { .. } | WsInputEvent::Error(_)) {
                            self.close_mux_stream(stream_id, CloseReason::Reset)?;
                            mux_closed = true;
                            to_mux.clear();
                        }
                    }
                    self.connections[idx].state = ConnState::Ws(Box::new(WsBridge {
                        stream_id,
                        ws,
                        upgrade_response: response,
                        upgrade_pos: 0,
                        to_mux,
                        to_mux_pos: 0,
                        remote_eof: false,
                        mux_reset: false,
                        mux_closed,
                        write_deadline: Some(now + self.config.ws_write_timeout),
                    }));
                    return self.write_ws(idx, now);
                }
            }
        }
        if !reading && rev.intersects(PollFlags::OUT | PollFlags::HUP | PollFlags::ERR) {
            return self.write_http_response(idx);
        }
        Ok(true)
    }

    fn write_http_response(&mut self, idx: usize) -> Result<bool, WebError> {
        let conn = &mut self.connections[idx];
        let ConnState::Http(http) = &mut conn.state else {
            return Ok(false);
        };
        loop {
            let chunk = http.server.poll_output(self.assets);
            if chunk.is_empty() {
                return Ok(false);
            }
            match conn.stream.write(chunk) {
                Ok(0) => return Ok(false),
                Ok(n) => http.server.consume_output(n, self.assets),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(true),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return Ok(false),
            }
        }
    }

    fn advance_ws(
        &mut self,
        idx: usize,
        rev: PollFlags,
        buf: &mut [u8],
        now: Instant,
    ) -> Result<bool, WebError> {
        if rev.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
            let wants_read = match &self.connections[idx].state {
                ConnState::Ws(ws) => ws.wants_read(&self.mux, self.mux_stream.is_some()),
                ConnState::Http(_) => false,
            };
            if wants_read {
                let read_result = loop {
                    match self.connections[idx].stream.read(buf) {
                        Ok(n) => break Some(n),
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => break None,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                        Err(_) => return Ok(false),
                    }
                };
                if let Some(n) = read_result {
                    if n == 0 {
                        return Ok(false);
                    }
                    let (ev, stream_id) = {
                        let ConnState::Ws(ws) = &mut self.connections[idx].state else {
                            return Ok(false);
                        };
                        let ev = ws.ws.push_input(&buf[..n], &mut ws.to_mux);
                        (ev, ws.stream_id)
                    };
                    if matches!(ev, WsInputEvent::PeerClosed { .. } | WsInputEvent::Error(_)) {
                        let should_close = match &mut self.connections[idx].state {
                            ConnState::Ws(ws) => {
                                ws.to_mux.clear();
                                ws.to_mux_pos = 0;
                                if ws.mux_closed {
                                    false
                                } else {
                                    ws.mux_closed = true;
                                    true
                                }
                            }
                            ConnState::Http(_) => false,
                        };
                        if should_close && self.mux_stream.is_some() {
                            self.close_mux_stream(stream_id, CloseReason::Reset)?;
                        }
                    }
                }
            } else if rev.intersects(PollFlags::ERR | PollFlags::HUP) {
                return Ok(false);
            }
        }
        self.write_ws(idx, now)
    }

    fn write_ws(&mut self, idx: usize, now: Instant) -> Result<bool, WebError> {
        loop {
            let conn = &mut self.connections[idx];
            let ConnState::Ws(ws) = &mut conn.state else {
                return Ok(false);
            };
            if ws.upgrade_pos < ws.upgrade_response.len() {
                match conn.stream.write(&ws.upgrade_response[ws.upgrade_pos..]) {
                    Ok(0) => return Ok(false),
                    Ok(n) => {
                        ws.upgrade_pos += n;
                        ws.write_deadline = None;
                        continue;
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        ws.write_deadline
                            .get_or_insert(now + self.config.ws_write_timeout);
                        return Ok(true);
                    }
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => return Ok(false),
                }
            }
            if ws.mux_reset {
                return Ok(false);
            }
            let stream_id = ws.stream_id;
            let remote_eof = ws.remote_eof;
            let payload_total = self.mux.recv_len(stream_id);
            let Some(chunk) = ws.ws.poll_tx(payload_total, remote_eof) else {
                ws.write_deadline = None;
                if ws.ws.is_tx_done() {
                    let echo_eof = !ws.mux_closed && remote_eof;
                    if echo_eof {
                        ws.mux_closed = true;
                        if self.mux_stream.is_some() {
                            self.close_mux_stream(stream_id, CloseReason::Eof)?;
                        }
                    }
                    return Ok(false);
                }
                return Ok(true);
            };
            match chunk {
                WsTxChunk::Control(bytes) => match conn.stream.write(bytes) {
                    Ok(0) => return Ok(false),
                    Ok(n) => {
                        ws.ws.advance_tx(n);
                        ws.write_deadline = None;
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        ws.write_deadline
                            .get_or_insert(now + self.config.ws_write_timeout);
                        return Ok(true);
                    }
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                    Err(_) => return Ok(false),
                },
                WsTxChunk::Payload(limit) => {
                    let peek = self.mux.peek_recv(stream_id);
                    let to_write = &peek[..peek.len().min(limit)];
                    if to_write.is_empty() {
                        return Ok(true);
                    }
                    match conn.stream.write(to_write) {
                        Ok(0) => return Ok(false),
                        Ok(n) => {
                            ws.ws.advance_tx(n);
                            ws.write_deadline = None;
                            self.metrics
                                .add(WEB_WS_BYTES.at(WebDirection::Out), n as u64);
                            if let Err(err) = self.mux.consume_recv(stream_id, n)
                                && self.mux.is_failed()
                            {
                                self.close_all_connections();
                                return Err(WebError::Mux(err));
                            }
                        }
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                            ws.write_deadline
                                .get_or_insert(now + self.config.ws_write_timeout);
                            return Ok(true);
                        }
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                        Err(_) => return Ok(false),
                    }
                }
            }
        }
    }

    fn flush_ws_to_mux(&mut self) -> Result<(), WebError> {
        if self.mux_stream.is_none() || self.connections.is_empty() {
            return Ok(());
        }
        let len = self.connections.len();
        for offset in 0..len {
            if !self.mux.can_send_data() {
                break;
            }
            let idx = (self.rr_cursor + offset) % len;
            let ConnState::Ws(ws) = &mut self.connections[idx].state else {
                continue;
            };
            if ws.mux_closed || ws.remote_eof || ws.to_mux_pending().is_empty() {
                continue;
            }
            let stream_id = ws.stream_id;
            match self.mux.send_data(stream_id, ws.to_mux_pending()) {
                Ok(0) => {}
                Ok(n) => {
                    self.metrics
                        .add(WEB_WS_BYTES.at(WebDirection::In), n as u64);
                    ws.advance_to_mux(n);
                }
                Err(err) => {
                    if self.mux.is_failed() {
                        self.close_all_connections();
                        return Err(WebError::Mux(err));
                    }
                    ws.to_mux.clear();
                    ws.to_mux_pos = 0;
                    ws.mux_closed = true;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::num::NonZeroUsize;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::thread;
    use std::time::Duration;

    use taipe_core::clock::SystemClock;
    use taipe_ipc::IncarnationId;
    use taipe_metrics::{MemoryMetrics, MetricsRead};
    use taipe_web::{CloseReason, Mux, MuxConfig, MuxEnd};
    use tempfile::TempDir;

    use super::*;
    use crate::control::Control;
    use crate::testing::{Relay, Told};

    const INCARNATION: IncarnationId = IncarnationId([0x55; 32]);

    fn flush_front_mux(mux: &mut Mux, sock: &mut UnixStream) {
        while mux.outbound_len() > 0 {
            let n = sock.write(mux.outbound_slice()).unwrap();
            assert!(n > 0);
            mux.consume_outbound(n);
        }
    }

    #[test]
    fn web_driver_sets_serving_only_after_mux_hello_and_serves_http_and_ws() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, told) = Relay::new();
        let metrics = std::sync::Arc::new(MemoryMetrics::new());
        let metrics_thread = std::sync::Arc::clone(&metrics);
        let assets = taipe_web_assets::bundle();

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(8).unwrap(), Vec::new()),
                ctrl_web,
                &SystemClock,
                &*metrics_thread,
                &heartbeat,
                Duration::from_secs(60),
            )
        });

        thread::sleep(Duration::from_millis(50));
        let initial: Vec<_> = told.try_iter().collect();
        assert!(
            !initial.contains(&Told::Serving),
            "web announced serving before mux hello: {initial:?}"
        );

        let mut front = Mux::new(
            MuxEnd::QueryFront,
            INCARNATION.0,
            MuxConfig::for_max_streams(8).unwrap(),
        )
        .unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        let mut buf = [0u8; 4096];
        while !front.is_greeted() {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            let mut events = Vec::new();
            front.push_input(&buf[..n], &mut events).unwrap();
        }

        let mut saw_serving = false;
        for _ in 0..50 {
            match told.recv_timeout(Duration::from_millis(100)) {
                Ok(Told::Serving) => {
                    saw_serving = true;
                    break;
                }
                Ok(Told::Beat) => {}
                Err(_) => break,
            }
        }
        assert!(saw_serving, "web did not announce serving after hello");

        let mut client = UnixStream::connect(&sock_path).unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\n\r\n")
            .unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).unwrap();
        let head_end = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let head = std::str::from_utf8(&resp[..head_end]).unwrap();
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains("Content-Encoding: zstd\r\n"), "{head}");
        assert!(head.contains("Content-Security-Policy:"), "{head}");

        let mut bad_ws = UnixStream::connect(&sock_path).unwrap();
        bad_ws
            .write_all(
                b"GET /ws HTTP/1.1\r\n\
                  Host: taipe.example\r\n\
                  Upgrade: websocket\r\n\
                  Connection: Upgrade\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\
                  Origin: https://evil.example\r\n\r\n",
            )
            .unwrap();
        let mut bad_resp = Vec::new();
        bad_ws.read_to_end(&mut bad_resp).unwrap();
        assert!(bad_resp.starts_with(b"HTTP/1.1 403 Forbidden\r\n"));

        Control::Stop.send(&ctrl_starter).unwrap();
        front_mux.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(front_mux.read(&mut buf).unwrap(), 0);
        handle.join().unwrap().unwrap();

        assert_eq!(
            metrics.counter(WEB_HTTP_REQUESTS.at(WebStatusClass::Success)),
            1
        );
        assert_eq!(
            metrics.counter(WEB_HTTP_REQUESTS.at(WebStatusClass::ClientError)),
            1
        );
        assert_eq!(metrics.counter(WEB_ORIGIN_REJECTIONS), 1);
        assert_eq!(metrics.gauge(WEB_WS_CONNECTIONS), 0);
    }

    #[test]
    fn web_driver_post_eof_flushes_remote_eof_ws_after_closing_mux_fd() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, _told) = Relay::new();
        let metrics = MemoryMetrics::new();
        let assets = taipe_web_assets::bundle();

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(4).unwrap(), Vec::new()),
                ctrl_web,
                &SystemClock,
                &metrics,
                &heartbeat,
                Duration::from_secs(60),
            )
        });

        let mut front = Mux::new(
            MuxEnd::QueryFront,
            INCARNATION.0,
            MuxConfig::for_max_streams(4).unwrap(),
        )
        .unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        let mut buf = [0u8; 4096];
        while !front.is_greeted() {
            let n = front_mux.read(&mut buf).unwrap();
            let mut events = Vec::new();
            front.push_input(&buf[..n], &mut events).unwrap();
        }

        let mut ws_client = UnixStream::connect(&sock_path).unwrap();
        ws_client
            .write_all(
                b"GET /ws HTTP/1.1\r\n\
                  Host: taipe.example\r\n\
                  Upgrade: websocket\r\n\
                  Connection: Upgrade\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\
                  Origin: https://taipe.example\r\n\r\n",
            )
            .unwrap();
        let mut stream_id = None;
        while stream_id.is_none() {
            let n = front_mux.read(&mut buf).unwrap();
            let mut events = Vec::new();
            front.push_input(&buf[..n], &mut events).unwrap();
            stream_id = front.accept_stream();
        }
        let sid = stream_id.unwrap();

        Control::Stop.send(&ctrl_starter).unwrap();
        assert_eq!(front.send_data(sid, b"shutdown-payload").unwrap(), 16);
        front.close_stream(sid, CloseReason::Eof).unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        front_mux.shutdown(std::net::Shutdown::Write).unwrap();

        front_mux
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        while front_mux.read(&mut buf).unwrap() != 0 {}

        let mut ws_bytes = Vec::new();
        ws_client.read_to_end(&mut ws_bytes).unwrap();
        let head_end = ws_bytes.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        assert!(ws_bytes[..head_end].starts_with(b"HTTP/1.1 101 Switching Protocols\r\n"));
        let frames = &ws_bytes[head_end + 4..];
        let mut expected = vec![0x82, 16];
        expected.extend_from_slice(b"shutdown-payload");
        expected.extend_from_slice(&[0x88, 0x02, 0x03, 0xe8]);
        assert_eq!(frames, expected.as_slice());

        handle.join().unwrap().unwrap();
    }

    struct CountingHeartbeat {
        beats: std::sync::Arc<std::sync::atomic::AtomicU64>,
        serving: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl taipe_core::Beat for CountingHeartbeat {
        fn beat(&self) {
            self.beats
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl ProcessHeartbeat for CountingHeartbeat {
        fn serving(&self) {
            self.serving
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn ws_upgrade_request() -> &'static [u8] {
        b"GET /ws HTTP/1.1\r\n\
          Host: taipe.example\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Version: 13\r\n\
          Origin: https://taipe.example\r\n\r\n"
    }

    fn masked_ws_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
        let mask = [0x12u8, 0x34, 0x56, 0x78];
        let mut frame = Vec::with_capacity(14 + payload.len());
        frame.push(0x80 | (opcode & 0x0f));
        if payload.len() <= 125 {
            frame.push(0x80 | u8::try_from(payload.len()).unwrap());
        } else {
            frame.push(0x80 | 0x7e);
            frame.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        for (i, &b) in payload.iter().enumerate() {
            frame.push(b ^ mask[i & 3]);
        }
        frame
    }

    fn greet_front(max_streams: usize, front_mux: &mut UnixStream) -> Mux {
        let mut front = Mux::new(
            MuxEnd::QueryFront,
            INCARNATION.0,
            MuxConfig::for_max_streams(max_streams).unwrap(),
        )
        .unwrap();
        flush_front_mux(&mut front, front_mux);
        let mut buf = [0u8; 4096];
        let mut events = Vec::new();
        while !front.is_greeted() {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            front.push_input(&buf[..n], &mut events).unwrap();
        }
        front
    }

    fn accept_front_stream(front: &mut Mux, front_mux: &mut UnixStream) -> u64 {
        let mut buf = [0u8; 4096];
        let mut events = Vec::new();
        loop {
            if let Some(id) = front.accept_stream() {
                return id;
            }
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            front.push_input(&buf[..n], &mut events).unwrap();
        }
    }

    fn read_http_head(stream: &mut UnixStream) -> Vec<u8> {
        let mut raw = Vec::new();
        let mut buf = [0u8; 1024];
        loop {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            raw.extend_from_slice(&buf[..n]);
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                return raw;
            }
        }
    }

    #[test]
    fn web_driver_does_not_busy_spin_while_stopping() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let beats = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let serving = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hb = CountingHeartbeat {
            beats: std::sync::Arc::clone(&beats),
            serving: std::sync::Arc::clone(&serving),
        };
        let metrics = MemoryMetrics::new();
        let assets = taipe_web_assets::bundle();

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(4).unwrap(), Vec::new()),
                ctrl_web,
                &SystemClock,
                &metrics,
                &hb,
                Duration::from_secs(60),
            )
        });

        let _front = greet_front(4, &mut front_mux);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !serving.load(std::sync::atomic::Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "web did not announce serving before stop"
            );
            thread::sleep(Duration::from_millis(5));
        }

        Control::Stop.send(&ctrl_starter).unwrap();
        thread::sleep(Duration::from_millis(20));
        let before = beats.load(std::sync::atomic::Ordering::Relaxed);
        thread::sleep(Duration::from_millis(120));
        let after = beats.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            after - before < 10,
            "web busy-spun while stopping: {} extra poll turns in 120 ms",
            after - before
        );

        front_mux.shutdown(std::net::Shutdown::Write).unwrap();
        let mut buf = [0u8; 64];
        while front_mux.read(&mut buf).unwrap() != 0 {}
        handle.join().unwrap().unwrap();
    }

    #[test]
    fn web_driver_drops_backpressured_ws_on_peer_hup_without_spinning() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, _told) = Relay::new();
        let metrics = std::sync::Arc::new(MemoryMetrics::new());
        let metrics_t = std::sync::Arc::clone(&metrics);
        let assets = taipe_web_assets::bundle();

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(4).unwrap(), Vec::new()),
                ctrl_web,
                &SystemClock,
                &*metrics_t,
                &heartbeat,
                Duration::from_secs(60),
            )
        });

        let mut front = greet_front(4, &mut front_mux);
        let mut ws = UnixStream::connect(&sock_path).unwrap();
        ws.write_all(ws_upgrade_request()).unwrap();
        let sid = accept_front_stream(&mut front, &mut front_mux);
        let _ = read_http_head(&mut ws);

        let full_window = vec![0xAAu8; Mux::DEFAULT_INITIAL_WINDOW as usize];
        for chunk in full_window.chunks(16_384) {
            ws.write_all(&masked_ws_frame(0x2, chunk)).unwrap();
        }
        let mut buf = vec![0u8; 32 << 10];
        let mut events = Vec::new();
        front_mux
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        while front.recv_len(sid) < Mux::DEFAULT_INITIAL_WINDOW as usize {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            front.push_input(&buf[..n], &mut events).unwrap();
        }

        drop(ws);

        let mut saw_reset = false;
        while !saw_reset {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            events.clear();
            front.push_input(&buf[..n], &mut events).unwrap();
            if events.contains(&MuxEvent::StreamReset(sid)) {
                saw_reset = true;
            }
        }
        flush_front_mux(&mut front, &mut front_mux);
        assert_eq!(metrics.gauge(WEB_WS_CONNECTIONS), 0);

        Control::Stop.send(&ctrl_starter).unwrap();
        front_mux.shutdown(std::net::Shutdown::Write).unwrap();
        while front_mux.read(&mut buf).unwrap() != 0 {}
        handle.join().unwrap().unwrap();
    }

    fn step_driver_until(driver: &mut WebDriver<'_>, mut done: impl FnMut(&WebDriver<'_>) -> bool) {
        let mut mux_buf = vec![0u8; WebDriver::MUX_READ_SCRATCH];
        let mut conn_buf = vec![0u8; WebDriver::READ_SCRATCH];
        let mut mux_events = Vec::new();
        while !done(driver) {
            if driver
                .step(&mut mux_buf, &mut mux_events, &mut conn_buf)
                .unwrap()
            {
                break;
            }
        }
    }

    #[test]
    fn web_driver_stop_drops_idle_http_without_corrupting_following_ws() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, _told) = Relay::new();
        let metrics = MemoryMetrics::new();
        let assets = taipe_web_assets::bundle();

        let mut driver = WebDriver::new(
            &listener,
            web_mux,
            &assets,
            INCARNATION,
            WebConfig::new(NonZeroUsize::new(4).unwrap(), Vec::new()),
            ctrl_web.as_fd(),
            &SystemClock,
            &metrics,
            &heartbeat,
            Duration::from_millis(10),
        )
        .unwrap();

        let mut front = Mux::new(
            MuxEnd::QueryFront,
            INCARNATION.0,
            MuxConfig::for_max_streams(4).unwrap(),
        )
        .unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        step_driver_until(&mut driver, |d| d.served_announced);
        let mut fbuf = vec![0u8; 32 << 10];
        let mut fevents = Vec::new();
        while !front.is_greeted() {
            let n = front_mux.read(&mut fbuf).unwrap();
            assert!(n > 0);
            front.push_input(&fbuf[..n], &mut fevents).unwrap();
        }

        let mut idle_http = UnixStream::connect(&sock_path).unwrap();
        idle_http.write_all(b"GET / HTTP/1.1\r\n").unwrap();
        step_driver_until(&mut driver, |d| !d.connections.is_empty());

        let mut active_ws = UnixStream::connect(&sock_path).unwrap();
        active_ws.write_all(ws_upgrade_request()).unwrap();
        step_driver_until(&mut driver, |d| d.active_ws >= 1);
        let sid = accept_front_stream(&mut front, &mut front_mux);
        let head = read_http_head(&mut active_ws);
        assert!(head.starts_with(b"HTTP/1.1 101 Switching Protocols\r\n"));

        let full_window = vec![0xBBu8; Mux::DEFAULT_INITIAL_WINDOW as usize];
        for chunk in full_window.chunks(16_384) {
            active_ws.write_all(&masked_ws_frame(0x2, chunk)).unwrap();
        }
        step_driver_until(&mut driver, |d| d.mux.stream_send_credit(sid) == 0);
        assert_eq!(driver.connections.len(), 2);
        assert!(!driver.connections[0].is_ws());
        assert!(driver.connections[1].is_ws());

        Control::Stop.send(&ctrl_starter).unwrap();
        drop(idle_http);
        let mut mux_buf = vec![0u8; WebDriver::MUX_READ_SCRATCH];
        let mut conn_buf = vec![0u8; WebDriver::READ_SCRATCH];
        let mut mux_events = Vec::new();
        assert!(
            !driver
                .step(&mut mux_buf, &mut mux_events, &mut conn_buf)
                .unwrap()
        );
        assert_eq!(driver.connections.len(), 1);
        assert!(driver.connections[0].is_ws());

        assert_eq!(front.send_data(sid, b"kept-alive").unwrap(), 10);
        front.close_stream(sid, CloseReason::Eof).unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        front_mux.shutdown(std::net::Shutdown::Write).unwrap();

        step_driver_until(&mut driver, |_| false);

        let mut ws_tail = Vec::new();
        active_ws.read_to_end(&mut ws_tail).unwrap();
        let mut expected = vec![0x82, 10];
        expected.extend_from_slice(b"kept-alive");
        expected.extend_from_slice(&[0x88, 0x02, 0x03, 0xe8]);
        assert_eq!(ws_tail, expected);
    }

    #[test]
    fn web_driver_expires_partial_http_stalled_ws_and_post_eof_flush() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, _told) = Relay::new();
        let metrics = std::sync::Arc::new(MemoryMetrics::new());
        let metrics_t = std::sync::Arc::clone(&metrics);
        let assets = taipe_web_assets::bundle();

        let mut cfg = WebConfig::new(NonZeroUsize::new(4).unwrap(), Vec::new());
        cfg.http_read_timeout = Duration::from_millis(60);
        cfg.ws_write_timeout = Duration::from_millis(80);
        cfg.post_eof_flush_timeout = Duration::from_millis(80);

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                cfg,
                ctrl_web,
                &SystemClock,
                &*metrics_t,
                &heartbeat,
                Duration::from_secs(60),
            )
        });

        let mut front = greet_front(4, &mut front_mux);

        let mut partial_http = UnixStream::connect(&sock_path).unwrap();
        partial_http.write_all(b"GET / HTTP/1.1\r\n").unwrap();
        partial_http
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut sink = [0u8; 64];
        assert_eq!(partial_http.read(&mut sink).unwrap(), 0);

        let mut stalled_ws = UnixStream::connect(&sock_path).unwrap();
        stalled_ws.write_all(ws_upgrade_request()).unwrap();
        let sid1 = accept_front_stream(&mut front, &mut front_mux);
        rustix::net::sockopt::set_socket_recv_buffer_size(&stalled_ws, 4096).unwrap();

        let big = vec![0x55u8; 65_536];
        let mut sent = 0;
        let mut buf = vec![0u8; 32 << 10];
        let mut events = Vec::new();
        front_mux
            .set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        let mut saw_reset = false;
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !saw_reset && std::time::Instant::now() < deadline {
            while sent < big.len() && front.stream_send_credit(sid1) > 0 && front.can_send_data() {
                let n = front.send_data(sid1, &big[sent..]).unwrap();
                if n == 0 {
                    break;
                }
                sent += n;
            }
            flush_front_mux(&mut front, &mut front_mux);
            match front_mux.read(&mut buf) {
                Ok(n) if n > 0 => {
                    events.clear();
                    front.push_input(&buf[..n], &mut events).unwrap();
                    if events.contains(&MuxEvent::StreamReset(sid1)) {
                        saw_reset = true;
                    }
                    flush_front_mux(&mut front, &mut front_mux);
                }
                _ => {}
            }
        }
        assert!(saw_reset, "stalled WS writer did not time out and reset");
        drop(stalled_ws);
        assert_eq!(metrics.gauge(WEB_WS_CONNECTIONS), 0);

        let mut eof_stalled = UnixStream::connect(&sock_path).unwrap();
        eof_stalled.write_all(ws_upgrade_request()).unwrap();
        let sid2 = accept_front_stream(&mut front, &mut front_mux);
        rustix::net::sockopt::set_socket_recv_buffer_size(&eof_stalled, 4096).unwrap();
        let mut s2 = 0;
        while s2 < big.len() && front.stream_send_credit(sid2) > 0 {
            s2 += front.send_data(sid2, &big[s2..]).unwrap();
        }
        front.close_stream(sid2, CloseReason::Eof).unwrap();
        flush_front_mux(&mut front, &mut front_mux);

        let started = std::time::Instant::now();
        Control::Stop.send(&ctrl_starter).unwrap();
        front_mux.shutdown(std::net::Shutdown::Write).unwrap();
        front_mux
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        while front_mux.read(&mut buf).unwrap() != 0 {}
        handle.join().unwrap().unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(metrics.gauge(WEB_WS_CONNECTIONS), 0);
        drop(eof_stalled);
    }

    #[test]
    fn web_driver_handles_ws_text_stream_reset_503_and_mux_errors() {
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (_ctrl_starter, ctrl_web) = UnixStream::pair().unwrap();
        let (heartbeat, _told) = Relay::new();
        let metrics = std::sync::Arc::new(MemoryMetrics::new());
        let metrics_t = std::sync::Arc::clone(&metrics);
        let assets = taipe_web_assets::bundle();

        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(2).unwrap(), Vec::new()),
                ctrl_web,
                &SystemClock,
                &*metrics_t,
                &heartbeat,
                Duration::from_secs(60),
            )
        });

        let mut front = greet_front(2, &mut front_mux);
        front_mux
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();

        let mut text_ws = UnixStream::connect(&sock_path).unwrap();
        text_ws.write_all(ws_upgrade_request()).unwrap();
        let sid1 = accept_front_stream(&mut front, &mut front_mux);
        let _ = read_http_head(&mut text_ws);
        let mut bad_frames = masked_ws_frame(0x2, b"discard-me");
        bad_frames.extend_from_slice(&masked_ws_frame(0x1, b"text-forbidden"));
        text_ws.write_all(&bad_frames).unwrap();
        let mut buf = [0u8; 4096];
        let mut events = Vec::new();
        while !events.contains(&MuxEvent::StreamReset(sid1)) {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            events.clear();
            front.push_input(&buf[..n], &mut events).unwrap();
        }
        flush_front_mux(&mut front, &mut front_mux);
        let mut text_resp = Vec::new();
        text_ws.read_to_end(&mut text_resp).unwrap();
        assert_eq!(text_resp, &[0x88, 0x02, 0x03, 0xeb]);
        assert_eq!(metrics.counter(WEB_WS_BYTES.at(WebDirection::In)), 0);

        let mut reset_ws = UnixStream::connect(&sock_path).unwrap();
        reset_ws.write_all(ws_upgrade_request()).unwrap();
        let sid2 = accept_front_stream(&mut front, &mut front_mux);
        let _ = read_http_head(&mut reset_ws);
        front.close_stream(sid2, CloseReason::Reset).unwrap();
        flush_front_mux(&mut front, &mut front_mux);
        let mut eof_tail = Vec::new();
        reset_ws.read_to_end(&mut eof_tail).unwrap();
        assert_eq!(eof_tail, [] as [u8; 0]);

        let mut held_a = UnixStream::connect(&sock_path).unwrap();
        held_a.write_all(ws_upgrade_request()).unwrap();
        let _sid_a = accept_front_stream(&mut front, &mut front_mux);
        let _ = read_http_head(&mut held_a);

        let mut held_b = UnixStream::connect(&sock_path).unwrap();
        held_b.write_all(ws_upgrade_request()).unwrap();
        let _sid_b = accept_front_stream(&mut front, &mut front_mux);
        let _ = read_http_head(&mut held_b);
        drop(held_b);
        let mut saw_b_reset = false;
        while !saw_b_reset {
            let n = front_mux.read(&mut buf).unwrap();
            assert!(n > 0);
            events.clear();
            front.push_input(&buf[..n], &mut events).unwrap();
            saw_b_reset = events.iter().any(|e| matches!(e, MuxEvent::StreamReset(_)));
        }

        let mut capped_ws = UnixStream::connect(&sock_path).unwrap();
        capped_ws.write_all(ws_upgrade_request()).unwrap();
        let mut resp_503 = Vec::new();
        capped_ws.read_to_end(&mut resp_503).unwrap();
        assert!(
            resp_503.starts_with(b"HTTP/1.1 503 Service Unavailable\r\n"),
            "{}",
            String::from_utf8_lossy(&resp_503)
        );
        flush_front_mux(&mut front, &mut front_mux);

        drop(front_mux);
        let err = handle.join().unwrap().unwrap_err();
        assert!(matches!(err, WebError::MuxClosed), "{err}");
        assert_eq!(metrics.gauge(WEB_WS_CONNECTIONS), 0);
        drop(held_a);
    }

    #[test]
    fn web_driver_returns_error_on_mux_protocol_violation() {
        let dir = TempDir::new().unwrap();
        let sock = dir.path().join("web.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let (web_mux, mut front_mux) = UnixStream::pair().unwrap();
        let (_ctrl_s, ctrl_w) = UnixStream::pair().unwrap();
        let (hb, _t) = Relay::new();
        let metrics = MemoryMetrics::new();
        let assets = taipe_web_assets::bundle();
        let handle = thread::spawn(move || {
            serve_web(
                &listener,
                web_mux,
                &assets,
                INCARNATION,
                WebConfig::new(NonZeroUsize::new(2).unwrap(), Vec::new()),
                ctrl_w,
                &SystemClock,
                &metrics,
                &hb,
                Duration::from_secs(60),
            )
        });
        let _front = greet_front(2, &mut front_mux);
        front_mux.write_all(&[99u8; Mux::HEADER_LEN]).unwrap();
        let err = handle.join().unwrap().unwrap_err();
        assert!(matches!(err, WebError::Mux(MuxError::InvalidKind)), "{err}");
    }
}
