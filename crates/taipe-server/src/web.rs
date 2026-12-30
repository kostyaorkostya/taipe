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
/// signals shutdown and active WebSocket streams finish draining, or until the
/// `web-bridge` channel fails.
#[allow(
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

    #[allow(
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
            let now = self.clock.now();
            self.expire_connections(now)?;
            self.flush_ws_to_mux(now)?;
            self.flush_mux_outbound()?;

            if let Some(deadline) = self.post_eof_deadline
                && (self.connections.is_empty() || now >= deadline)
            {
                self.close_all_connections();
                return Ok(());
            }

            if self.mux.is_greeted() && !self.served_announced {
                self.served_announced = true;
                self.beating.serve();
            }

            let timeout = self.next_timeout(now);
            self.beating.beat();

            let accepting = self.should_accept(now);
            let mux_present = self.mux_stream.is_some();
            let mux_wants_write = mux_present && self.mux.outbound_len() > 0;

            let (stopped, mux_ready, accept_ready, conn_revents) = {
                let mut polled = Vec::with_capacity(
                    1 + usize::from(mux_present) + usize::from(accepting) + self.connections.len(),
                );
                polled.push(PollFd::new(&self.stop, PollFlags::IN));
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
                match poll(&mut polled, timeout.as_ref()) {
                    Ok(_) => {}
                    Err(rustix::io::Errno::INTR) => continue,
                    Err(err) => return Err(WebError::Io(err.into())),
                }
                let mut idx = 0;
                let stopped = !polled[idx].revents().is_empty();
                idx += 1;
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
                let conn_revents: Vec<PollFlags> =
                    polled[idx..].iter().map(PollFd::revents).collect();
                (stopped, mux_ready, accept_ready, conn_revents)
            };

            let now = self.clock.now();
            if stopped && !self.stopping {
                self.begin_stop();
                if !self.mux.is_greeted() {
                    self.close_all_connections();
                    return Ok(());
                }
            }

            if let Some(rev) = mux_ready {
                if rev.contains(PollFlags::OUT) {
                    self.flush_mux_outbound()?;
                }
                if rev.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
                    self.read_mux(&mut mux_buf, &mut mux_events, now)?;
                }
            }

            if accept_ready && !self.stopping {
                self.accept_ready(now);
            }

            self.advance_connections(&conn_revents, &mut conn_buf, now)?;
            self.flush_ws_to_mux(now)?;
            self.flush_mux_outbound()?;
        }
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
                        if !to_mux.is_empty() {
                            self.metrics
                                .add(WEB_WS_BYTES.at(WebDirection::In), to_mux.len() as u64);
                        }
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
                let n = loop {
                    match self.connections[idx].stream.read(buf) {
                        Ok(n) => break n,
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => break usize::MAX,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                        Err(_) => return Ok(false),
                    }
                };
                if n == 0 {
                    return Ok(false);
                }
                if n != usize::MAX {
                    let (ev, stream_id, added) = {
                        let ConnState::Ws(ws) = &mut self.connections[idx].state else {
                            return Ok(false);
                        };
                        let before = ws.to_mux.len();
                        let ev = ws.ws.push_input(&buf[..n], &mut ws.to_mux);
                        let added = ws.to_mux.len().saturating_sub(before);
                        (ev, ws.stream_id, added)
                    };
                    if added > 0 {
                        self.metrics
                            .add(WEB_WS_BYTES.at(WebDirection::In), added as u64);
                    }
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
            } else if rev.intersects(PollFlags::ERR) {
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

    fn flush_ws_to_mux(&mut self, _now: Instant) -> Result<(), WebError> {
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
                Ok(n) => ws.advance_to_mux(n),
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
}
