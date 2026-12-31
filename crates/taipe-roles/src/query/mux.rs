//! `compio` driver for the `web-bridge` stream-multiplexing channel on
//! `query-front`, and the unified [`QueryListener`] combining TCP and mux
//! connections under one handshake cap and key-holder queue.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::buf::{BufResult, IoBuf, IoBufMut};
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio::runtime::{CancelToken, JoinHandle};
use futures_util::future::{Either, join, select, try_join};
use local_event::Event;
use taipe_ipc::IncarnationId;
use taipe_web::{CloseReason, Mux, MuxConfig, MuxConfigError, MuxEnd, MuxError, MuxEvent};
use tracing::warn;

use crate::front::{Listener, Source};

/// Failure starting or driving the `web-bridge` mux channel.
#[derive(Debug, thiserror::Error)]
pub enum MuxDriverError {
    #[error(transparent)]
    Config(#[from] MuxConfigError),
    #[error("web-bridge protocol error: {0}")]
    Mux(#[from] MuxError),
    #[error("web-bridge write stalled past write timeout")]
    WriteTimeout,
    #[error("web-bridge peer closed the channel")]
    Closed,
    #[error("web-bridge I/O error: {0}")]
    Io(#[from] io::Error),
}

struct StreamWakers {
    readable: Event,
    writable: Event,
    remote_eof: Cell<bool>,
    reset: Cell<bool>,
    outbound_queued: Cell<bool>,
}

impl StreamWakers {
    fn new(remote_eof: bool) -> Self {
        Self {
            readable: Event::new(),
            writable: Event::new(),
            remote_eof: Cell::new(remote_eof),
            reset: Cell::new(false),
            outbound_queued: Cell::new(false),
        }
    }
}

struct Shared {
    mux: RefCell<Mux>,
    wakers: RefCell<HashMap<u64, Rc<StreamWakers>>>,
    outbound_waiters: RefCell<VecDeque<Rc<StreamWakers>>>,
    accept_event: Event,
    wake_writer: Event,
    shutting_down: Cell<bool>,
    dead: Cell<bool>,
    error: RefCell<Option<String>>,
    cancel_tasks: CancelToken,
}

impl Shared {
    fn fail(&self, error: &MuxDriverError) {
        if self.dead.replace(true) {
            return;
        }
        *self.error.borrow_mut() = Some(error.to_string());
        self.cancel_tasks.clone().cancel();
        self.accept_event.notify_all();
        self.wake_writer.notify_all();
        for wakers in self.wakers.borrow().values() {
            wakers.readable.notify_all();
            wakers.writable.notify_all();
        }
        let waiters: Vec<_> = self.outbound_waiters.borrow_mut().drain(..).collect();
        for wakers in waiters {
            wakers.outbound_queued.set(false);
            wakers.writable.notify_all();
        }
    }

    fn error_message(&self) -> Option<String> {
        self.error.borrow().clone()
    }

    fn wake_outbound_waiters(&self) {
        while self.mux.borrow().can_send_data() {
            let Some(wakers) = self.outbound_waiters.borrow_mut().pop_front() else {
                break;
            };
            wakers.outbound_queued.set(false);
            wakers.writable.notify_all();
        }
    }

    fn close_stream(&self, id: u64, reason: CloseReason) {
        if self.dead.get() {
            return;
        }
        let (result, has_output, failed) = {
            let mut mux = self.mux.borrow_mut();
            let result = mux.close_stream(id, reason);
            (result, mux.outbound_len() > 0, mux.is_failed())
        };
        if has_output {
            self.wake_writer.notify_all();
        }
        if let Err(err) = result
            && failed
        {
            self.fail(&MuxDriverError::Mux(err));
        }
    }

    fn dispatch_events(&self, events: &[MuxEvent]) {
        for &event in events {
            match event {
                MuxEvent::Greeted => {}
                MuxEvent::StreamOpened(_) => self.accept_event.notify_all(),
                MuxEvent::StreamData(id) => {
                    if let Some(wakers) = self.wakers.borrow().get(&id) {
                        wakers.readable.notify_all();
                    }
                }
                MuxEvent::StreamWindow(id) => {
                    if let Some(wakers) = self.wakers.borrow().get(&id) {
                        wakers.writable.notify_all();
                    }
                }
                MuxEvent::StreamEof(id) => {
                    if let Some(wakers) = self.wakers.borrow().get(&id) {
                        wakers.remote_eof.set(true);
                        wakers.readable.notify_all();
                        wakers.writable.notify_all();
                    }
                }
                MuxEvent::StreamReset(id) => {
                    if let Some(wakers) = self.wakers.borrow().get(&id) {
                        wakers.reset.set(true);
                        wakers.readable.notify_all();
                        wakers.writable.notify_all();
                    }
                }
            }
        }
    }
}

/// Entry point for connecting and driving `query-front`'s end of the
/// starter-created `web-bridge` socketpair.
pub struct MuxDriver;

impl MuxDriver {
    const READ_CHUNK: usize = 32 << 10;
    const WRITE_CHUNK: usize = 64 << 10;

    /// Post-drain budget for flushing outbound mux frames, half-closing the
    /// write side, and draining peer reads until EOF (inside starter's 10 s
    /// stop margin).
    pub const POST_DRAIN_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(4);

    /// Exchanges the `web-bridge` channel hello concurrently on `stream` and
    /// spawns independent reader and writer tasks on the current `compio`
    /// runtime.
    pub async fn connect<S>(
        stream: S,
        incarnation: IncarnationId,
        config: MuxConfig,
        write_timeout: Duration,
    ) -> Result<(MuxListener, MuxShutdown), MuxDriverError>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        let mut mux = Mux::new(MuxEnd::QueryFront, incarnation.0, config)?;
        let (mut reader, mut writer) = stream.split();
        let hello = Self::drain_outbound(&mut mux, Mux::HELLO_FRAME_LEN);
        let mut initial_events = Vec::new();
        let send_hello = async {
            let BufResult(written, _) = writer.write_all(hello).await;
            written.map_err(MuxDriverError::Io)
        };
        let read_hello = async {
            let mut chunk = Vec::with_capacity(Self::READ_CHUNK);
            while !mux.is_greeted() {
                chunk.clear();
                let BufResult(read, back) = reader.read(chunk).await;
                chunk = back;
                let n = read.map_err(MuxDriverError::Io)?;
                if n == 0 {
                    mux.finish_input().map_err(MuxDriverError::Mux)?;
                    return Err(MuxDriverError::Closed);
                }
                mux.push_input(&chunk, &mut initial_events)
                    .map_err(MuxDriverError::Mux)?;
            }
            Ok(chunk)
        };
        let ((), read_buf) = try_join(send_hello, read_hello).await?;

        let has_initial_output = mux.outbound_len() > 0;
        let has_initial_accept = mux.pending_accept_len() > 0;
        let shared = Rc::new(Shared {
            mux: RefCell::new(mux),
            wakers: RefCell::default(),
            outbound_waiters: RefCell::default(),
            accept_event: Event::new(),
            wake_writer: Event::new(),
            shutting_down: Cell::new(false),
            dead: Cell::new(false),
            error: RefCell::new(None),
            cancel_tasks: CancelToken::new(),
        });
        shared.dispatch_events(&initial_events);
        if has_initial_accept {
            shared.accept_event.notify_all();
        }
        if has_initial_output {
            shared.wake_writer.notify_all();
        }

        let reader_handle =
            compio::runtime::spawn(Self::drive_reader(Rc::clone(&shared), reader, read_buf));
        let writer_handle = compio::runtime::spawn(Self::drive_writer(
            Rc::clone(&shared),
            writer,
            write_timeout,
        ));

        Ok((
            MuxListener {
                shared: Rc::clone(&shared),
            },
            MuxShutdown {
                shared,
                reader_handle,
                writer_handle,
            },
        ))
    }

    fn peek_outbound(mux: &Mux, limit: usize, out: &mut Vec<u8>) {
        out.clear();
        let total = mux.outbound_len().min(limit);
        if total == 0 {
            return;
        }
        let slice = mux.outbound_slice();
        let first = slice.len().min(total);
        out.extend_from_slice(&slice[..first]);
    }

    fn drain_outbound(mux: &mut Mux, limit: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(mux.outbound_len().min(limit));
        while out.len() < limit && mux.outbound_len() > 0 {
            let take = (limit - out.len()).min(mux.outbound_slice().len());
            out.extend_from_slice(&mux.outbound_slice()[..take]);
            mux.consume_outbound(take);
        }
        out
    }

    async fn drive_reader(shared: Rc<Shared>, mut reader: impl AsyncRead, mut chunk: Vec<u8>) {
        let mut events = Vec::new();
        let cancel = shared.cancel_tasks.clone();
        loop {
            chunk.clear();
            let read = match select(pin!(reader.read(chunk)), pin!(cancel.clone().wait())).await {
                Either::Left((BufResult(read, back), _)) => {
                    chunk = back;
                    read
                }
                Either::Right(((), _)) => return,
            };
            let n = match read {
                Ok(n) => n,
                Err(err) => {
                    if !shared.shutting_down.get() {
                        shared.fail(&MuxDriverError::Io(err));
                    }
                    return;
                }
            };
            if shared.shutting_down.get() {
                if n == 0 {
                    return;
                }
                continue;
            }
            if n == 0 {
                let finish = shared.mux.borrow_mut().finish_input();
                match finish {
                    Ok(()) => shared.fail(&MuxDriverError::Closed),
                    Err(err) => shared.fail(&MuxDriverError::Mux(err)),
                }
                return;
            }
            events.clear();
            let (pushed, has_output) = {
                let mut mux = shared.mux.borrow_mut();
                let pushed = mux.push_input(&chunk, &mut events);
                (pushed, mux.outbound_len() > 0)
            };
            shared.dispatch_events(&events);
            if has_output {
                shared.wake_writer.notify_all();
            }
            if let Err(err) = pushed {
                shared.fail(&MuxDriverError::Mux(err));
                return;
            }
        }
    }

    async fn drive_writer(
        shared: Rc<Shared>,
        mut writer: impl AsyncWrite,
        write_timeout: Duration,
    ) {
        let mut batch = Vec::new();
        let cancel = shared.cancel_tasks.clone();
        loop {
            let woken = shared.wake_writer.listen();
            if shared.dead.get() {
                return;
            }
            Self::peek_outbound(&shared.mux.borrow(), Self::WRITE_CHUNK, &mut batch);
            let len = batch.len();
            if len > 0 {
                let write_fut = async {
                    if shared.shutting_down.get() {
                        let BufResult(res, back) = writer.write_all(batch).await;
                        (res.map_err(MuxDriverError::Io), back)
                    } else {
                        match compio::time::timeout(write_timeout, writer.write_all(batch)).await {
                            Ok(BufResult(res, back)) => (res.map_err(MuxDriverError::Io), back),
                            Err(_) => (Err(MuxDriverError::WriteTimeout), Vec::new()),
                        }
                    }
                };
                let (written, back) =
                    match select(pin!(write_fut), pin!(cancel.clone().wait())).await {
                        Either::Left((done, _)) => done,
                        Either::Right(((), _)) => return,
                    };
                batch = back;
                match written {
                    Ok(()) => {
                        shared.mux.borrow_mut().consume_outbound(len);
                        shared.wake_outbound_waiters();
                    }
                    Err(err) => {
                        if !shared.shutting_down.get() {
                            shared.fail(&err);
                        }
                        return;
                    }
                }
                continue;
            }
            if shared.shutting_down.get() {
                let _ = select(pin!(writer.shutdown()), pin!(cancel.clone().wait())).await;
                return;
            }
            if let Either::Right(((), _)) = select(pin!(woken), pin!(cancel.clone().wait())).await {
                return;
            }
        }
    }
}

/// Shutdown handle for a running `web-bridge` [`MuxDriver`].
pub struct MuxShutdown {
    shared: Rc<Shared>,
    reader_handle: JoinHandle<()>,
    writer_handle: JoinHandle<()>,
}

impl MuxShutdown {
    /// Flushes remaining outbound mux bytes while draining peer reads,
    /// half-closes the write side, and waits for peer EOF within `budget`.
    ///
    /// Returns `Err` if the channel had already failed prior to shutdown.
    pub async fn shutdown(self, budget: Duration) -> Result<(), String> {
        if let Some(error) = self.shared.error_message() {
            self.shared.cancel_tasks.clone().cancel();
            let _ = join(self.writer_handle, self.reader_handle).await;
            return Err(error);
        }
        self.shared.shutting_down.set(true);
        self.shared.wake_writer.notify_all();
        let mut join_both = pin!(join(self.writer_handle, self.reader_handle));
        if compio::time::timeout(budget, join_both.as_mut())
            .await
            .is_err()
        {
            self.shared.cancel_tasks.clone().cancel();
            let _ = join_both.await;
        }
        Ok(())
    }
}

/// Accepts logical streams opened by the `web` server over `web-bridge`.
pub struct MuxListener {
    shared: Rc<Shared>,
}

impl MuxListener {
    /// Returns the error that killed the mux channel, if it failed.
    pub fn failure(&self) -> Option<String> {
        self.shared.error_message()
    }

    fn try_accept(&self) -> Option<MuxStream> {
        let mut mux = self.shared.mux.borrow_mut();
        let id = mux.accept_stream()?;
        let remote_eof = mux.stream_is_remote_eof(id);
        drop(mux);
        let wakers = Rc::new(StreamWakers::new(remote_eof));
        self.shared
            .wakers
            .borrow_mut()
            .insert(id, Rc::clone(&wakers));
        let slot = Rc::new(StreamSlot {
            shared: Rc::clone(&self.shared),
            id,
            wakers,
        });
        Some(MuxStream {
            read: MuxReadHalf {
                slot: Rc::clone(&slot),
                scratch: Vec::new(),
            },
            write: MuxWriteHalf {
                slot,
                shutdown_sent: false,
            },
        })
    }
}

impl Listener for MuxListener {
    type Stream = MuxStream;

    async fn accept(&self) -> io::Result<Option<(MuxStream, Source)>> {
        loop {
            let notified = self.shared.accept_event.listen();
            if let Some(stream) = self.try_accept() {
                return Ok(Some((stream, Source::Web)));
            }
            if self.shared.dead.get() || self.shared.shutting_down.get() {
                return Ok(None);
            }
            notified.await;
        }
    }
}

struct StreamSlot {
    shared: Rc<Shared>,
    id: u64,
    wakers: Rc<StreamWakers>,
}

impl Drop for StreamSlot {
    fn drop(&mut self) {
        self.shared.wakers.borrow_mut().remove(&self.id);
    }
}

/// A bidirectional logical byte stream multiplexed over `web-bridge`.
pub struct MuxStream {
    read: MuxReadHalf,
    write: MuxWriteHalf,
}

impl Splittable for MuxStream {
    type ReadHalf = MuxReadHalf;
    type WriteHalf = MuxWriteHalf;

    fn split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        (self.read, self.write)
    }
}

pub struct MuxReadHalf {
    slot: Rc<StreamSlot>,
    scratch: Vec<u8>,
}

impl AsyncRead for MuxReadHalf {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        let cap = buf.buf_capacity();
        if cap == 0 {
            return BufResult(Ok(0), buf);
        }
        loop {
            let notified = self.slot.wakers.readable.listen();
            let available = self.slot.shared.mux.borrow().recv_len(self.slot.id);
            if available > 0 {
                let want = available.min(cap);
                if self.scratch.len() < want {
                    self.scratch.resize(want, 0);
                }
                let (read_res, has_output, failed) = {
                    let mut mux = self.slot.shared.mux.borrow_mut();
                    let read_res = mux.read_recv(self.slot.id, &mut self.scratch[..want]);
                    (read_res, mux.outbound_len() > 0, mux.is_failed())
                };
                if has_output {
                    self.slot.shared.wake_writer.notify_all();
                }
                match read_res {
                    Ok(n) => {
                        let mut slice: &[u8] = &self.scratch[..n];
                        return slice.read(buf).await;
                    }
                    Err(err) => {
                        if failed {
                            self.slot.shared.fail(&MuxDriverError::Mux(err));
                        }
                        return BufResult(Err(io::Error::new(io::ErrorKind::BrokenPipe, err)), buf);
                    }
                }
            }
            if self.slot.wakers.reset.get() {
                return BufResult(Err(io::Error::from(io::ErrorKind::ConnectionReset)), buf);
            }
            if self.slot.wakers.remote_eof.get()
                || self
                    .slot
                    .shared
                    .mux
                    .borrow()
                    .stream_is_remote_eof(self.slot.id)
            {
                return BufResult(Ok(0), buf);
            }
            if self.slot.shared.dead.get() {
                return BufResult(Err(io::Error::from(io::ErrorKind::BrokenPipe)), buf);
            }
            notified.await;
        }
    }
}

/// Write half of a [`MuxStream`].
///
/// Calling [`AsyncWrite::shutdown`] emits `Close(Eof)`. Dropping without
/// calling `shutdown` emits `Close(Reset)`.
pub struct MuxWriteHalf {
    slot: Rc<StreamSlot>,
    shutdown_sent: bool,
}

impl AsyncWrite for MuxWriteHalf {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        let data = buf.as_init();
        if data.is_empty() {
            return BufResult(Ok(0), buf);
        }
        loop {
            let notified = self.slot.wakers.writable.listen();
            if self.shutdown_sent || self.slot.wakers.reset.get() || self.slot.shared.dead.get() {
                return BufResult(Err(io::Error::from(io::ErrorKind::BrokenPipe)), buf);
            }
            let (sent, can_send_data, has_output, failed) = {
                let mut mux = self.slot.shared.mux.borrow_mut();
                let sent = mux.send_data(self.slot.id, data);
                (
                    sent,
                    mux.can_send_data(),
                    mux.outbound_len() > 0,
                    mux.is_failed(),
                )
            };
            if has_output {
                self.slot.shared.wake_writer.notify_all();
            }
            match sent {
                Ok(n) if n > 0 => return BufResult(Ok(n), buf),
                Ok(_) => {
                    if !can_send_data && !self.slot.wakers.outbound_queued.replace(true) {
                        self.slot
                            .shared
                            .outbound_waiters
                            .borrow_mut()
                            .push_back(Rc::clone(&self.slot.wakers));
                    }
                    notified.await;
                }
                Err(err) => {
                    if failed {
                        self.slot.shared.fail(&MuxDriverError::Mux(err));
                    }
                    return BufResult(Err(io::Error::new(io::ErrorKind::BrokenPipe, err)), buf);
                }
            }
        }
    }

    fn flush(&mut self) -> impl std::future::Future<Output = io::Result<()>> {
        if self.slot.shared.dead.get() || self.slot.wakers.reset.get() {
            return std::future::ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)));
        }
        std::future::ready(Ok(()))
    }

    fn shutdown(&mut self) -> impl std::future::Future<Output = io::Result<()>> {
        if self.shutdown_sent {
            return std::future::ready(Ok(()));
        }
        self.shutdown_sent = true;
        self.slot
            .shared
            .close_stream(self.slot.id, CloseReason::Eof);
        std::future::ready(Ok(()))
    }
}

impl Drop for MuxWriteHalf {
    fn drop(&mut self) {
        if !self.shutdown_sent {
            self.slot
                .shared
                .close_stream(self.slot.id, CloseReason::Reset);
        }
    }
}

pub enum QueryStream {
    Tcp(TcpStream),
    Mux(MuxStream),
}

pub enum QueryReadHalf {
    Tcp(<TcpStream as Splittable>::ReadHalf),
    Mux(MuxReadHalf),
}

pub enum QueryWriteHalf {
    Tcp(<TcpStream as Splittable>::WriteHalf),
    Mux(MuxWriteHalf),
}

impl Splittable for QueryStream {
    type ReadHalf = QueryReadHalf;
    type WriteHalf = QueryWriteHalf;

    fn split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        match self {
            Self::Tcp(stream) => {
                let (read, write) = stream.split();
                (QueryReadHalf::Tcp(read), QueryWriteHalf::Tcp(write))
            }
            Self::Mux(stream) => {
                let (read, write) = stream.split();
                (QueryReadHalf::Mux(read), QueryWriteHalf::Mux(write))
            }
        }
    }
}

impl AsyncRead for QueryReadHalf {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        match self {
            Self::Tcp(read) => read.read(buf).await,
            Self::Mux(read) => read.read(buf).await,
        }
    }
}

impl AsyncWrite for QueryWriteHalf {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        match self {
            Self::Tcp(write) => write.write(buf).await,
            Self::Mux(write) => write.write(buf).await,
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(write) => write.flush().await,
            Self::Mux(write) => write.flush().await,
        }
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(write) => write.shutdown().await,
            Self::Mux(write) => write.shutdown().await,
        }
    }
}

/// Unified listener for `query-front`, accepting TCP `query` connections,
/// `web-bridge` mux streams, or both under one handshake cap and key-holder
/// queue.
pub enum QueryListener {
    Tcp(TcpListener),
    Mux(MuxListener),
    Both {
        tcp: TcpListener,
        mux: MuxListener,
        mux_active: Cell<bool>,
        prefer_mux: Cell<bool>,
    },
}

impl QueryListener {
    pub fn tcp(tcp: TcpListener) -> Self {
        Self::Tcp(tcp)
    }

    pub fn mux(mux: MuxListener) -> Self {
        Self::Mux(mux)
    }

    pub fn both(tcp: TcpListener, mux: MuxListener) -> Self {
        Self::Both {
            tcp,
            mux,
            mux_active: Cell::new(true),
            prefer_mux: Cell::new(false),
        }
    }
}

impl Listener for QueryListener {
    type Stream = QueryStream;

    async fn accept(&self) -> io::Result<Option<(QueryStream, Source)>> {
        match self {
            Self::Tcp(tcp) => {
                let (stream, address) = tcp.accept().await?;
                Ok(Some((QueryStream::Tcp(stream), address.ip().into())))
            }
            Self::Mux(mux) => Ok(mux
                .accept()
                .await?
                .map(|(stream, source)| (QueryStream::Mux(stream), source))),
            Self::Both {
                tcp,
                mux,
                mux_active,
                prefer_mux,
            } => loop {
                if !mux_active.get() {
                    let (stream, address) = tcp.accept().await?;
                    return Ok(Some((QueryStream::Tcp(stream), address.ip().into())));
                }
                let mux_first = prefer_mux.replace(!prefer_mux.get());
                let accepted = if mux_first {
                    match select(pin!(mux.accept()), pin!(tcp.accept())).await {
                        Either::Left((m, _)) => Either::Right(m),
                        Either::Right((t, _)) => Either::Left(t),
                    }
                } else {
                    match select(pin!(tcp.accept()), pin!(mux.accept())).await {
                        Either::Left((t, _)) => Either::Left(t),
                        Either::Right((m, _)) => Either::Right(m),
                    }
                };
                match accepted {
                    Either::Left(tcp_res) => {
                        let (stream, address) = tcp_res?;
                        return Ok(Some((QueryStream::Tcp(stream), address.ip().into())));
                    }
                    Either::Right(Ok(Some((stream, source)))) => {
                        return Ok(Some((QueryStream::Mux(stream), source)));
                    }
                    Either::Right(Ok(None)) => {
                        mux_active.set(false);
                        let reason = mux.failure().unwrap_or_else(|| "channel closed".to_owned());
                        warn!(
                            error = %reason,
                            "web-bridge channel failed; continuing on TCP query listener"
                        );
                    }
                    Either::Right(Err(err)) => return Err(err),
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::Ipv4Addr;
    use std::os::unix::net;
    use std::thread;

    use compio::io::AsyncReadExt;

    use super::*;

    const INCARNATION: IncarnationId = IncarnationId([0x42; 32]);

    fn flush_web_mux(web: &mut Mux, sock: &mut net::UnixStream) {
        while web.outbound_len() > 0 {
            let n = sock.write(web.outbound_slice()).unwrap();
            assert!(n > 0);
            web.consume_outbound(n);
        }
    }

    fn read_web_events(web: &mut Mux, sock: &mut net::UnixStream) -> Vec<MuxEvent> {
        let mut buf = vec![0u8; 32 << 10];
        let n = sock.read(&mut buf).unwrap();
        assert!(n > 0, "unexpected EOF on web mux socket");
        let mut events = Vec::new();
        web.push_input(&buf[..n], &mut events).unwrap();
        events
    }

    fn drain_web_stream_events(
        web: &mut Mux,
        id: u64,
        events: &[MuxEvent],
        echoed: &mut Vec<u8>,
    ) -> bool {
        let mut remote_eof = false;
        for &ev in events {
            match ev {
                MuxEvent::StreamData(sid) if sid == id => {
                    let avail = web.recv_len(sid);
                    let mut tmp = vec![0u8; avail];
                    web.read_recv(sid, &mut tmp).unwrap();
                    echoed.extend_from_slice(&tmp);
                }
                MuxEvent::StreamEof(sid) if sid == id => {
                    let avail = web.recv_len(sid);
                    if avail > 0 {
                        let mut tmp = vec![0u8; avail];
                        web.read_recv(sid, &mut tmp).unwrap();
                        echoed.extend_from_slice(&tmp);
                    }
                    remote_eof = true;
                }
                _ => {}
            }
        }
        remote_eof
    }

    #[test]
    fn source_web_is_distinct_from_loopback_and_formats_as_web() {
        let loopback = Source::V4(Ipv4Addr::LOCALHOST);
        assert_ne!(Source::Web, loopback);
        assert_eq!(Source::Web.to_string(), "web");
    }

    #[test]
    fn mux_driver_exchanges_hello_transfers_data_past_window_and_closes_cleanly() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            let id = web.open_stream().unwrap();
            let payload: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
            let mut sent = 0;
            let mut echoed = Vec::new();
            let mut remote_eof = false;
            web_sock
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut buf = vec![0u8; 32 << 10];
            while !remote_eof {
                while sent < payload.len() && web.stream_send_credit(id) > 0 && web.can_send_data()
                {
                    let n = web.send_data(id, &payload[sent..]).unwrap();
                    if n == 0 {
                        break;
                    }
                    sent += n;
                }
                flush_web_mux(&mut web, &mut web_sock);
                match web_sock.read(&mut buf) {
                    Ok(0) => panic!("unexpected EOF before stream close"),
                    Ok(n) => {
                        let mut events = Vec::new();
                        web.push_input(&buf[..n], &mut events).unwrap();
                        if drain_web_stream_events(&mut web, id, &events, &mut echoed) {
                            remote_eof = true;
                        }
                        flush_web_mux(&mut web, &mut web_sock);
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        ) => {}
                    Err(e) => panic!("read failed: {e}"),
                }
            }
            assert_eq!(echoed, payload);
            web.close_stream(id, CloseReason::Eof).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            web_sock
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut eof_buf = [0u8; 64];
            assert_eq!(web_sock.read(&mut eof_buf).unwrap(), 0);
            drop(web_sock);
        });

        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (listener, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let (stream, source) = listener.accept().await.unwrap().unwrap();
            assert_eq!(source, Source::Web);
            let (mut reader, mut writer) = stream.split();
            let mut remaining = 100_000usize;
            while remaining > 0 {
                let BufResult(res, buf) = reader.read(Vec::with_capacity(16_384)).await;
                let n = res.unwrap();
                assert!(n > 0);
                remaining -= n;
                let BufResult(written, _) = writer.write_all(buf).await;
                written.unwrap();
            }
            writer.shutdown().await.unwrap();
            drop((reader, writer));
            shutdown
                .shutdown(MuxDriver::POST_DRAIN_SHUTDOWN_TIMEOUT)
                .await
                .unwrap();
        });
        peer.join().unwrap();
    }

    #[test]
    fn mux_driver_preserves_trailing_open_data_and_eof_after_hello_and_sends_reset_on_drop() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            let mut hello = Vec::new();
            while web.outbound_len() > 0 {
                let slice = web.outbound_slice().to_vec();
                hello.extend_from_slice(&slice);
                web.consume_outbound(slice.len());
            }
            let mut wire = hello;
            let push_hdr = |out: &mut Vec<u8>, kind: u8, id: u64, arg: u32| {
                out.push(kind);
                out.extend_from_slice(&id.to_le_bytes());
                out.extend_from_slice(&arg.to_le_bytes());
            };
            push_hdr(&mut wire, 1, 1, 0);
            push_hdr(&mut wire, 2, 1, 3);
            wire.extend_from_slice(b"abc");
            push_hdr(&mut wire, 4, 1, 0);
            push_hdr(&mut wire, 1, 2, 0);
            web_sock.write_all(&wire).unwrap();

            let mut got = Vec::new();
            let mut tmp = [0u8; 4096];
            web_sock
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            while got.len() < Mux::HELLO_FRAME_LEN + 2 * Mux::HEADER_LEN {
                let n = web_sock.read(&mut tmp).unwrap();
                assert!(n > 0);
                got.extend_from_slice(&tmp[..n]);
            }
            let frames = &got[Mux::HELLO_FRAME_LEN..];
            let mut seen = Vec::new();
            for chunk in frames.as_chunks::<{ Mux::HEADER_LEN }>().0 {
                let kind = chunk[0];
                let id = u64::from_le_bytes(chunk[1..9].try_into().unwrap());
                let arg = u32::from_le_bytes(chunk[9..13].try_into().unwrap());
                seen.push((kind, id, arg));
            }
            assert!(
                seen.contains(&(4, 1, 0)),
                "expected Close(1, Eof): {seen:?}"
            );
            assert!(
                seen.contains(&(4, 2, 1)),
                "expected Close(2, Reset): {seen:?}"
            );
            assert_eq!(web_sock.read(&mut tmp).unwrap(), 0);
        });

        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (listener, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let (s1, _) = listener.accept().await.unwrap().unwrap();
            let (mut r1, mut w1) = s1.split();
            let out = Vec::new();
            let BufResult(res, out) = r1.read_to_end(out).await;
            res.unwrap();
            assert_eq!(out, b"abc");
            drop(r1);
            w1.shutdown().await.unwrap();
            drop(w1);

            let (s2, _) = listener.accept().await.unwrap().unwrap();
            drop(s2);

            shutdown
                .shutdown(MuxDriver::POST_DRAIN_SHUTDOWN_TIMEOUT)
                .await
                .unwrap();
        });
        peer.join().unwrap();
    }

    #[test]
    fn query_listener_both_survives_mux_failure_while_mux_only_terminates() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            let _ = ready_rx.recv();
            let bad = [99u8; Mux::HEADER_LEN];
            web_sock.write_all(&bad).unwrap();
            let mut buf = [0u8; 64];
            let _ = web_sock.read(&mut buf);
        });

        compio::runtime::Runtime::new().unwrap().block_on(async {
            let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = tcp.local_addr().unwrap();
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (mux, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let shared = Rc::clone(&mux.shared);
            let listener = QueryListener::both(tcp, mux);
            let _ = ready_tx.send(());

            let client = compio::runtime::spawn(async move {
                while !shared.dead.get() {
                    compio::time::sleep(Duration::from_millis(2)).await;
                }
                compio::net::TcpStream::connect(addr).await.unwrap()
            });
            let accepted = listener.accept().await.unwrap().unwrap();
            assert!(matches!(accepted.0, QueryStream::Tcp(_)));
            assert_eq!(accepted.1, Source::V4(Ipv4Addr::LOCALHOST));
            let _ = client.await;
            assert!(shutdown.shutdown(Duration::from_secs(1)).await.is_err());
        });
        peer.join().unwrap();

        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let peer2 = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            let _ = ready_rx.recv();
            drop(web_sock);
        });
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (mux, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let listener = QueryListener::mux(mux);
            let _ = ready_tx.send(());
            assert!(listener.accept().await.unwrap().is_none());
            assert!(shutdown.shutdown(Duration::from_secs(1)).await.is_err());
        });
        peer2.join().unwrap();
    }

    #[test]
    fn mux_driver_rejects_hello_mismatch() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, [0x99; 32], MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            let _ = done_rx.recv();
        });
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let err = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .err()
            .expect("mismatch must fail");
            assert!(
                matches!(err, MuxDriverError::Mux(MuxError::HelloMismatch)),
                "unexpected error: {err}"
            );
        });
        let _ = done_tx.send(());
        peer.join().unwrap();
    }

    #[test]
    fn mux_shutdown_bounds_hung_peer_by_budget() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            let _ = done_rx.recv();
        });
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (_listener, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let started = std::time::Instant::now();
            shutdown.shutdown(Duration::from_millis(80)).await.unwrap();
            assert!(started.elapsed() < Duration::from_secs(2));
        });
        let _ = done_tx.send(());
        peer.join().unwrap();
    }

    #[test]
    fn mux_driver_fails_on_write_timeout_when_peer_stalls() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            rustix::net::sockopt::set_socket_recv_buffer_size(&web_sock, 4096).unwrap();
            for _ in 0..16 {
                web.open_stream().unwrap();
            }
            flush_web_mux(&mut web, &mut web_sock);
            let _ = done_rx.recv();
        });

        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (listener, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_millis(100),
            )
            .await
            .unwrap();
            let mut writers = Vec::new();
            for _ in 0..16 {
                let (s, _) = listener.accept().await.unwrap().unwrap();
                writers.push(s.split().1);
            }
            let mut hit_err = false;
            for mut w in writers {
                let chunk = vec![0xABu8; 64 << 10];
                let BufResult(res, _) = w.write_all(chunk).await;
                if res.is_err() {
                    hit_err = true;
                    break;
                }
            }
            if !hit_err {
                let ended = compio::time::timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .expect("mux listener did not terminate after write timeout")
                    .unwrap();
                assert!(ended.is_none(), "expected listener to end on write timeout");
            }
            let _ = done_tx.send(());
            let err = shutdown
                .shutdown(Duration::from_millis(200))
                .await
                .expect_err("expected WriteTimeout failure from shutdown");
            assert!(
                err.contains("write stalled past write timeout"),
                "unexpected mux failure: {err}"
            );
        });
        peer.join().unwrap();
    }

    #[test]
    fn outbound_waiters_deduplicates_repeated_window_wakeups_above_high_water() {
        let (front_sock, mut web_sock) = net::UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let peer = thread::spawn(move || {
            let mut web = Mux::new(MuxEnd::Web, INCARNATION.0, MuxConfig::default()).unwrap();
            flush_web_mux(&mut web, &mut web_sock);
            while !web.is_greeted() {
                let _ = read_web_events(&mut web, &mut web_sock);
            }
            rustix::net::sockopt::set_socket_recv_buffer_size(&web_sock, 4096).unwrap();
            for _ in 0..8 {
                web.open_stream().unwrap();
            }
            flush_web_mux(&mut web, &mut web_sock);
            let _ = done_rx.recv();
        });

        compio::runtime::Runtime::new().unwrap().block_on(async {
            let front_stream = compio::net::UnixStream::from_std(front_sock).unwrap();
            let (listener, shutdown) = MuxDriver::connect(
                front_stream,
                INCARNATION,
                MuxConfig::default(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            let mut streams = Vec::new();
            for _ in 0..8 {
                let (s, _) = listener.accept().await.unwrap().unwrap();
                streams.push(s.split());
            }
            let mut fillers = Vec::new();
            for (_, mut w) in streams.drain(..7) {
                fillers.push(compio::runtime::spawn(async move {
                    let _ = w.write_all(vec![0x11u8; 64 << 10]).await;
                }));
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while listener.shared.mux.borrow().can_send_data()
                && std::time::Instant::now() < deadline
            {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(
                !listener.shared.mux.borrow().can_send_data(),
                "outbound never reached high water"
            );

            let (_r_last, mut w_last) = streams.pop().unwrap();
            let last_id = w_last.slot.id;
            let last_wakers = Rc::clone(&w_last.slot.wakers);
            let waiter_task = compio::runtime::spawn(async move {
                let _ = w_last.write_all(vec![0x22u8; 16]).await;
            });
            compio::time::sleep(Duration::from_millis(20)).await;
            for _ in 0..20 {
                listener
                    .shared
                    .dispatch_events(&[MuxEvent::StreamWindow(last_id)]);
                compio::time::sleep(Duration::from_millis(2)).await;
            }
            let queued_count = listener
                .shared
                .outbound_waiters
                .borrow()
                .iter()
                .filter(|w| Rc::ptr_eq(w, &last_wakers))
                .count();
            assert_eq!(queued_count, 1, "stream was queued more than once");
            assert!(listener.shared.outbound_waiters.borrow().len() <= 8);

            let _ = done_tx.send(());
            drop(waiter_task);
            drop(fillers);
            let _ = shutdown.shutdown(Duration::from_millis(100)).await;
        });
        peer.join().unwrap();
    }
}
