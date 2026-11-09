//! What the ingest and query fronts share: accepting connections, capping
//! and timing their handshakes, answering a hello once its ACL server allows
//! it, sealing and opening frames, and draining when the front stops.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt::{self, Display};
use std::future::Future;
use std::hash::Hash;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio::runtime::CancelToken;
use futures_util::future::{Either, select};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::IdentityId;
use taipe_core::registry::PublicKey;
use taipe_ipc::Client;
use taipe_wire::message::MAX_MESSAGE;
use taipe_wire::noise::{Hello, ServerHandshake, ServerKey, Transport};
use tracing::{debug, warn};

use crate::acl::{self, Acl};

/// Bytes read from an established connection at once.
const READ_CHUNK: usize = 16 << 10;
/// Bytes read from a connection still shaking hands at once: more than a
/// hello's worth, which is about 2.5 KiB, so a handshake costs little.
const HANDSHAKE_CHUNK: usize = 4 << 10;
/// Capacity past which a connection's buffers are given back once used, so
/// that a large answer leaves nothing behind.
const KEPT_CAPACITY: usize = MAX_MESSAGE;
/// How long the accept loop waits after the listener failed, as when the
/// process is out of descriptors, before it accepts again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Where a front's connections come from: a TCP listener, or in tests one
/// that needs no network.
pub trait Listener {
    type Stream: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite> + 'static;
    /// Who a connection comes from, as far as capping handshakes per source
    /// goes.
    type Peer: Hash + Eq + Clone + Display + 'static;

    /// Returns the next connection, with where it came from.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>>;
}

impl Listener for TcpListener {
    type Stream = TcpStream;
    type Peer = Source;

    async fn accept(&self) -> io::Result<(TcpStream, Source)> {
        let (stream, address) = Self::accept(self).await?;
        Ok((stream, address.ip().into()))
    }
}

/// Where a TCP connection comes from: an IPv4 address, or the /64 an IPv6
/// address is in, since one host is commonly given a whole /64 and could
/// otherwise pass for countless sources.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Source {
    V4(Ipv4Addr),
    /// The upper 64 bits of the address.
    V6(u64),
}

impl From<IpAddr> for Source {
    /// An IPv4 address that a dual-stack socket reports mapped into IPv6 is
    /// its IPv4 address, as every such address shares one /64.
    fn from(address: IpAddr) -> Self {
        match address {
            IpAddr::V4(address) => Self::V4(address),
            IpAddr::V6(address) => match address.to_ipv4_mapped() {
                Some(address) => Self::V4(address),
                None => Self::V6((address.to_bits() >> 64) as u64),
            },
        }
    }
}

impl Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V4(address) => address.fmt(f),
            Self::V6(prefix) => write!(f, "{}/64", Ipv6Addr::from_bits(u128::from(*prefix) << 64)),
        }
    }
}

/// How a front accepts connections and lets them go: the `accepting`
/// section of either front's configuration.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accepting {
    /// Handshakes in progress at once, past which the front stops accepting.
    #[serde(default = "Accepting::default_max_handshakes")]
    pub max_handshakes: NonZeroUsize,
    /// Handshakes in progress at once from one source, past which a new
    /// connection from it is closed unread. Over TCP a source is an IPv4
    /// address or an IPv6 /64.
    #[serde(default = "Accepting::default_max_handshakes_per_source")]
    pub max_handshakes_per_source: NonZeroUsize,
    /// The least time a connection is given for its handshake, such as `30s`.
    /// The time itself is drawn once per server, between this and the most.
    #[serde(
        default = "Accepting::default_handshake_timeout_min",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_min: Duration,
    /// The most time a connection is given for its handshake, such as `90s`.
    #[serde(
        default = "Accepting::default_handshake_timeout_max",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_max: Duration,
    /// How long a stopping front waits for its connections to finish what
    /// they read before it drops them, such as `10s`.
    #[serde(
        default = "Accepting::default_drain_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub drain_timeout: Duration,
    /// How long one write to a client may take before the front drops the
    /// connection, such as `30s`: a client that stops reading holds its
    /// connection and buffers no longer.
    #[serde(
        default = "Accepting::default_write_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub write_timeout: Duration,
}

impl Default for Accepting {
    fn default() -> Self {
        Self {
            max_handshakes: Self::default_max_handshakes(),
            max_handshakes_per_source: Self::default_max_handshakes_per_source(),
            handshake_timeout_min: Self::default_handshake_timeout_min(),
            handshake_timeout_max: Self::default_handshake_timeout_max(),
            drain_timeout: Self::default_drain_timeout(),
            write_timeout: Self::default_write_timeout(),
        }
    }
}

/// Why an [`Accepting`] section is refused.
#[derive(Debug, thiserror::Error)]
#[error("accepting.handshake_timeout_min must not be longer than handshake_timeout_max")]
pub struct HandshakeTimeout;

impl Accepting {
    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeTimeout`] if the least handshake timeout exceeds the
    /// most.
    pub fn validate(&self) -> Result<(), HandshakeTimeout> {
        if self.handshake_timeout_min > self.handshake_timeout_max {
            return Err(HandshakeTimeout);
        }
        Ok(())
    }

    fn default_max_handshakes() -> NonZeroUsize {
        const { NonZeroUsize::new(128).unwrap() }
    }

    fn default_max_handshakes_per_source() -> NonZeroUsize {
        const { NonZeroUsize::new(16).unwrap() }
    }

    fn default_handshake_timeout_min() -> Duration {
        Duration::from_secs(30)
    }

    fn default_handshake_timeout_max() -> Duration {
        Duration::from_secs(90)
    }

    fn default_drain_timeout() -> Duration {
        Duration::from_secs(10)
    }

    fn default_write_timeout() -> Duration {
        Duration::from_secs(30)
    }

    /// Draws the time a connection is given for its handshake, once per
    /// server, so that how long a bad hello is held tells nothing about the
    /// hello and does not vary between connections for a prober to sample.
    fn handshake_timeout(&self) -> Duration {
        let spread = self
            .handshake_timeout_max
            .saturating_sub(self.handshake_timeout_min);
        let spread_ms = u64::try_from(spread.as_millis()).unwrap_or(u64::MAX);
        let drawn = getrandom::u64().map_or(0, |random| random % spread_ms.saturating_add(1));
        self.handshake_timeout_min + Duration::from_millis(drawn)
    }
}

/// The state of a front that its connections share, whatever protocol they
/// speak past the handshake.
pub(crate) struct Gate {
    service: &'static str,
    key: ServerKey,
    acl: Client<Acl>,
    accepting: Accepting,
    handshake_timeout: Duration,
    /// Fired when the front stops: handshakes in progress end, and a
    /// connection that completes one is closed at once.
    stopping: CancelToken,
    /// Fired when the drain times out: every connection ends where it is.
    aborting: CancelToken,
    /// Connections the accept loop serves, until each task ends.
    tasks: Cell<usize>,
    task_ended: Event,
}

impl Gate {
    /// Answers hellos to `service` with `key` once `acl` allows them.
    pub fn new(
        service: &'static str,
        key: ServerKey,
        acl: Client<Acl>,
        accepting: Accepting,
    ) -> Self {
        Self {
            service,
            key,
            acl,
            accepting,
            handshake_timeout: accepting.handshake_timeout(),
            stopping: CancelToken::new(),
            aborting: CancelToken::new(),
            tasks: Cell::new(0),
            task_ended: Event::new(),
        }
    }

    pub fn acl(&self) -> &Client<Acl> {
        &self.acl
    }

    /// Returns how long one write to a client may take.
    pub fn write_timeout(&self) -> Duration {
        self.accepting.write_timeout
    }

    /// Returns whether the front is stopping, so that a connection that
    /// completes its handshake now is closed at once.
    pub fn is_stopping(&self) -> bool {
        self.stopping.is_cancelled()
    }
}

/// A front past the handshake: what it does with each connection its gate
/// lets in.
pub(crate) trait Front: 'static {
    fn gate(&self) -> &Gate;

    /// Serves the connection of `identity`, whose handshake just completed,
    /// until it ends. `reply` is handshake message 2, to send with the first
    /// frame.
    fn established(
        &self,
        identity: IdentityId,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> impl Future<Output = io::Result<()>>;

    /// Ends every open connection once it has answered what it read, as the
    /// server is going away.
    fn shut_down(&self);

    /// Accepts connections on `listener` and serves each on a task of its
    /// own, until `stop` resolves; then drains them.
    ///
    /// Each gets the server's handshake timeout from when it is accepted. At
    /// the cap on handshakes in progress the front stops accepting, so that
    /// new connections wait in the listener's backlog holding nothing; past
    /// the cap for one source a new connection from it is closed before
    /// anything is read from it, which tells a prober only that it opened
    /// too many.
    async fn accept_until<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>)
    where
        Self: Sized,
    {
        let gate = self.gate();
        let handshakes = Rc::new(Handshakes::<L::Peer> {
            max_per_source: gate.accepting.max_handshakes_per_source.get(),
            count: Cell::new(0),
            by_source: RefCell::default(),
            ended: Event::new(),
        });
        let mut stop = pin!(stop);
        loop {
            while handshakes.count.get() >= gate.accepting.max_handshakes.get() {
                let ended = handshakes.ended.listen();
                if handshakes.count.get() < gate.accepting.max_handshakes.get() {
                    break;
                }
                if let Either::Right(((), _)) = select(pin!(ended), stop.as_mut()).await {
                    return self.drain().await;
                }
            }
            let accepted = match select(pin!(listener.accept()), stop.as_mut()).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right(((), _)) => return self.drain().await,
            };
            let (stream, source) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    warn!(%error, "cannot accept a connection");
                    compio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            };
            let Some(slot) = HandshakeSlot::take(&handshakes, source.clone()) else {
                debug!(%source, "too many handshakes from one source");
                continue;
            };
            let deadline = Instant::now() + gate.handshake_timeout;
            let task = TaskGuard::new(self);
            compio::runtime::spawn(async move {
                if let Err(error) = task.0.serve_counted(stream, deadline, Some(slot)).await {
                    debug!(%source, %error, "connection failed");
                }
            })
            .detach();
        }
    }

    /// Serves a connection on `stream` until it ends. Its handshake must
    /// complete by `deadline`, or the connection closes as it would after a
    /// bad hello.
    ///
    /// The stream's halves must make progress independently, as those of
    /// `UnixStream` and `TcpStream` do.
    async fn serve_stream<S>(&self, stream: S, deadline: Instant) -> io::Result<()>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead,
        S::WriteHalf: AsyncWrite,
    {
        self.serve_counted::<S, ()>(stream, deadline, None).await
    }

    /// Stops the accept loop's connections: those shaking hands close at
    /// once, the others end once they have answered what they read. Those
    /// still open after the drain timeout are dropped where they are.
    /// Returns once none is left.
    async fn drain(&self) {
        let gate = self.gate();
        gate.stopping.clone().cancel();
        self.shut_down();
        let mut drained = pin!(compio::time::sleep(gate.accepting.drain_timeout));
        loop {
            let ended = gate.task_ended.listen();
            if gate.tasks.get() == 0 {
                return;
            }
            if let Either::Right(((), _)) = select(pin!(ended), drained.as_mut()).await {
                break;
            }
        }
        warn!(
            connections = gate.tasks.get(),
            "dropping connections still open after the drain timeout"
        );
        gate.aborting.clone().cancel();
        while gate.tasks.get() > 0 {
            let ended = gate.task_ended.listen();
            if gate.tasks.get() > 0 {
                ended.await;
            }
        }
    }

    /// Serves as [`serve_stream`](Self::serve_stream) does, counting the
    /// connection among the handshakes in progress through `slot` until its
    /// handshake ends.
    async fn serve_counted<S, P: Hash + Eq>(
        &self,
        stream: S,
        deadline: Instant,
        slot: Option<HandshakeSlot<P>>,
    ) -> io::Result<()>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead,
        S::WriteHalf: AsyncWrite,
    {
        let served = pin!(self.serve_until_aborted(stream, deadline, slot));
        match select(served, self.gate().aborting.clone().wait()).await {
            Either::Left((served, _)) => served,
            Either::Right(((), _)) => Ok(()),
        }
    }

    async fn serve_until_aborted<S, P: Hash + Eq>(
        &self,
        stream: S,
        deadline: Instant,
        slot: Option<HandshakeSlot<P>>,
    ) -> io::Result<()>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead,
        S::WriteHalf: AsyncWrite,
    {
        let gate = self.gate();
        let (mut reader, writer) = stream.split();
        let established = {
            let handshake = pin!(gate.handshake(&mut reader));
            let timeout = pin!(compio::time::sleep_until(deadline));
            let stopped = gate.stopping.clone().wait();
            let ends = pin!(select(timeout, stopped));
            match select(handshake, ends).await {
                Either::Left((established, _)) => established?,
                Either::Right(_) => None,
            }
        };
        drop(slot);
        let Some((identity, transport, reply)) = established else {
            return Ok(());
        };
        self.established(identity, transport, reply, reader, writer)
            .await
    }
}

impl Gate {
    /// Reads the client's hello and, if the ACL server allows the key and
    /// clock, returns the identity with the transport and message 2. A hello
    /// that is bad or refused gets no reply: everything after it is read and
    /// discarded until the client hangs up, when this returns `None`.
    async fn handshake(
        &self,
        reader: &mut impl AsyncRead,
    ) -> io::Result<Option<(IdentityId, Transport, Vec<u8>)>> {
        let mut handshake = ServerHandshake::new(self.service, &self.key);
        let mut chunk = Vec::with_capacity(HANDSHAKE_CHUNK);
        loop {
            chunk.clear();
            let BufResult(read, back) = reader.read(chunk).await;
            chunk = back;
            if read? == 0 {
                return Ok(None);
            }
            handshake.push(&chunk);
            let Hello::Arrived {
                key,
                timestamp,
                hash,
            } = handshake.hello()
            else {
                continue;
            };
            let hello = acl::Hello {
                key: PublicKey(key),
                timestamp,
                hash,
            };
            match self.acl.call(hello).await {
                Ok(Ok(identity)) => {
                    let (transport, reply) = handshake.accept().map_err(io::Error::other)?;
                    return Ok(Some((identity, transport, reply)));
                }
                Ok(Err(refused)) => debug!(%refused, "handshake refused"),
                Err(error) => warn!(%error, "the ACL server did not answer a handshake"),
            }
            handshake.refuse();
        }
    }
}

/// The handshakes in progress through one accept loop, in all and by source.
struct Handshakes<P> {
    max_per_source: usize,
    count: Cell<usize>,
    by_source: RefCell<HashMap<P, usize>>,
    /// Notified when a handshake ends, so that the accept loop can go on.
    ended: Event,
}

/// Counts a connection among the handshakes in progress until it is
/// dropped.
pub(crate) struct HandshakeSlot<P: Hash + Eq> {
    handshakes: Rc<Handshakes<P>>,
    source: P,
}

impl<P: Hash + Eq + Clone> HandshakeSlot<P> {
    /// Counts a handshake from `source`, unless that source has as many in
    /// progress as it may.
    fn take(handshakes: &Rc<Handshakes<P>>, source: P) -> Option<Self> {
        let mut by_source = handshakes.by_source.borrow_mut();
        let count = by_source.entry(source.clone()).or_default();
        if *count >= handshakes.max_per_source {
            return None;
        }
        *count += 1;
        handshakes.count.set(handshakes.count.get() + 1);
        Some(Self {
            handshakes: Rc::clone(handshakes),
            source,
        })
    }
}

impl<P: Hash + Eq> Drop for HandshakeSlot<P> {
    fn drop(&mut self) {
        let mut by_source = self.handshakes.by_source.borrow_mut();
        if let Some(count) = by_source.get_mut(&self.source) {
            *count -= 1;
            if *count == 0 {
                by_source.remove(&self.source);
            }
        }
        self.handshakes.count.set(self.handshakes.count.get() - 1);
        self.handshakes.ended.notify(usize::MAX);
    }
}

/// Counts a connection task of the accept loop until the task ends, holding
/// the front for it.
struct TaskGuard<F: Front>(Rc<F>);

impl<F: Front> TaskGuard<F> {
    fn new(front: &Rc<F>) -> Self {
        let gate = front.gate();
        gate.tasks.set(gate.tasks.get() + 1);
        Self(Rc::clone(front))
    }
}

impl<F: Front> Drop for TaskGuard<F> {
    fn drop(&mut self) {
        let gate = self.0.gate();
        gate.tasks.set(gate.tasks.get() - 1);
        gate.task_ended.notify(usize::MAX);
    }
}

/// Counts a connection as open until it is dropped.
pub(crate) struct OpenGuard<'a>(&'a Cell<usize>);

impl<'a> OpenGuard<'a> {
    pub fn new(open: &'a Cell<usize>) -> Self {
        open.set(open.get() + 1);
        Self(open)
    }
}

impl Drop for OpenGuard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// A protocol's server end of one connection, as a sans-IO state machine.
pub(crate) trait Session {
    /// Why the server ends a connection.
    type Reason;

    fn push(&mut self, bytes: &[u8]);
    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered.
    fn close(&mut self, reason: Self::Reason);
    fn drain_output(&mut self, out: &mut Vec<u8>);
    fn wants_input(&self) -> bool;
    fn is_finished(&self) -> bool;
    /// Reads the end of the client's stream, returning why it was cut short
    /// if it was.
    fn eof(&mut self) -> Result<(), String>;
}

/// One open connection, shared by the tasks that serve it and by the front,
/// which may close it.
pub(crate) struct Connection<S> {
    pub server: RefCell<S>,
    transport: RefCell<Transport>,
    /// Handshake message 2, until the first write sends it with the server's
    /// first frame.
    reply: RefCell<Option<Vec<u8>>>,
    /// Bytes of frames being written: reading pauses while they are more
    /// than a message, as answers queued behind them would be.
    sending: Cell<usize>,
    /// Notified when the server may want input again.
    pub readable: Event,
    /// Notified when the server may have output, or have finished.
    pub writable: Event,
}

impl<S: Session> Connection<S> {
    pub fn new(server: S, transport: Transport, reply: Vec<u8>) -> Self {
        Self {
            server: RefCell::new(server),
            transport: RefCell::new(transport),
            reply: RefCell::new(Some(reply)),
            sending: Cell::new(0),
            readable: Event::new(),
            writable: Event::new(),
        }
    }

    /// Wakes the tasks serving the connection, as after its server changed.
    pub fn wake(&self) {
        self.readable.notify(usize::MAX);
        self.writable.notify(usize::MAX);
    }

    /// Ends the connection with `reason` once it has answered what it read.
    pub fn close(&self, reason: S::Reason) {
        self.server.borrow_mut().close(reason);
        self.wake();
    }

    fn wants_input(&self) -> bool {
        self.sending.get() <= MAX_MESSAGE && self.server.borrow().wants_input()
    }

    /// Reads requests while the server wants them, calling `take` before
    /// every read to take every request the server has read whole: requests
    /// can arrive faster than the cap admits them, so some stay buffered until
    /// answers make room, and a client that sent its last requests and its
    /// end would otherwise wait forever for answers to requests never taken.
    pub async fn read(
        &self,
        identity: IdentityId,
        mut reader: impl AsyncRead,
        mut take: impl FnMut(),
    ) -> io::Result<()> {
        let mut chunk = Vec::with_capacity(READ_CHUNK);
        let mut data = Vec::new();
        loop {
            take();
            self.writable.notify(usize::MAX);
            if self.server.borrow().is_finished() {
                return Ok(());
            }
            if !self.wants_input() {
                let readable = self.readable.listen();
                let waits = !self.wants_input() && !self.server.borrow().is_finished();
                if waits {
                    readable.await;
                }
                continue;
            }
            chunk.clear();
            let BufResult(read, back) = reader.read(chunk).await;
            chunk = back;
            if read? == 0 {
                if let Err(error) = self.transport.borrow().end() {
                    debug!(?identity, %error, "connection cut inside a frame");
                }
                if let Err(error) = self.server.borrow_mut().eof() {
                    debug!(?identity, %error, "connection cut short");
                }
                self.writable.notify(usize::MAX);
                return Ok(());
            }
            data.clear();
            {
                let mut transport = self.transport.borrow_mut();
                transport.push(&chunk);
                if let Err(error) = transport.open(&mut data) {
                    debug!(?identity, %error, "a frame failed");
                    return Err(io::Error::other(error));
                }
            }
            self.server.borrow_mut().push(&data);
        }
    }

    /// Writes the server's output, sealed into frames, until it finishes,
    /// then shuts `writer`. Fails once one write takes longer than
    /// `timeout`, as for a client that stopped reading.
    pub async fn write(&self, mut writer: impl AsyncWrite, timeout: Duration) -> io::Result<()> {
        let mut plaintext = Vec::new();
        let mut batch = Vec::new();
        loop {
            let writable = self.writable.listen();
            if let Some(reply) = self.reply.borrow_mut().take() {
                batch = reply;
            }
            let finished = {
                let mut server = self.server.borrow_mut();
                server.drain_output(&mut plaintext);
                server.is_finished()
            };
            if !plaintext.is_empty() {
                self.readable.notify(usize::MAX);
                self.transport
                    .borrow_mut()
                    .seal(&plaintext, &mut batch)
                    .map_err(io::Error::other)?;
                plaintext.clear();
                plaintext.shrink_to(KEPT_CAPACITY);
            }
            let wrote = !batch.is_empty();
            if wrote {
                self.sending.set(batch.len());
                let BufResult(written, back) =
                    compio::time::timeout(timeout, writer.write_all(batch))
                        .await
                        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?;
                batch = back;
                written?;
                batch.clear();
                batch.shrink_to(KEPT_CAPACITY);
                self.sending.set(0);
                self.readable.notify(usize::MAX);
            }
            if finished {
                return writer.shutdown().await;
            }
            if !wrote {
                writable.await;
            }
        }
    }
}
