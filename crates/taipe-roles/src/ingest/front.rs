use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt::{self, Display};
use std::future::Future;
use std::hash::Hash;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::future::{Either, join3, select};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::{self, Appended, IdentityId, StreamId, TopicId};
use taipe_core::registry::{Access, PublicKey};
use taipe_ipc::Client;
use taipe_wire::ingest::{
    self, AppendFailure, AppendReply, Budget, Failure, HeadReply, IngestServer, Reason, Request,
};
use taipe_wire::noise::{Hello, ServerHandshake, ServerKey, Transport};
use tracing::{debug, warn};

use super::{Append, AppendError, Head, Ingest, LogError};
use crate::acl::{self, Acl, AclError, Authorize};

const READ_CHUNK: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Longest line in bytes a collector may send whole; longer ones arrive as
    /// stubs.
    #[serde(default = "Config::default_line_ceiling")]
    pub line_ceiling: u64,
    /// Requests of one connection read and not yet answered, past which the
    /// front stops reading it.
    #[serde(default = "Config::default_max_in_flight")]
    pub max_in_flight: u32,
    /// Bytes the front holds for requests in flight on every connection
    /// together; a request that would take more is refused as busy.
    #[serde(default = "Config::default_memory_budget")]
    pub memory_budget: u64,
    /// Connections served at once; a collector past them is told to come back
    /// once its handshake is done.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: usize,
    /// About how long a collector refused as busy waits before trying again,
    /// such as `5s`.
    #[serde(
        default = "Config::default_retry_after",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub retry_after: Duration,
    /// How long a stopping front waits for its connections to finish what
    /// they read before it drops them, such as `10s`.
    #[serde(
        default = "Config::default_drain_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub drain_timeout: Duration,
    /// Handshakes in progress at once, past which the front stops accepting.
    #[serde(default = "Config::default_max_handshakes")]
    pub max_handshakes: usize,
    /// Handshakes in progress at once from one source, past which a new
    /// connection from it is closed unread. Over TCP a source is an IPv4
    /// address or an IPv6 /64.
    #[serde(default = "Config::default_max_handshakes_per_source")]
    pub max_handshakes_per_source: usize,
    /// The least time a connection is given for its handshake, such as `30s`.
    /// The time itself is drawn once per server, between this and the most.
    #[serde(
        default = "Config::default_handshake_timeout_min",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_min: Duration,
    /// The most time a connection is given for its handshake, such as `90s`.
    #[serde(
        default = "Config::default_handshake_timeout_max",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_max: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            line_ceiling: Self::default_line_ceiling(),
            max_in_flight: Self::default_max_in_flight(),
            memory_budget: Self::default_memory_budget(),
            max_connections: Self::default_max_connections(),
            retry_after: Self::default_retry_after(),
            drain_timeout: Self::default_drain_timeout(),
            max_handshakes: Self::default_max_handshakes(),
            max_handshakes_per_source: Self::default_max_handshakes_per_source(),
            handshake_timeout_min: Self::default_handshake_timeout_min(),
            handshake_timeout_max: Self::default_handshake_timeout_max(),
        }
    }
}

impl Config {
    fn default_line_ceiling() -> u64 {
        1 << 20
    }

    fn default_max_in_flight() -> u32 {
        32
    }

    fn default_memory_budget() -> u64 {
        256 << 20
    }

    fn default_max_connections() -> usize {
        4096
    }

    fn default_retry_after() -> Duration {
        Duration::from_secs(5)
    }

    fn default_drain_timeout() -> Duration {
        Duration::from_secs(10)
    }

    fn default_max_handshakes() -> usize {
        1024
    }

    fn default_max_handshakes_per_source() -> usize {
        16
    }

    fn default_handshake_timeout_min() -> Duration {
        Duration::from_secs(30)
    }

    fn default_handshake_timeout_max() -> Duration {
        Duration::from_secs(90)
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

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(
        "ingest.line_ceiling, max_in_flight, max_connections, max_handshakes and \
         max_handshakes_per_source must be more than zero"
    )]
    Zero,
    #[error("ingest.handshake_timeout_min must not be longer than handshake_timeout_max")]
    HandshakeTimeout,
    #[error("ingest.memory_budget must hold at least a whole window of the largest appends")]
    BudgetTooSmall,
}

/// Serves collectors' connections, passing their requests to the ingest
/// worker once its ACL server allows them.
pub struct Front {
    hello: ingest::Hello,
    key: ServerKey,
    acl: Client<Acl>,
    worker: Client<Ingest>,
    budget: Rc<Budget>,
    max_connections: usize,
    /// Connections past their handshake, fenced ones still draining among
    /// them.
    open: Cell<usize>,
    connections: RefCell<HashMap<IdentityId, (u64, Rc<Connection>)>>,
    next_serial: Cell<u64>,
    handshake_timeout: Duration,
    max_handshakes: usize,
    max_handshakes_per_source: usize,
    drain_timeout: Duration,
    /// Fired when the front stops: handshakes in progress end, and a
    /// connection that completes one is closed at once.
    stopping: Latch,
    /// Fired when the drain times out: every connection ends where it is.
    aborting: Latch,
    /// Connections the accept loop serves, until each task ends.
    tasks: Cell<usize>,
    task_ended: Event,
}

impl Front {
    /// Names the listener in the Noise prologue.
    pub const SERVICE: &str = "ingest";

    /// # Errors
    ///
    /// Returns [`ConfigError::Zero`] if the ceiling or a cap is zero, and
    /// [`ConfigError::BudgetTooSmall`] if the memory budget cannot hold one
    /// connection's window of appends as long as the ceiling, which would turn
    /// a lone collector away.
    pub fn new(
        config: Config,
        key: ServerKey,
        acl: Client<Acl>,
        worker: Client<Ingest>,
    ) -> Result<Self, ConfigError> {
        if config.line_ceiling == 0
            || config.max_in_flight == 0
            || config.max_connections == 0
            || config.max_handshakes == 0
            || config.max_handshakes_per_source == 0
        {
            return Err(ConfigError::Zero);
        }
        if config.handshake_timeout_min > config.handshake_timeout_max {
            return Err(ConfigError::HandshakeTimeout);
        }
        if config.memory_budget
            < config
                .line_ceiling
                .saturating_mul(config.max_in_flight.into())
        {
            return Err(ConfigError::BudgetTooSmall);
        }
        Ok(Self {
            hello: ingest::Hello {
                line_ceiling: config.line_ceiling,
                max_in_flight: config.max_in_flight,
            },
            key,
            acl,
            worker,
            budget: Budget::new(config.memory_budget, config.retry_after),
            max_connections: config.max_connections,
            open: Cell::new(0),
            connections: RefCell::default(),
            next_serial: Cell::new(0),
            handshake_timeout: config.handshake_timeout(),
            max_handshakes: config.max_handshakes,
            max_handshakes_per_source: config.max_handshakes_per_source,
            drain_timeout: config.drain_timeout,
            stopping: Latch::default(),
            aborting: Latch::default(),
            tasks: Cell::new(0),
            task_ended: Event::new(),
        })
    }

    /// Accepts connections on `listener` and serves each on a task of its own,
    /// until `stop` resolves.
    ///
    /// Each gets the server's handshake timeout from when it is accepted. At
    /// the cap on handshakes in progress the front stops accepting, so that
    /// new connections wait in the listener's backlog holding nothing; past
    /// the cap for one source a new connection from it is closed before
    /// anything is read from it, which tells a prober only that it opened too
    /// many.
    pub async fn run<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>) {
        let handshakes = Rc::new(Handshakes::<L::Peer> {
            max_per_source: self.max_handshakes_per_source,
            count: Cell::new(0),
            by_source: RefCell::default(),
            ended: Event::new(),
        });
        let mut stop = pin!(stop);
        loop {
            while handshakes.count.get() >= self.max_handshakes {
                let ended = handshakes.ended.listen();
                if handshakes.count.get() < self.max_handshakes {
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
                    compio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let Some(slot) = HandshakeSlot::take(&handshakes, source.clone()) else {
                debug!(%source, "too many handshakes from one source");
                continue;
            };
            let deadline = Instant::now() + self.handshake_timeout;
            let task = TaskGuard::new(self);
            compio::runtime::spawn(async move {
                if let Err(error) = task.0.serve_counted(stream, deadline, Some(slot)).await {
                    debug!(%source, %error, "connection failed");
                }
            })
            .detach();
        }
    }

    /// Stops the accept loop's connections: those shaking hands close at once,
    /// the others end once they have answered what they read. Those still
    /// open after the drain timeout are dropped where they are. Returns once
    /// none is left.
    async fn drain(&self) {
        self.stopping.fire();
        self.close_all(Reason::Shutdown);
        let mut drained = pin!(compio::time::sleep(self.drain_timeout));
        loop {
            let ended = self.task_ended.listen();
            if self.tasks.get() == 0 {
                return;
            }
            if let Either::Right(((), _)) = select(pin!(ended), drained.as_mut()).await {
                break;
            }
        }
        warn!(
            connections = self.tasks.get(),
            "dropping connections still open after the drain timeout"
        );
        self.aborting.fire();
        while self.tasks.get() > 0 {
            let ended = self.task_ended.listen();
            if self.tasks.get() > 0 {
                ended.await;
            }
        }
    }

    /// Serves a connection on `stream` until it ends. Its handshake must
    /// complete by `deadline`, or the connection closes as it would after a
    /// bad hello; once it does, the identity's older connection, if one is
    /// open, is fenced.
    ///
    /// The stream's halves must make progress independently, as those of
    /// `UnixStream` and `TcpStream` do.
    ///
    /// # Errors
    ///
    /// Returns the stream's error if it fails, and an error if the session
    /// fails after its handshake.
    pub async fn serve<S>(&self, stream: S, deadline: Instant) -> io::Result<()>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead,
        S::WriteHalf: AsyncWrite,
    {
        self.serve_counted::<S, ()>(stream, deadline, None).await
    }

    /// Serves as [`serve`](Self::serve) does, counting the connection among
    /// the handshakes in progress through `slot` until its handshake ends.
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
        match select(served, pin!(self.aborting.fired())).await {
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
        let (mut reader, writer) = stream.split();
        let established = {
            let handshake = pin!(self.handshake(&mut reader));
            let timeout = pin!(compio::time::sleep_until(deadline));
            let stopped = pin!(self.stopping.fired());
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
        let connection = Rc::new(Connection {
            server: RefCell::new(IngestServer::new(self.hello, Rc::clone(&self.budget))),
            transport: RefCell::new(transport),
            reply: RefCell::new(Some(reply)),
            readable: Event::new(),
            writable: Event::new(),
        });
        if self.stopping.is_fired() {
            connection.close(Reason::Shutdown);
            return self.drive(identity, &connection, reader, writer).await;
        }
        if self.open.get() >= self.max_connections {
            debug!(?identity, "connection turned away");
            connection.close(Reason::Busy {
                retry_after_ms: self.budget.retry_after_ms(),
            });
            return self.drive(identity, &connection, reader, writer).await;
        }
        self.open.set(self.open.get() + 1);
        let _open = OpenGuard(&self.open);
        let serial = self.next_serial.replace(self.next_serial.get() + 1);
        let fenced = self
            .connections
            .borrow_mut()
            .insert(identity, (serial, Rc::clone(&connection)));
        if let Some((_, fenced)) = fenced {
            debug!(?identity, "connection fenced");
            fenced.close(Reason::Fenced);
        }
        let served = self.drive(identity, &connection, reader, writer).await;
        let mut connections = self.connections.borrow_mut();
        if connections
            .get(&identity)
            .is_some_and(|(open, _)| *open == serial)
        {
            connections.remove(&identity);
        }
        served
    }

    /// Ends every open connection with `reason` once it has answered what it
    /// read.
    pub fn close_all(&self, reason: Reason) {
        for (_, connection) in self.connections.borrow().values() {
            connection.close(reason);
        }
    }

    /// Reads the client's hello and, if its ACL server allows the key and
    /// clock, returns the identity with the transport and message 2. A hello
    /// that is bad or refused gets no reply: everything after it is read and
    /// discarded until the client hangs up, when this returns `None`.
    async fn handshake(
        &self,
        reader: &mut impl AsyncRead,
    ) -> io::Result<Option<(IdentityId, Transport, Vec<u8>)>> {
        let mut handshake = ServerHandshake::new(Self::SERVICE, &self.key);
        let mut chunk = Vec::with_capacity(READ_CHUNK);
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

    async fn drive(
        &self,
        identity: IdentityId,
        connection: &Connection,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (authorizing, authorized) = mpsc::unbounded();
        let (answering, answers) = mpsc::unbounded();
        connection.writable.notify(usize::MAX);
        let work = async {
            let (read, (), ()) = join3(
                self.read(identity, connection, reader, authorizing),
                self.call_worker(identity, authorized, answering),
                connection.answer(answers),
            )
            .await;
            read
        };
        let writing = pin!(connection.write(writer));
        match select(writing, pin!(work)).await {
            Either::Left((written, _)) => written,
            Either::Right((Err(error), _)) => Err(error),
            Either::Right((Ok(()), writing)) => writing.await,
        }
    }

    /// Reads requests while the connection wants them, and asks the ACL server
    /// about each as it arrives.
    async fn read(
        &self,
        identity: IdentityId,
        connection: &Connection,
        mut reader: impl AsyncRead,
        authorizing: mpsc::UnboundedSender<Authorizing>,
    ) -> io::Result<()> {
        let mut chunk = Vec::with_capacity(READ_CHUNK);
        let mut data = Vec::new();
        loop {
            self.take_requests(identity, connection, &authorizing);
            if connection.server.borrow().is_finished() {
                return Ok(());
            }
            if !connection.server.borrow().wants_input() {
                let readable = connection.readable.listen();
                let waits = {
                    let server = connection.server.borrow();
                    !server.wants_input() && !server.is_finished()
                };
                if waits {
                    readable.await;
                }
                continue;
            }
            chunk.clear();
            let BufResult(read, back) = reader.read(chunk).await;
            chunk = back;
            if read? == 0 {
                let ended = connection.transport.borrow().end();
                if let Err(error) = ended.map_err(io::Error::other).and_then(|()| {
                    connection
                        .server
                        .borrow_mut()
                        .eof()
                        .map_err(io::Error::other)
                }) {
                    debug!(?identity, %error, "connection cut short");
                }
                connection.writable.notify(usize::MAX);
                return Ok(());
            }
            data.clear();
            {
                let mut transport = connection.transport.borrow_mut();
                transport.push(&chunk);
                if let Err(error) = transport.open(&mut data) {
                    debug!(?identity, %error, "a frame failed");
                    return Err(io::Error::other(error));
                }
            }
            connection.server.borrow_mut().push(&data);
        }
    }

    /// Takes every request the server has read whole, asking the ACL server
    /// about each. Requests arrive faster than the cap admits them, so some
    /// stay buffered until answers make room; this runs before every read of
    /// the socket, or a collector that sent its last requests and its `End`
    /// would wait forever for answers to requests the server never took.
    fn take_requests(
        &self,
        identity: IdentityId,
        connection: &Connection,
        authorizing: &mpsc::UnboundedSender<Authorizing>,
    ) {
        let mut server = connection.server.borrow_mut();
        loop {
            match server.next_request(Instant::now()) {
                Ok(Some(request)) => {
                    let call = self.acl.call(Authorize {
                        identity,
                        access: Access::Write,
                    });
                    let acl = Box::pin(async move {
                        call.await
                            .map_err(Unauthorized::Unanswered)?
                            .map_err(Unauthorized::Refused)
                    });
                    let _ = authorizing.unbounded_send(Authorizing { acl, request });
                }
                Ok(None) => break,
                Err(error) => {
                    debug!(?identity, %error, "collector broke the protocol");
                    break;
                }
            }
        }
        connection.writable.notify(usize::MAX);
    }

    /// Hands each request, once allowed, to the worker in the order it was
    /// read, so that pipelined appends reach the log in the order sent.
    async fn call_worker(
        &self,
        identity: IdentityId,
        mut authorized: mpsc::UnboundedReceiver<Authorizing>,
        answering: mpsc::UnboundedSender<Pending>,
    ) {
        while let Some(Authorizing { acl, request }) = authorized.next().await {
            let topic = acl.await;
            let pending: Pending = match (topic, request) {
                (Err(error), Request::Head { reply, .. }) => {
                    let (failure, close) = error.failure(identity);
                    Box::pin(async move { (Answer::Head(reply, Err(failure)), close) })
                }
                (Err(error), Request::Append { reply, .. }) => {
                    let (failure, close) = error.failure(identity);
                    Box::pin(async move { (Answer::Append(reply, Err(failure.into())), close) })
                }
                (Ok(topic), Request::Head { path, reply }) => {
                    let call = self.worker.call(Head {
                        topic,
                        stream: StreamId::new(identity, path),
                    });
                    Box::pin(async move { Answer::head(reply, topic, call.await) })
                }
                (
                    Ok(topic),
                    Request::Append {
                        path,
                        append,
                        reply,
                    },
                ) => {
                    let call = self.worker.call(Append {
                        topic,
                        stream: StreamId::new(identity, path),
                        append,
                    });
                    Box::pin(async move { Answer::append(reply, topic, call.await) })
                }
            };
            let _ = answering.unbounded_send(pending);
        }
    }
}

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
struct HandshakeSlot<P: Hash + Eq> {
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

/// A flag that, once fired, stays fired, and wakes whoever waits for it.
#[derive(Default)]
struct Latch {
    fired: Cell<bool>,
    event: Event,
}

impl Latch {
    fn fire(&self) {
        self.fired.set(true);
        self.event.notify(usize::MAX);
    }

    fn is_fired(&self) -> bool {
        self.fired.get()
    }

    async fn fired(&self) {
        let fired = self.event.listen();
        if !self.fired.get() {
            fired.await;
        }
    }
}

/// Counts a connection task of the accept loop until the task ends, holding
/// the front for it.
struct TaskGuard(Rc<Front>);

impl TaskGuard {
    fn new(front: &Rc<Front>) -> Self {
        front.tasks.set(front.tasks.get() + 1);
        Self(Rc::clone(front))
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.tasks.set(self.0.tasks.get() - 1);
        self.0.task_ended.notify(usize::MAX);
    }
}

/// Counts a connection as open until it is dropped.
struct OpenGuard<'a>(&'a Cell<usize>);

impl Drop for OpenGuard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

/// One open connection, shared by the tasks that serve it and by the front,
/// which may close it.
struct Connection {
    server: RefCell<IngestServer>,
    transport: RefCell<Transport>,
    /// Handshake message 2, until the first write sends it with the server's
    /// first frame.
    reply: RefCell<Option<Vec<u8>>>,
    /// Notified when the server may want input again.
    readable: Event,
    /// Notified when the server may have output, or have finished.
    writable: Event,
}

impl Connection {
    fn close(&self, reason: Reason) {
        self.server.borrow_mut().close(reason);
        self.readable.notify(usize::MAX);
        self.writable.notify(usize::MAX);
    }

    /// Gives the server each answer in the order of the requests.
    async fn answer(&self, mut answers: mpsc::UnboundedReceiver<Pending>) {
        while let Some(pending) = answers.next().await {
            let (answer, close) = pending.await;
            let mut server = self.server.borrow_mut();
            match answer {
                Answer::Head(reply, answer) => server.answer_head(reply, answer),
                Answer::Append(reply, answer) => server.answer_append(reply, answer),
            }
            if let Some(reason) = close {
                server.close(reason);
            }
            self.readable.notify(usize::MAX);
            self.writable.notify(usize::MAX);
        }
    }

    /// Writes the server's output, sealed into frames, until it finishes,
    /// then shuts `writer`.
    async fn write(&self, mut writer: impl AsyncWrite) -> io::Result<()> {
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
                self.transport
                    .borrow_mut()
                    .seal(&plaintext, &mut batch)
                    .map_err(io::Error::other)?;
                plaintext.clear();
            }
            let wrote = !batch.is_empty();
            if wrote {
                let BufResult(written, back) = writer.write_all(batch).await;
                batch = back;
                written?;
                batch.clear();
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

struct Authorizing {
    acl: Pin<Box<dyn Future<Output = Result<TopicId, Unauthorized>>>>,
    request: Request,
}

/// The answer to one request, once the worker gives it, and whether the
/// connection ends after it.
type Pending = Pin<Box<dyn Future<Output = (Answer, Option<Reason>)>>>;

enum Answer {
    Head(HeadReply, Result<Option<log::Head>, Failure>),
    Append(AppendReply, Result<Appended, AppendFailure>),
}

impl Answer {
    /// Returns the answer to a head request from what the worker said about
    /// `topic`, and whether the connection ends after it.
    fn head(
        reply: HeadReply,
        topic: TopicId,
        answer: Result<Result<Option<log::Head>, LogError>, taipe_ipc::Error>,
    ) -> (Self, Option<Reason>) {
        let (answer, close) = match answer {
            Ok(Ok(head)) => (Ok(head), None),
            Ok(Err(error)) => error.failure(topic),
            Err(error) => Self::worker_failed(&error),
        };
        (Self::Head(reply, answer), close)
    }

    /// Returns the answer to an append from what the worker said about
    /// `topic`, and whether the connection ends after it.
    fn append(
        reply: AppendReply,
        topic: TopicId,
        answer: Result<Result<Appended, AppendError>, taipe_ipc::Error>,
    ) -> (Self, Option<Reason>) {
        let (answer, close) = match answer {
            Ok(Ok(appended)) => (Ok(appended), None),
            Ok(Err(AppendError::Corrupt(corrupt))) => (Err(AppendFailure::Corrupt(corrupt)), None),
            Ok(Err(AppendError::Log(error))) => {
                let (failure, close) = error.failure(topic);
                (failure.map_err(AppendFailure::from), close)
            }
            Ok(Err(error @ AppendError::InvalidStub { .. })) => {
                warn!(?topic, %error, "the worker refused a stub the front let through");
                (Err(Failure::Unavailable.into()), None)
            }
            Err(error) => {
                let (failure, close) = Self::worker_failed(&error);
                (failure.map_err(AppendFailure::from), close)
            }
        };
        (Self::Append(reply, answer), close)
    }

    fn worker_failed<T>(error: &taipe_ipc::Error) -> (Result<T, Failure>, Option<Reason>) {
        warn!(%error, "the ingest worker did not answer");
        (Err(Failure::Unavailable), Some(Reason::Shutdown))
    }
}

impl LogError {
    /// Returns the failure that answers a request about `topic`, and whether
    /// the connection ends after it.
    fn failure<T>(&self, topic: TopicId) -> (Result<T, Failure>, Option<Reason>) {
        match self {
            Self::UnknownTopic => {
                debug!(?topic, error = %self, "request refused");
                (Err(Failure::Denied), Some(Reason::Denied))
            }
            Self::Storage(_) => (Err(Failure::Unavailable), None),
        }
    }
}

/// Why a request was not allowed.
enum Unauthorized {
    Refused(AclError),
    Unanswered(taipe_ipc::Error),
}

impl Unauthorized {
    /// Returns the failure that answers the request, and whether the
    /// connection ends after it.
    fn failure(self, identity: IdentityId) -> (Failure, Option<Reason>) {
        match self {
            Self::Refused(AclError::Denied(denied)) => {
                debug!(?identity, %denied, "request refused");
                (Failure::Denied, Some(Reason::Denied))
            }
            Self::Refused(AclError::Storage(_)) => (Failure::Unavailable, None),
            Self::Unanswered(error) => {
                warn!(%error, "the ACL server did not answer");
                (Failure::Unavailable, Some(Reason::Shutdown))
            }
        }
    }
}
