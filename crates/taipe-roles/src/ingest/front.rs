use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite};
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::future::{Either, join3, select};
use serde::Deserialize;
use taipe_core::log::{self, Appended, IdentityId, StreamId, TopicId};
use taipe_core::registry::Access;
use taipe_ipc::Client;
use taipe_wire::ingest::{
    self, AppendFailure, AppendReply, Budget, Failure, HeadReply, IngestServer, Reason, Request,
};
use taipe_wire::noise::{ServerKey, Transport};
use tracing::{debug, warn};

use super::{Append, AppendError, Head, Ingest, LogError};
use crate::acl::{AclError, Authorize};
use crate::front::{self as shared, Accepting, Connection, Gate, OpenGuard, Session};
pub use crate::front::{Listener, Source};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Longest line in bytes a collector may send whole; longer ones arrive as
    /// stubs.
    #[serde(default = "Config::default_line_ceiling")]
    pub line_ceiling: NonZeroU64,
    /// Requests of one connection read and not yet answered, past which the
    /// front stops reading it.
    #[serde(default = "Config::default_max_in_flight")]
    pub max_in_flight: NonZeroU32,
    /// Bytes the front holds for requests in flight on every connection
    /// together; a request that would take more is refused as busy.
    #[serde(default = "Config::default_memory_budget")]
    pub memory_budget: u64,
    /// Connections served at once; a collector past them is told to come back
    /// once its handshake is done.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: NonZeroUsize,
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
    pub max_handshakes: NonZeroUsize,
    /// Handshakes in progress at once from one source, past which a new
    /// connection from it is closed unread. Over TCP a source is an IPv4
    /// address or an IPv6 /64.
    #[serde(default = "Config::default_max_handshakes_per_source")]
    pub max_handshakes_per_source: NonZeroUsize,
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
    fn default_line_ceiling() -> NonZeroU64 {
        const { NonZeroU64::new(1 << 20).unwrap() }
    }

    fn default_max_in_flight() -> NonZeroU32 {
        const { NonZeroU32::new(32).unwrap() }
    }

    fn default_memory_budget() -> u64 {
        256 << 20
    }

    fn default_max_connections() -> NonZeroUsize {
        const { NonZeroUsize::new(4096).unwrap() }
    }

    fn default_retry_after() -> Duration {
        Duration::from_secs(5)
    }

    fn default_drain_timeout() -> Duration {
        Duration::from_secs(10)
    }

    fn default_max_handshakes() -> NonZeroUsize {
        const { NonZeroUsize::new(1024).unwrap() }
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

    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::HandshakeTimeout`] if the least handshake
    /// timeout exceeds the most, and [`ConfigError::BudgetTooSmall`] if the
    /// memory budget cannot hold one connection's window of appends as long
    /// as the ceiling, which would turn a lone collector away.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.handshake_timeout_min > self.handshake_timeout_max {
            return Err(ConfigError::HandshakeTimeout);
        }
        if self.memory_budget
            < self
                .line_ceiling
                .get()
                .saturating_mul(self.max_in_flight.get().into())
        {
            return Err(ConfigError::BudgetTooSmall);
        }
        Ok(())
    }

    fn accepting(&self) -> Accepting {
        Accepting {
            max_handshakes: self.max_handshakes,
            max_handshakes_per_source: self.max_handshakes_per_source,
            handshake_timeout_min: self.handshake_timeout_min,
            handshake_timeout_max: self.handshake_timeout_max,
            drain_timeout: self.drain_timeout,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("ingest.handshake_timeout_min must not be longer than handshake_timeout_max")]
    HandshakeTimeout,
    #[error("ingest.memory_budget must hold at least a whole window of the largest appends")]
    BudgetTooSmall,
}

/// Serves collectors' connections, passing their requests to the ingest
/// worker once its ACL server allows them.
pub struct Front {
    gate: Gate,
    hello: ingest::Hello,
    worker: Client<Ingest>,
    budget: Rc<Budget>,
    max_connections: usize,
    /// Connections past their handshake, fenced ones still draining among
    /// them.
    open: Cell<usize>,
    connections: RefCell<HashMap<IdentityId, (u64, Rc<IngestConnection>)>>,
    next_serial: Cell<u64>,
}

impl Front {
    /// Names the listener in the Noise prologue.
    pub const SERVICE: &str = "ingest";

    /// Must be called on a compio runtime.
    ///
    /// # Errors
    ///
    /// Returns what [`Config::validate`] returns.
    pub fn new(
        config: Config,
        key: ServerKey,
        acl: Client<crate::acl::Acl>,
        worker: Client<Ingest>,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self {
            gate: Gate::new(Self::SERVICE, key, acl, config.accepting()),
            hello: ingest::Hello {
                line_ceiling: config.line_ceiling.get(),
                max_in_flight: config.max_in_flight.get(),
            },
            worker,
            budget: Budget::new(config.memory_budget, config.retry_after),
            max_connections: config.max_connections.get(),
            open: Cell::new(0),
            connections: RefCell::default(),
            next_serial: Cell::new(0),
        })
    }

    /// Accepts connections on `listener` and serves each on a task of its own,
    /// until `stop` resolves. Then it ends every connection as the server
    /// shuts down, and returns once they have drained or the drain timeout
    /// dropped them.
    ///
    /// Each gets the server's handshake timeout from when it is accepted. At
    /// the cap on handshakes in progress the front stops accepting, so that
    /// new connections wait in the listener's backlog holding nothing; past
    /// the cap for one source a new connection from it is closed before
    /// anything is read from it, which tells a prober only that it opened too
    /// many.
    pub async fn run<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>) {
        shared::run(self, listener, stop).await;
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
        shared::serve(self, stream, deadline).await
    }

    /// Ends every open connection with `reason` once it has answered what it
    /// read.
    pub fn close_all(&self, reason: Reason) {
        for (_, connection) in self.connections.borrow().values() {
            close(connection, reason);
        }
    }

    async fn drive(
        &self,
        identity: IdentityId,
        connection: &Connection<IngestServer>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (authorizing, authorized) = mpsc::unbounded();
        let (answering, answers) = mpsc::unbounded();
        connection.writable.notify(usize::MAX);
        let work = async {
            let read = connection.read(identity, reader, move || {
                self.take_requests(identity, connection, &authorizing);
            });
            let (read, (), ()) = join3(
                read,
                self.call_worker(identity, authorized, answering),
                answer(connection, answers),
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

    /// Takes every request the server has read whole, asking the ACL server
    /// about each as it arrives, so the questions overlap.
    fn take_requests(
        &self,
        identity: IdentityId,
        connection: &Connection<IngestServer>,
        authorizing: &mpsc::UnboundedSender<Authorizing>,
    ) {
        let mut server = connection.server.borrow_mut();
        loop {
            match server.next_request(Instant::now()) {
                Ok(Some(request)) => {
                    let call = self.gate.acl().call(Authorize {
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

impl shared::Front for Front {
    fn gate(&self) -> &Gate {
        &self.gate
    }

    async fn established(
        &self,
        identity: IdentityId,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let session = IngestServer::new(self.hello, Rc::clone(&self.budget));
        let connection = Rc::new(Connection::new(session, transport, reply));
        if self.gate.is_stopping() {
            close(&connection, Reason::Shutdown);
            return self.drive(identity, &connection, reader, writer).await;
        }
        if self.open.get() >= self.max_connections {
            debug!(?identity, "connection turned away");
            close(
                &connection,
                Reason::Busy {
                    retry_after_ms: self.budget.retry_after_ms(),
                },
            );
            return self.drive(identity, &connection, reader, writer).await;
        }
        let _open = OpenGuard::new(&self.open);
        let serial = self.next_serial.replace(self.next_serial.get() + 1);
        let fenced = self
            .connections
            .borrow_mut()
            .insert(identity, (serial, Rc::clone(&connection)));
        if let Some((_, fenced)) = fenced {
            debug!(?identity, "connection fenced");
            close(&fenced, Reason::Fenced);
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

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

impl Session for IngestServer {
    fn push(&mut self, bytes: &[u8]) {
        IngestServer::push(self, bytes);
    }

    fn drain_output(&mut self, out: &mut Vec<u8>) {
        IngestServer::drain_output(self, out);
    }

    fn wants_input(&self) -> bool {
        IngestServer::wants_input(self)
    }

    fn is_finished(&self) -> bool {
        IngestServer::is_finished(self)
    }

    fn eof(&mut self) -> Result<(), String> {
        IngestServer::eof(self).map_err(|error| error.to_string())
    }
}

type IngestConnection = Connection<IngestServer>;

fn close(connection: &Connection<IngestServer>, reason: Reason) {
    connection.server.borrow_mut().close(reason);
    connection.wake();
}

/// Gives the server each answer in the order of the requests.
async fn answer(
    connection: &Connection<IngestServer>,
    mut answers: mpsc::UnboundedReceiver<Pending>,
) {
    while let Some(pending) = answers.next().await {
        let (answer, close) = pending.await;
        {
            let mut server = connection.server.borrow_mut();
            match answer {
                Answer::Head(reply, answer) => server.answer_head(reply, answer),
                Answer::Append(reply, answer) => server.answer_append(reply, answer),
            }
            if let Some(reason) = close {
                server.close(reason);
            }
        }
        connection.wake();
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
