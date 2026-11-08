use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::future::{Either, join3, select};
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
}

impl Default for Config {
    fn default() -> Self {
        Self {
            line_ceiling: Self::default_line_ceiling(),
            max_in_flight: Self::default_max_in_flight(),
            memory_budget: Self::default_memory_budget(),
            max_connections: Self::default_max_connections(),
            retry_after: Self::default_retry_after(),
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
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("ingest.line_ceiling, max_in_flight and max_connections must be more than zero")]
    Zero,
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
        if config.line_ceiling == 0 || config.max_in_flight == 0 || config.max_connections == 0 {
            return Err(ConfigError::Zero);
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
        })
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
        let (mut reader, writer) = stream.split();
        let established = {
            let handshake = pin!(self.handshake(&mut reader));
            let deadline = pin!(compio::time::sleep_until(deadline));
            match select(handshake, deadline).await {
                Either::Left((established, _)) => established?,
                Either::Right(((), _)) => None,
            }
        };
        let Some((identity, transport, reply)) = established else {
            return Ok(());
        };
        let connection = Rc::new(Connection {
            server: RefCell::new(IngestServer::new(self.hello, Rc::clone(&self.budget))),
            transport: RefCell::new(transport),
            reply: RefCell::new(Some(reply)),
            readable: Signal::default(),
            writable: Signal::default(),
        });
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
            let Hello::Arrived { key, timestamp } = handshake.hello() else {
                continue;
            };
            let hello = acl::Hello {
                key: PublicKey(key),
                timestamp,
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
        connection.writable.notify();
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
                connection.readable.wait().await;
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
                connection.writable.notify();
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
        connection.writable.notify();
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
    readable: Signal,
    /// Notified when the server may have output, or have finished.
    writable: Signal,
}

impl Connection {
    fn close(&self, reason: Reason) {
        self.server.borrow_mut().close(reason);
        self.readable.notify();
        self.writable.notify();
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
            self.readable.notify();
            self.writable.notify();
        }
    }

    /// Writes the server's output, sealed into frames, until it finishes,
    /// then shuts `writer`.
    async fn write(&self, mut writer: impl AsyncWrite) -> io::Result<()> {
        let mut plaintext = Vec::new();
        let mut batch = Vec::new();
        loop {
            self.writable.wait().await;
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
            if !batch.is_empty() {
                let BufResult(written, back) = writer.write_all(batch).await;
                batch = back;
                written?;
                batch.clear();
            }
            if finished {
                return writer.shutdown().await;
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

#[derive(Default)]
struct Signal {
    set: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Signal {
    fn notify(&self) {
        self.set.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                Poll::Ready(())
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}
