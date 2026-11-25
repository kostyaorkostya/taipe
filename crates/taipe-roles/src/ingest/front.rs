use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::io::{AsyncRead, AsyncWrite};
use compio::runtime::JoinHandle;
use futures_channel::{mpsc, oneshot};
use futures_util::future::{Either, join3, select};
use futures_util::{FutureExt, StreamExt};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::{self, Appended, IdentityId, TopicId, Trainable};
use taipe_ipc::{Client, Method};
use taipe_wire::auth::{ConnectionId, Forwarded, Voucher};
use taipe_wire::ingest::{
    self, AppendFailure, AppendReply, Budget, Failure, HeadReply, IngestServer, Reason, Request,
};
use taipe_wire::noise::{KEY_LEN, Transport};
use tracing::{debug, warn};

use super::schedule::Scheduler;
use super::train::Training;
use super::{Append, AppendError, Head, HeadError, Ingest, LogError, Stored, Train};
use crate::Unchecked;
use crate::acl::{Authorize, Unauthorized};
use crate::front::{self as shared, Connection, Front as _, Gate, Listed, Recorded, Session};
pub use crate::front::{Accepting, HandshakeTimeout, Listener, Source};
use crate::key_holder::KeyHolder;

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
    /// Connections served at once, not counting those a new connection
    /// fences; a collector past them is told to come back once its handshake
    /// is done. As many fenced connections may still be finishing what they
    /// read; one fenced past them is closed at once.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Connections served at once for one identity, not counting those a
    /// new connection fences.
    #[serde(default = "Config::default_max_connections_per_identity")]
    pub max_connections_per_identity: NonZeroUsize,
    /// About how long a collector refused as busy waits before trying again,
    /// such as `5s`.
    #[serde(
        default = "Config::default_retry_after",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub retry_after: Duration,
    #[serde(default)]
    pub accepting: Accepting,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            line_ceiling: Self::default_line_ceiling(),
            max_in_flight: Self::default_max_in_flight(),
            memory_budget: Self::default_memory_budget(),
            max_connections: Self::default_max_connections(),
            max_connections_per_identity: Self::default_max_connections_per_identity(),
            retry_after: Self::default_retry_after(),
            accepting: Accepting::default(),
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

    fn default_max_connections_per_identity() -> NonZeroUsize {
        NonZeroUsize::MIN
    }

    fn default_retry_after() -> Duration {
        Duration::from_secs(5)
    }

    /// Returns the limits each reply announces.
    #[must_use]
    pub fn limits(&self) -> ingest::Limits {
        ingest::Limits {
            line_ceiling: self.line_ceiling.get(),
            max_in_flight: self.max_in_flight.get(),
        }
    }

    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Accepting`] if the `accepting` section is
    /// refused, and [`ConfigError::BudgetTooSmall`] if the memory budget
    /// cannot hold two connections' windows of the largest requests: alone,
    /// a connection's fair part is half the budget, so a lone collector could
    /// not fill its window, and one request past the budget is refused as
    /// busy every time it is sent.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.accepting.validate()?;
        if self.memory_budget
            < self
                .limits()
                .largest_request()
                .saturating_mul(self.max_in_flight.get().into())
                .saturating_mul(2)
        {
            return Err(ConfigError::BudgetTooSmall);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("ingest.front.{0}")]
    Accepting(#[from] HandshakeTimeout),
    #[error(
        "ingest.front.memory_budget must hold at least two whole windows of the largest requests"
    )]
    BudgetTooSmall,
}

/// Serves collectors' connections, passing their requests, once the ACL
/// server allows them, to the ingest worker in the order a fair scheduler
/// picks.
pub struct Front {
    gate: Gate,
    limits: ingest::Limits,
    work: Rc<Work>,
    budget: Rc<Budget>,
    max_connections: usize,
    /// Connections past their handshake, fenced ones still draining among
    /// them.
    connections: RefCell<HashMap<ConnectionId, Rc<IngestConnection>>>,
    /// Fenced connections still draining.
    draining: Cell<usize>,
    _dispatching: JoinHandle<()>,
}

struct Work {
    worker: Client<Ingest>,
    scheduler: RefCell<Scheduler<Job>>,
    training: RefCell<Training>,
    changed: Event,
}

enum Job {
    Head(Head, oneshot::Sender<Answered<Head>>),
    Append(Append, oneshot::Sender<Answered<Append>>),
    Train(Train),
}

type Answered<M> = Result<<M as Method<Ingest>>::Response, taipe_ipc::Error>;

impl Front {
    /// Starts the task that sends requests to `worker`, so it must be called
    /// on a compio runtime.
    ///
    /// # Errors
    ///
    /// Returns what [`Config::validate`] returns.
    pub fn new(
        config: Config,
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<crate::acl::Acl>,
        worker: Client<Ingest>,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let work = Rc::new(Work {
            worker,
            scheduler: RefCell::new(Scheduler::new(Work::WINDOW)),
            training: RefCell::default(),
            changed: Event::new(),
        });
        let dispatching = compio::runtime::spawn(Rc::clone(&work).dispatch());
        Ok(Self {
            gate: Gate::new(
                keys,
                key_holder,
                acl,
                config.accepting,
                config.max_connections.get(),
            ),
            limits: config.limits(),
            work,
            budget: Budget::new(config.memory_budget, config.retry_after),
            max_connections: config.max_connections.get(),
            connections: RefCell::default(),
            draining: Cell::new(0),
            _dispatching: dispatching,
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
        self.accept_until(listener, stop).await;
    }

    /// Returns how many connections past their handshake the front serves,
    /// fenced ones still draining among them.
    pub fn connections(&self) -> usize {
        self.connections.borrow().len()
    }

    /// Ends every open connection with `reason` once it has answered what it
    /// read.
    pub fn close_all(&self, reason: Reason) {
        for connection in self.connections.borrow().values() {
            connection.close(reason);
        }
    }

    async fn drive(
        &self,
        identity: IdentityId,
        id: ConnectionId,
        connection: &Connection<IngestServer>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (authorizing, authorized) = mpsc::unbounded();
        let (answering, answers) = mpsc::unbounded();
        connection.writable.notify_all();
        let work = async {
            let read = connection.read(identity, reader, move || {
                self.take_requests(identity, id, connection, &authorizing);
            });
            let (read, (), ()) = join3(
                read,
                self.call_worker(identity, authorized, answering),
                connection.answer(answers),
            )
            .await;
            read
        };
        let writing = pin!(connection.write(writer, self.gate.write_timeout()));
        match select(writing, pin!(work)).await {
            Either::Left((written, _)) => written,
            Either::Right((Err(error), _)) => Err(error),
            Either::Right((Ok(()), writing)) => writing.await,
        }
    }

    /// Takes every request the server has read whole, asking the ACL server
    /// for a voucher for each as it arrives, in the order read, so the
    /// questions overlap.
    fn take_requests(
        &self,
        identity: IdentityId,
        id: ConnectionId,
        connection: &Connection<IngestServer>,
        authorizing: &mpsc::UnboundedSender<Authorizing>,
    ) {
        let mut server = connection.server.borrow_mut();
        loop {
            match server.next_request(Instant::now()) {
                Ok(Some(request)) => {
                    let sent = request.sent();
                    let call = self.gate.authorize(Authorize {
                        connection: id,
                        method: sent.method,
                        id: sent.id,
                        hash: sent.hash,
                    });
                    let acl = Box::pin(async move {
                        call.await
                            .map_err(Unvouched::Unanswered)?
                            .map_err(Unvouched::Unauthorized)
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

    /// Queues each request, once its voucher is given, for the worker in the
    /// order it was read, so that pipelined appends reach the log in the
    /// order sent. Once its ACL server refused one, it queues none of those
    /// read after it, which go unanswered with it.
    async fn call_worker(
        &self,
        identity: IdentityId,
        mut authorized: mpsc::UnboundedReceiver<Authorizing>,
        answering: mpsc::UnboundedSender<Pending>,
    ) {
        let mut refused = false;
        while let Some(Authorizing { acl, request }) = authorized.next().await {
            let outcome = if refused {
                Err((None, None))
            } else {
                acl.await.map_err(|error| error.failure(identity))
            };
            refused = matches!(outcome, Err((None, _)));
            let pending: Pending = match (outcome, request) {
                (Err((failure, close)), Request::Head { reply, .. }) => {
                    let answer = Answer::Head(reply, failure.map(Err));
                    Box::pin(async move { (answer, close) })
                }
                (Err((failure, close)), Request::Append { reply, .. }) => {
                    let answer = Answer::Append(reply, failure.map(|failure| Err(failure.into())));
                    Box::pin(async move { (answer, close) })
                }
                (Ok(voucher), Request::Head { path, sent, reply }) => {
                    let topic = voucher.authorized.topic;
                    let flow = (topic, identity, Work::key(&path));
                    let head = Head {
                        forwarded: Forwarded::new(voucher, sent),
                    };
                    let call = self.work.call(flow, reply.cost(), head, Job::Head);
                    Box::pin(async move { Answer::head(reply, topic, call.await) })
                }
                (Ok(voucher), Request::Append { path, sent, reply }) => {
                    let topic = voucher.authorized.topic;
                    let flow = (topic, identity, Work::key(&path));
                    let append = Append {
                        forwarded: Forwarded::new(voucher, sent),
                    };
                    let call = self.work.call(flow, reply.cost(), append, Job::Append);
                    Box::pin(async move {
                        let answer = call
                            .await
                            .map(|stored| stored.map(|stored| stored.appended));
                        Answer::append(reply, topic, answer)
                    })
                }
            };
            let _ = answering.unbounded_send(pending);
        }
    }
}

impl Work {
    /// Calls kept in flight on the worker's channel: one being answered and
    /// one behind it, so that the worker does not wait for the front, while
    /// what waits for its turn waits in the scheduler, which can reorder it,
    /// rather than in the channel.
    const WINDOW: NonZeroUsize = NonZeroUsize::new(2).unwrap();

    /// Keys a stream for the scheduler; two streams sharing a key only share
    /// one order, which keeps each in its own.
    fn key(path: &[u8]) -> u64 {
        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        hasher.finish()
    }

    fn call<M: Method<Ingest>>(
        &self,
        (topic, identity, key): (TopicId, IdentityId, u64),
        cost: u64,
        request: M,
        job: fn(M, oneshot::Sender<Answered<M>>) -> Job,
    ) -> impl Future<Output = Answered<M>> + 'static {
        let (answer, answered) = oneshot::channel();
        self.scheduler
            .borrow_mut()
            .push(topic, identity, key, cost, job(request, answer));
        self.changed.notify_all();
        async move { answered.await.unwrap_or(Err(taipe_ipc::Error::Closed)) }
    }

    fn train(&self, train: Train) {
        let (topic, cost) = (train.topic, train.cost());
        self.scheduler
            .borrow_mut()
            .push_own(topic, cost, Job::Train(train));
        self.changed.notify_all();
    }

    fn observe(&self, topic: TopicId, trainable: Trainable) {
        let next = self.training.borrow_mut().observe(topic, trainable);
        if let Some(train) = next {
            self.train(train);
        }
    }

    fn trained(&self, topic: TopicId, answer: &Answered<Train>) {
        let next = match answer {
            Ok(answer) => self.training.borrow_mut().answered(topic, answer),
            Err(error) => {
                warn!(?topic, %error, "the ingest worker did not answer a training");
                self.training.borrow_mut().trained(topic)
            }
        };
        if let Some(train) = next {
            self.train(train);
        }
    }

    async fn dispatch(self: Rc<Self>) {
        loop {
            let changed = self.changed.listen();
            let next = self.scheduler.borrow_mut().next();
            match next {
                Some((turn, job)) if job.is_abandoned() => {
                    self.scheduler.borrow_mut().skipped(turn);
                }
                Some((turn, job)) => {
                    let sent = job.send(&self);
                    let work = Rc::clone(&self);
                    compio::runtime::spawn(async move {
                        sent.await;
                        work.scheduler.borrow_mut().done(turn);
                        work.changed.notify_all();
                    })
                    .detach();
                }
                None => changed.await,
            }
        }
    }
}

impl Job {
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Head(_, answer) => answer.is_canceled(),
            Self::Append(_, answer) => answer.is_canceled(),
            Self::Train(_) => false,
        }
    }

    /// Reports to `work` even for an append whose connection no longer waits.
    fn send(self, work: &Rc<Work>) -> Pin<Box<dyn Future<Output = ()>>> {
        let (worker, work) = (&work.worker, Rc::clone(work));
        match self {
            Self::Head(request, answer) => Self::forward(worker.call(request), answer),
            Self::Append(request, answer) => {
                let topic = request.forwarded.voucher.authorized.topic;
                let call = worker.call(request).inspect(move |answered| {
                    if let Ok(Ok(Stored {
                        trainable: Some(trainable),
                        ..
                    })) = answered
                    {
                        work.observe(topic, *trainable);
                    }
                });
                Self::forward(call, answer)
            }
            Self::Train(request) => {
                let topic = request.topic;
                Box::pin(
                    worker
                        .call(request)
                        .map(move |answered| work.trained(topic, &answered)),
                )
            }
        }
    }

    fn forward<R: 'static>(
        call: impl Future<Output = R> + 'static,
        answer: oneshot::Sender<R>,
    ) -> Pin<Box<dyn Future<Output = ()>>> {
        Box::pin(async move {
            let _ = answer.send(call.await);
        })
    }
}

impl shared::Front for Front {
    fn gate(&self) -> &Gate {
        &self.gate
    }

    async fn established(
        &self,
        identity: IdentityId,
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        mut writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let session = IngestServer::new(self.limits, Rc::clone(&self.budget));
        let connection = Rc::new(Connection::new(session, transport, reply));
        if self.gate.is_stopping() {
            connection.close(Reason::Shutdown);
            return self
                .drive(identity, recorded.connection(), &connection, reader, writer)
                .await;
        }
        let _listed = Listed::new(&self.connections, recorded.connection(), &connection);
        let driven = {
            let id = recorded.connection();
            let driven = pin!(self.drive(identity, id, &connection, reader, &mut writer));
            match select(pin!(recorded.fenced()), driven).await {
                Either::Left(((), _)) if self.draining.get() >= self.max_connections => None,
                Either::Left(((), driven)) => {
                    let _draining = Draining::new(&self.draining);
                    debug!(?identity, "connection fenced");
                    connection.close(Reason::Fenced);
                    Some(driven.await)
                }
                Either::Right((driven, _)) => Some(driven),
            }
        };
        if let Some(driven) = driven {
            return driven;
        }
        warn!(
            ?identity,
            "a fenced connection past those still finishing what they read is cut short"
        );
        let mut ended = IngestServer::new(self.limits, Rc::clone(&self.budget));
        ended.close(Reason::Fenced);
        connection.cut(ended, writer).await
    }

    async fn busy(
        &self,
        transport: Transport,
        reply: Vec<u8>,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        debug!("connection turned away");
        let session = IngestServer::new(self.limits, Rc::clone(&self.budget));
        let connection = Connection::new(session, transport, reply);
        connection.close(Reason::Busy {
            retry_after_ms: self.budget.retry_after_ms(),
        });
        connection.write(writer, self.gate.write_timeout()).await
    }

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

/// Counts a fenced connection as draining until it is dropped.
struct Draining<'a>(&'a Cell<usize>);

impl<'a> Draining<'a> {
    fn new(draining: &'a Cell<usize>) -> Self {
        draining.set(draining.get() + 1);
        Self(draining)
    }
}

impl Drop for Draining<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

impl Session for IngestServer {
    type Reason = Reason;

    fn push(&mut self, bytes: &[u8]) {
        IngestServer::push(self, bytes);
    }

    fn close(&mut self, reason: Reason) {
        IngestServer::close(self, reason);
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

impl IngestConnection {
    /// Gives the server each answer in the order of the requests.
    async fn answer(&self, mut answers: mpsc::UnboundedReceiver<Pending>) {
        while let Some(pending) = answers.next().await {
            let (answer, close) = pending.await;
            {
                let mut server = self.server.borrow_mut();
                match answer {
                    Answer::Head(reply, Some(answer)) => server.answer_head(reply, answer),
                    Answer::Head(reply, None) => server.abandon_head(reply),
                    Answer::Append(reply, Some(answer)) => server.answer_append(reply, answer),
                    Answer::Append(reply, None) => server.abandon_append(reply),
                }
                if let Some(reason) = close {
                    server.close(reason);
                }
            }
            self.wake();
        }
    }
}

struct Authorizing {
    acl: Pin<Box<dyn Future<Output = Result<Voucher, Unvouched>>>>,
    request: Request,
}

/// The answer to one request, once the worker gives it, and whether the
/// connection ends after it.
type Pending = Pin<Box<dyn Future<Output = (Answer, Option<Reason>)>>>;

/// The answer to one request; `None` for none, and the connection then ends
/// as broken unless it was closed before.
enum Answer {
    Head(HeadReply, Option<Result<Option<log::Head>, Failure>>),
    Append(AppendReply, Option<Result<Appended, AppendFailure>>),
}

impl Answer {
    /// Returns the answer to a head request from what the worker said about
    /// `topic`, and whether the connection ends after it.
    fn head(
        reply: HeadReply,
        topic: TopicId,
        answer: Result<Result<Option<log::Head>, HeadError>, taipe_ipc::Error>,
    ) -> (Self, Option<Reason>) {
        let (answer, close) = match answer {
            Ok(Ok(head)) => (Some(Ok(head)), None),
            Ok(Err(HeadError::Log(error))) => error.failure(topic),
            Ok(Err(HeadError::Unchecked(unchecked))) => unchecked.failure(),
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
            Ok(Ok(appended)) => (Some(Ok(appended)), None),
            Ok(Err(AppendError::Corrupt(corrupt))) => {
                (Some(Err(AppendFailure::Corrupt(corrupt))), None)
            }
            Ok(Err(AppendError::Log(error))) => Self::of_append(error.failure(topic)),
            Ok(Err(AppendError::Unchecked(unchecked))) => Self::of_append(unchecked.failure()),
            Ok(Err(error @ AppendError::InvalidStub { .. })) => {
                warn!(?topic, %error, "the worker refused a stub the front let through");
                (Some(Err(Failure::Unavailable.into())), None)
            }
            Err(error) => Self::of_append(Self::worker_failed(&error)),
        };
        (Self::Append(reply, answer), close)
    }

    /// Returns the answer and close reason of a request as an append's.
    fn of_append(
        (answer, close): (Option<Result<Appended, Failure>>, Option<Reason>),
    ) -> (Option<Result<Appended, AppendFailure>>, Option<Reason>) {
        (
            answer.map(|answer| answer.map_err(AppendFailure::from)),
            close,
        )
    }

    fn worker_failed<T>(error: &taipe_ipc::Error) -> (Option<Result<T, Failure>>, Option<Reason>) {
        warn!(%error, "the ingest worker did not answer");
        (Some(Err(Failure::Unavailable)), Some(Reason::Shutdown))
    }
}

impl LogError {
    /// Returns the failure that answers a request about `topic`, and whether
    /// the connection ends after it.
    fn failure<T>(&self, topic: TopicId) -> (Option<Result<T, Failure>>, Option<Reason>) {
        match self {
            Self::UnknownTopic => {
                debug!(?topic, error = %self, "request refused");
                (Some(Err(Failure::Denied)), Some(Reason::Denied))
            }
            Self::Stopped => {
                debug!(?topic, error = %self, "request refused for now");
                (Some(Err(Failure::Unavailable)), None)
            }
            Self::Storage(_) => (Some(Err(Failure::Unavailable)), None),
        }
    }
}

impl Unchecked {
    /// Returns the answer to a request the worker did not run, and whether
    /// the connection ends after it: one it rejected gets none.
    fn failure<T>(self) -> (Option<Result<T, Failure>>, Option<Reason>) {
        match self {
            Self::Rejected => (None, None),
            Self::Expired => (Some(Err(Failure::Unavailable)), None),
        }
    }
}

/// Why a request got no voucher.
enum Unvouched {
    Unauthorized(Unauthorized),
    Unanswered(taipe_ipc::Error),
}

impl Unvouched {
    /// Returns the failure that answers a request of `identity`, `None` for
    /// one the ACL server refused, which gets no answer, and whether the
    /// connection ends after it.
    fn failure(self, identity: IdentityId) -> (Option<Failure>, Option<Reason>) {
        match self {
            Self::Unauthorized(Unauthorized::Denied) => {
                debug!(?identity, "request denied");
                (Some(Failure::Denied), Some(Reason::Denied))
            }
            Self::Unauthorized(Unauthorized::Unavailable) => (Some(Failure::Unavailable), None),
            // A connection fenced by an `Admit` answered before this refusal
            // is closed as fenced first, and an abandoned request ends a
            // connection as broken only if it was not closed before:
            // `Gate::authorize` returns a refusal only once those answers
            // are taken, and `established` polls the fence before the
            // connection's requests.
            Self::Unauthorized(Unauthorized::Refused) => {
                debug!(?identity, "request refused by the ACL server");
                (None, None)
            }
            Self::Unanswered(error) => {
                warn!(%error, "the ACL server did not answer");
                (Some(Failure::Unavailable), Some(Reason::Shutdown))
            }
        }
    }
}
