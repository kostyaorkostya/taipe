use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use compio::io::{AsyncRead, AsyncWrite};
use compio::runtime::JoinHandle;
use futures_channel::{mpsc, oneshot};
use futures_util::future::{Either, join, join3, select};
use futures_util::{FutureExt, StreamExt};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId, Trainable};
use taipe_ipc::{Client, Method};
use taipe_metrics::MetricsWrite;
use taipe_metrics::table::{self, IngestFailure};
use taipe_wire::Random;
use taipe_wire::auth::{
    Authenticated, ConnectionId, DenialVoucher, FenceVoucher, Forwarded, Sent, Voucher,
};
use taipe_wire::ingest::{self, Budget, IngestServer, Reason, Reply, Request};
use taipe_wire::noise::{KEY_LEN, Transport};
use tracing::{debug, info, warn};

use super::schedule::Scheduler;
use super::train::Training;
use super::{Answered, Append, Deny, Fence, Head, Ingest, Stored, Train};
use crate::Unchecked;
use crate::acl::{Authorize, Unauthorized};
use crate::front::{
    self as shared, CloseGuard, Connection, Front as _, Gate, Listed, Recorded, ReportRateLimit,
    Session,
};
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
    /// Connections served at once, not counting those a newer hello fences;
    /// a collector past them is told to come back once its handshake is
    /// done. As many fenced connections may still be finishing what their
    /// ACL server answered before the fencing; one fenced past them is cut
    /// short, its `End` written only if the worker gives it in time, no
    /// frame was being written and the socket takes it within
    /// `Connection::CUT_WRITE`.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Connections served at once for one identity, not counting those a
    /// newer hello fences.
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

    /// The shortest wait a collector refused as busy is told: the least
    /// drawn from it, half of it, is the least a collector waits whatever
    /// it is told.
    pub const MIN_RETRY_AFTER: Duration = Duration::from_secs(2);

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
    /// refused, [`ConfigError::CeilingTooSmall`] if the line ceiling is
    /// below [`ingest::MIN_LINE_CEILING`], [`ConfigError::RetryAfterTooShort`]
    /// if the wait is below [`Self::MIN_RETRY_AFTER`], and
    /// [`ConfigError::BudgetTooSmall`] if the memory budget cannot hold two
    /// connections' windows of the largest requests: alone, a connection's
    /// fair part is half the budget, so a lone collector could not fill its
    /// window, and one request past the budget is refused as busy every time
    /// it is sent.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.accepting.validate()?;
        if self.line_ceiling.get() < ingest::MIN_LINE_CEILING {
            return Err(ConfigError::CeilingTooSmall);
        }
        if self.retry_after < Self::MIN_RETRY_AFTER {
            return Err(ConfigError::RetryAfterTooShort);
        }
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
        "ingest.front.line_ceiling must be at least {}",
        ingest::MIN_LINE_CEILING
    )]
    CeilingTooSmall,
    #[error(
        "ingest.front.memory_budget must hold at least two whole windows of the largest requests"
    )]
    BudgetTooSmall,
    #[error(
        "ingest.front.retry_after must be at least {least:#}, so that no wait drawn from it is \
         shorter than a collector waits anyway",
        least = jiff::SignedDuration::try_from(Config::MIN_RETRY_AFTER)
            .expect("the least wait fits a signed duration")
    )]
    RetryAfterTooShort,
}

/// Serves collectors' connections, passing their requests, once the ACL
/// server authorizes them, to the ingest worker in the order a fair
/// scheduler picks.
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
    report_limit: RefCell<ReportRateLimit>,
    metrics: Rc<dyn MetricsWrite>,
    _dispatching: JoinHandle<()>,
}

struct Work {
    worker: Client<Ingest>,
    scheduler: RefCell<Scheduler<Job>>,
    training: RefCell<Training>,
    changed: Event,
    clock: Rc<dyn Clock>,
}

enum Job {
    Head(Head, oneshot::Sender<Called<Head>>),
    Append(Append, oneshot::Sender<Called<Append>>),
    Train(Train),
}

type Called<M> = Result<<M as Method<Ingest>>::Response, taipe_ipc::Error>;

impl Front {
    const REPORT_BURST: NonZeroU64 = NonZeroU64::new(20).unwrap();
    const REPORT_REFILL: Duration = Duration::from_secs(1);

    /// Starts the task that sends requests to `worker`, so it must be called
    /// on a compio runtime. `connection_ttl` is the one `key_holder` draws
    /// lifetimes from. Records what the front reads and answers into
    /// `metrics`.
    ///
    /// # Errors
    ///
    /// Returns what [`Config::validate`] returns.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part its process hands the front"
    )]
    pub fn new(
        config: Config,
        connection_ttl: Duration,
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<crate::acl::Acl>,
        worker: Client<Ingest>,
        random: Rc<dyn Random>,
        clock: Rc<dyn Clock>,
        metrics: Rc<dyn MetricsWrite>,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let work = Rc::new(Work {
            worker,
            scheduler: RefCell::new(Scheduler::new(Work::WINDOW)),
            training: RefCell::default(),
            changed: Event::new(),
            clock: Rc::clone(&clock),
        });
        let dispatching = compio::runtime::spawn(Rc::clone(&work).dispatch());
        Ok(Self {
            gate: Gate::new(
                keys,
                key_holder,
                acl,
                config.accepting,
                config.max_connections.get(),
                connection_ttl,
                Rc::clone(&random),
                clock,
            ),
            limits: config.limits(),
            work,
            budget: Budget::new(config.memory_budget, config.retry_after, random),
            max_connections: config.max_connections.get(),
            connections: RefCell::default(),
            draining: Cell::new(0),
            report_limit: RefCell::new(ReportRateLimit::new(
                Self::REPORT_BURST,
                Self::REPORT_REFILL,
            )),
            metrics,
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

    /// Serves `connection`, recorded as `recorded` for `identity`, until it
    /// ends, closing it as expired at the end of its lifetime, and keeps
    /// `outstanding` at its requests read and not yet answered.
    async fn drive(
        &self,
        identity: IdentityId,
        recorded: &Recorded,
        connection: &Connection<IngestServer>,
        outstanding: &Outstanding<'_>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (authorizing, authorized) = mpsc::unbounded();
        let (answering, answers) = mpsc::unbounded();
        connection.writable.notify_all();
        let (id, lifetime_end) = (recorded.connection(), recorded.lifetime_end());
        let work = async {
            let read = connection.read(identity, reader, move || {
                let read = self.take_requests(identity, id, lifetime_end, connection, &authorizing);
                outstanding.read(read);
            });
            let serving = join3(
                read,
                self.call_worker(identity, authorized, answering),
                connection.answer(answers, outstanding),
            );
            let expiring = connection.close_at(lifetime_end, Reason::Expired, &**self.gate.clock());
            match select(pin!(serving), pin!(expiring)).await {
                Either::Left(((read, (), ()), _)) => read,
                Either::Right(((), serving)) => serving.await.0,
            }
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
    /// questions overlap. Returns how many it took.
    fn take_requests(
        &self,
        identity: IdentityId,
        id: ConnectionId,
        lifetime_end: Instant,
        connection: &Connection<IngestServer>,
        authorizing: &mpsc::UnboundedSender<Authorizing>,
    ) -> u64 {
        let mut server = connection.server.borrow_mut();
        let mut read = 0;
        loop {
            match server.next_request(self.gate.clock().now()) {
                Ok(Some(request)) => {
                    read += 1;
                    let sent = request.sent();
                    let call = self.gate.authorize(Authorize {
                        connection: id,
                        method: sent.method,
                        id: sent.id,
                        hash: sent.hash,
                        topic: None,
                    });
                    let clock = Rc::clone(self.gate.clock());
                    let acl = Box::pin(async move {
                        let answered = call.await;
                        Unvouched::of(answered, identity, lifetime_end, clock.now())
                    });
                    let _ = authorizing.unbounded_send(Authorizing { acl, request });
                }
                Ok(None) => break,
                Err(error) => {
                    debug!(%identity, %error, "collector broke the protocol");
                    break;
                }
            }
        }
        Self::record_read(&*self.metrics, &mut server, read, &self.budget);
        read
    }

    /// Records into `metrics` the `read` requests `server` handed out and
    /// those it refused as busy since the last call, and the bytes `budget`
    /// holds.
    fn record_read(
        metrics: &dyn MetricsWrite,
        server: &mut IngestServer,
        read: u64,
        budget: &Budget,
    ) {
        let refused = server.take_refused();
        metrics.add(table::INGEST_REQUESTS, read + refused);
        metrics.add(
            table::INGEST_REQUESTS_FAILED.at(IngestFailure::Busy),
            refused,
        );
        metrics.set(table::INGEST_IN_FLIGHT_BYTES, budget.used());
    }

    fn record_connections(&self) {
        self.metrics
            .set(table::INGEST_CONNECTIONS, self.connections() as u64);
    }

    fn report_established(
        &self,
        identity: IdentityId,
        source: Source,
        connection: ConnectionId,
        now: Instant,
    ) {
        let Some(suppressed) = self.report_limit.borrow_mut().allow(now) else {
            return;
        };
        let suppressed = (suppressed > 0).then_some(suppressed);
        info!(
            %identity,
            %source,
            %connection,
            suppressed,
            "connection established"
        );
    }

    fn report_closed(
        &self,
        identity: IdentityId,
        source: Source,
        connection: ConnectionId,
        reason: &'static str,
        duration_ms: u64,
        now: Instant,
    ) {
        let Some(suppressed) = self.report_limit.borrow_mut().allow(now) else {
            return;
        };
        let suppressed = (suppressed > 0).then_some(suppressed);
        info!(
            %identity,
            %source,
            %connection,
            reason,
            duration_ms,
            suppressed,
            "connection closed"
        );
    }

    /// Queues each request, once its voucher is given, for the worker in the
    /// order it was read, so that pipelined appends reach the log in the
    /// order sent; has the worker answer one its ACL server denied at once.
    /// Once its ACL server refused or denied one, or its worker denied one,
    /// it queues none it has not queued yet, which go unanswered.
    async fn call_worker(
        &self,
        identity: IdentityId,
        mut authorized: mpsc::UnboundedReceiver<Authorizing>,
        answering: mpsc::UnboundedSender<Pending>,
    ) {
        let stopped = Rc::new(Cell::new(false));
        while let Some(Authorizing { acl, request }) = authorized.next().await {
            let voucher = acl.await;
            // Read after the wait: the worker's own `DENIED` can set `stopped`
            // while the ACL server's answer is awaited.
            let voucher = if stopped.get() {
                Err(Unvouched::Failed {
                    given: None,
                    close: None,
                })
            } else {
                voucher
            };
            if matches!(
                voucher,
                Err(Unvouched::Denied(_) | Unvouched::Failed { given: None, .. })
            ) {
                stopped.set(true);
            }
            let pending: Pending = match (voucher, request) {
                (Ok(voucher), Request::Head { path, sent, reply }) => {
                    let topic = voucher.authorized.topic;
                    let flow = (topic, identity, Work::key(&path));
                    let head = Head {
                        forwarded: Forwarded::new(voucher, sent),
                    };
                    let call = self.work.call(flow, reply.cost(), head, Job::Head);
                    let stopped = Rc::clone(&stopped);
                    Box::pin(async move { Answer::of(reply, call.await, &stopped) })
                }
                (Ok(voucher), Request::Append { path, sent, reply }) => {
                    let topic = voucher.authorized.topic;
                    let flow = (topic, identity, Work::key(&path));
                    let append = Append {
                        forwarded: Forwarded::new(voucher, sent),
                    };
                    let call = self.work.call(flow, reply.cost(), append, Job::Append);
                    let stopped = Rc::clone(&stopped);
                    Box::pin(async move {
                        let answered = call
                            .await
                            .map(|stored| stored.map(|stored| stored.answered));
                        Answer::of(reply, answered, &stopped)
                    })
                }
                (
                    Err(Unvouched::Denied(voucher)),
                    Request::Head { sent, reply, .. } | Request::Append { sent, reply, .. },
                ) => {
                    let call = self.work.deny(voucher, sent);
                    Box::pin(async move { Answer::denied(reply, call.await) })
                }
                (
                    Err(Unvouched::Failed { given, close }),
                    Request::Head { reply, .. } | Request::Append { reply, .. },
                ) => Box::pin(async move {
                    Answer {
                        reply,
                        given,
                        close,
                    }
                }),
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
        job: fn(M, oneshot::Sender<Called<M>>) -> Job,
    ) -> impl Future<Output = Called<M>> + 'static {
        let (answer, answered) = oneshot::channel();
        self.scheduler
            .borrow_mut()
            .push(topic, identity, key, cost, job(request, answer));
        self.changed.notify_all();
        async move { answered.await.unwrap_or(Err(taipe_ipc::Error::Closed)) }
    }

    /// Has the worker answer `sent`, which its ACL server denied with
    /// `voucher`, outside the scheduler: a denial has no topic to queue it
    /// under, and costs the worker only its checks.
    fn deny(
        &self,
        voucher: DenialVoucher,
        sent: Sent,
    ) -> impl Future<Output = Called<Deny>> + 'static + use<> {
        self.worker.call(Deny {
            denied: Forwarded::new(voucher, sent),
        })
    }

    /// Asks the worker for the `End` with `FENCED` of the connection that
    /// `voucher` names, outside the scheduler, by `deadline` if there is
    /// one; `None` if it gives none.
    async fn fence(
        &self,
        voucher: FenceVoucher,
        deadline: Option<Instant>,
    ) -> Option<Authenticated> {
        let fence = Fence { voucher };
        let answered = match deadline {
            Some(deadline) => self.worker.call_by(fence, deadline, &*self.clock).await,
            None => self.worker.call(fence).await,
        };
        answered.unwrap_or_else(|error| {
            warn!(%error, "the ingest worker did not answer a fence");
            None
        })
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

    fn trained(&self, topic: TopicId, answer: &Called<Train>) {
        let next = match answer {
            Ok(answer) => self.training.borrow_mut().answered(topic, answer),
            Err(error) => {
                warn!(%topic, %error, "the ingest worker did not answer a training");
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
        source: Source,
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        mut writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let connection_id = recorded.connection();
        let started = self.gate.clock().now();
        self.report_established(identity, source, connection_id, started);
        let outstanding = Outstanding::new(self);
        let session = IngestServer::new(self.limits, Rc::clone(&self.budget));
        let connection = Rc::new(Connection::new(session, transport, reply));
        let _report = CloseGuard::new(
            &**self.gate.clock(),
            Rc::clone(&connection),
            started,
            |reason, duration_ms, now| {
                self.report_closed(identity, source, connection_id, reason, duration_ms, now);
            },
        );
        if self.gate.is_stopping() {
            connection.close(Reason::Shutdown);
            return self
                .drive(
                    identity,
                    &recorded,
                    &connection,
                    &outstanding,
                    reader,
                    writer,
                )
                .await;
        }
        let _listed = Counted::new(
            self,
            Listed::new(&self.connections, connection_id, &connection),
        );
        let cut = {
            let driven = pin!(self.drive(
                identity,
                &recorded,
                &connection,
                &outstanding,
                reader,
                &mut writer
            ));
            match select(pin!(recorded.fenced()), driven).await {
                Either::Left((voucher, _)) if self.draining.get() >= self.max_connections => {
                    connection.server.borrow_mut().fence();
                    voucher
                }
                Either::Left((voucher, driven)) => {
                    let _draining = Draining::new(&self.draining);
                    debug!(%identity, "connection fenced");
                    connection.fence();
                    let fenced = async { connection.fenced(self.work.fence(voucher, None).await) };
                    return join(driven, fenced).await.0;
                }
                Either::Right((served, _)) => return served,
            }
        };
        warn!(
            %identity,
            draining = self.draining.get(),
            "fenced connection cut short"
        );
        let mut ended = IngestServer::new(self.limits, Rc::clone(&self.budget));
        ended.fence();
        let by = self.gate.clock().now() + IngestConnection::CUT_WRITE;
        ended.fenced(self.work.fence(cut, Some(by)).await);
        connection.cut(ended, writer).await
    }

    async fn busy(
        &self,
        source: Source,
        transport: Transport,
        reply: Vec<u8>,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let retry_after_ms = self.budget.retry_after_ms();
        debug!(%source, retry_after_ms, "connection turned away");
        let session = IngestServer::new(self.limits, Rc::clone(&self.budget));
        let connection = Connection::new(session, transport, reply);
        connection.close(Reason::Busy { retry_after_ms });
        connection.write(writer, self.gate.write_timeout()).await
    }

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

/// Keeps a connection listed until it is dropped, and the front's gauge of
/// connections at their number as it is listed and unlisted.
struct Counted<'a> {
    front: &'a Front,
    listed: Option<Listed<'a, IngestServer>>,
}

impl<'a> Counted<'a> {
    fn new(front: &'a Front, listed: Listed<'a, IngestServer>) -> Self {
        front.record_connections();
        Self {
            front,
            listed: Some(listed),
        }
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        drop(self.listed.take());
        self.front.record_connections();
    }
}

/// The requests of one connection read and not yet answered. Dropped once
/// the connection is, it counts those left as unanswered, their work dropped
/// with the connection, and records the bytes the budget holds once the
/// connection gave its own back.
struct Outstanding<'a> {
    front: &'a Front,
    requests: Cell<u64>,
}

impl<'a> Outstanding<'a> {
    fn new(front: &'a Front) -> Self {
        Self {
            front,
            requests: Cell::new(0),
        }
    }

    fn read(&self, requests: u64) {
        self.requests.set(self.requests.get() + requests);
    }

    /// Takes off one request given its answer, recording why it got no
    /// outcome of the log if it got none, and the bytes in flight after it.
    fn answered(&self, failure: Option<IngestFailure>) {
        self.requests.set(self.requests.get() - 1);
        let metrics = &*self.front.metrics;
        if let Some(failure) = failure {
            metrics.add(table::INGEST_REQUESTS_FAILED.at(failure), 1);
        }
        metrics.set(table::INGEST_IN_FLIGHT_BYTES, self.front.budget.used());
    }
}

impl Drop for Outstanding<'_> {
    fn drop(&mut self) {
        let metrics = &*self.front.metrics;
        metrics.add(
            table::INGEST_REQUESTS_FAILED.at(IngestFailure::Unanswered),
            self.requests.get(),
        );
        metrics.set(table::INGEST_IN_FLIGHT_BYTES, self.front.budget.used());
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

    fn close_reason(&self) -> Option<&'static str> {
        IngestServer::close_reason(self).map(ingest::CloseReason::name)
    }
}

type IngestConnection = Connection<IngestServer>;

impl IngestConnection {
    /// Gives the server each answer in the order of the requests, taking it
    /// off `outstanding`.
    async fn answer(
        &self,
        mut answers: mpsc::UnboundedReceiver<Pending>,
        outstanding: &Outstanding<'_>,
    ) {
        while let Some(pending) = answers.next().await {
            let answer = pending.await;
            let failure = answer.failure();
            answer.give(&mut self.server.borrow_mut());
            outstanding.answered(failure);
            self.wake();
        }
    }

    /// Stops reading the connection, which ends with the `End` with
    /// `FENCED` that [`Self::fenced`] gives once it has answered what it
    /// read.
    fn fence(&self) {
        self.server.borrow_mut().fence();
        self.wake();
    }

    /// Gives the connection its `End` with `FENCED`, as
    /// [`IngestServer::fenced`] takes it.
    fn fenced(&self, end: Option<Authenticated>) {
        self.server.borrow_mut().fenced(end);
        self.wake();
    }
}

struct Authorizing {
    acl: Pin<Box<dyn Future<Output = Result<Voucher, Unvouched>>>>,
    request: Request,
}

/// The answer to one request, once the worker gives it.
type Pending = Pin<Box<dyn Future<Output = Answer>>>;

/// The answer to one request: what answers it, `None` for nothing, and the
/// connection then ends as broken unless it was closed before; and the
/// reason the connection ends for, if it does, taken before the answer.
struct Answer {
    reply: Reply,
    given: Option<Answered>,
    close: Option<Reason>,
}

impl Answer {
    /// Returns why the request got no outcome of the log, if it got none.
    fn failure(&self) -> Option<IngestFailure> {
        match self.given {
            Some(Answered::Authenticated(_)) => None,
            Some(Answered::Denied(_)) => Some(IngestFailure::Denied),
            Some(Answered::Unavailable) => Some(IngestFailure::Unavailable),
            None => Some(IngestFailure::Unanswered),
        }
    }

    /// Gives `server` this answer, closing the connection with its reason
    /// first, so that leaving the request unanswered keeps that reason.
    fn give(self, server: &mut IngestServer) {
        let Self {
            reply,
            given,
            close,
        } = self;
        if let Some(reason) = close {
            server.close(reason);
        }
        match given {
            Some(Answered::Authenticated(answer)) => server.answer(reply, answer),
            Some(Answered::Denied(denied)) => server.deny(reply, denied),
            Some(Answered::Unavailable) => server.unavailable(reply),
            None => server.abandon(reply),
        }
    }

    /// Returns the answer to a head or an append from what the worker
    /// `answered`, and sets `stopped` if it is the worker's own `DENIED`.
    fn of(
        reply: Reply,
        answered: Result<Result<Answered, Unchecked>, taipe_ipc::Error>,
        stopped: &Cell<bool>,
    ) -> Self {
        let (given, close) = match answered {
            Ok(Ok(answered)) => {
                if let Answered::Denied(_) = answered {
                    stopped.set(true);
                }
                (Some(answered), None)
            }
            Ok(Err(Unchecked::Expired)) => (Some(Answered::Unavailable), None),
            Ok(Err(Unchecked::Rejected)) => (None, None),
            Err(error) => Self::worker_failed(&error),
        };
        Self {
            reply,
            given,
            close,
        }
    }

    /// Returns the answer to a request its ACL server denied from what the
    /// worker `answered`: `DENIED`, or none for one the worker rejected.
    fn denied(reply: Reply, answered: Called<Deny>) -> Self {
        let (given, close) = match answered {
            Ok(Some(denied)) => (Some(Answered::Denied(denied)), None),
            Ok(None) => (None, None),
            Err(error) => Self::worker_failed(&error),
        };
        Self {
            reply,
            given,
            close,
        }
    }

    fn worker_failed(error: &taipe_ipc::Error) -> (Option<Answered>, Option<Reason>) {
        warn!(%error, "the ingest worker did not answer");
        (Some(Answered::Unavailable), Some(Reason::Shutdown))
    }
}

/// Why a request got no voucher.
enum Unvouched {
    /// The registry denies it: the worker answers it under the denial
    /// voucher.
    Denied(DenialVoucher),
    /// What answers it, `None` for one the ACL server refused, which gets
    /// no answer, and the reason the connection ends for, if it does.
    Failed {
        given: Option<Answered>,
        close: Option<Reason>,
    },
}

impl Unvouched {
    /// Returns the voucher in what the ACL server `answered`, taken at `now`,
    /// about a request of `identity` on a connection whose lifetime ends at
    /// `lifetime_end`, or why there is none.
    fn of(
        answered: Result<Result<Voucher, Unauthorized>, taipe_ipc::Error>,
        identity: IdentityId,
        lifetime_end: Instant,
        now: Instant,
    ) -> Result<Voucher, Self> {
        let (given, close) = match answered {
            Ok(Ok(voucher)) => return Ok(voucher),
            Ok(Err(Unauthorized::Denied(voucher))) => {
                debug!(%identity, "request denied");
                return Err(Self::Denied(voucher));
            }
            Ok(Err(Unauthorized::Unavailable)) => (Some(Answered::Unavailable), None),
            // A connection fenced by an `Admit` answered before this refusal
            // is closed as fenced first, and an abandoned request ends a
            // connection as broken only if it was not closed before:
            // `Gate::authorize` returns a refusal only once those answers
            // are taken, and `established` polls the fence before the
            // connection's requests. One refused past the end of the
            // connection's lifetime ends it as expired: the ACL server
            // forgets a connection then, so its refusal does not say why.
            Ok(Err(Unauthorized::Refused)) => {
                debug!(%identity, "request refused by the ACL server");
                (None, (now >= lifetime_end).then_some(Reason::Expired))
            }
            Err(error) => {
                warn!(%error, "the ACL server did not answer");
                (Some(Answered::Unavailable), Some(Reason::Shutdown))
            }
        };
        Err(Self::Failed { given, close })
    }
}

#[cfg(test)]
mod tests {
    use taipe_wire::auth::ConnectionKeyRoot;
    use taipe_wire::ingest::{Event, IngestClient};
    use zeroize::Zeroizing;

    use super::*;

    use taipe_core::clock::SystemClock;
    use taipe_metrics::MetricsRead;

    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 4,
    };

    /// Returns the event its collector reads once a head is refused at
    /// `now` on a connection whose lifetime ends at `lifetime_end`.
    fn after_a_refused_head(lifetime_end: Instant, now: Instant) -> Option<Event> {
        let root = ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]));
        let mut client = IngestClient::new(LIMITS, root.keys(ConnectionId([1; 16])));
        client.head(b"/a.jsonl").unwrap();
        let mut sent = Vec::new();
        client.drain_output(&mut sent);
        let mut server = IngestServer::new(
            LIMITS,
            Budget::new(
                1 << 20,
                Duration::from_secs(1),
                std::rc::Rc::new(taipe_wire::OsRandom),
            ),
        );
        server.push(&sent);
        let Ok(Some(Request::Head { reply, .. })) = server.next_request(SystemClock.now()) else {
            panic!("the head is read");
        };
        let refused = Ok(Err(Unauthorized::Refused));
        let Err(Unvouched::Failed { given, close }) =
            Unvouched::of(refused, IdentityId([7; 16]), lifetime_end, now)
        else {
            panic!("a refusal gets no voucher");
        };
        let answer = Answer {
            reply,
            given,
            close,
        };
        assert_eq!(answer.failure(), Some(IngestFailure::Unanswered));
        answer.give(&mut server);
        let mut answered = Vec::new();
        server.drain_output(&mut answered);
        client.push(&answered);
        client.next_event().unwrap()
    }

    /// Returns the bytes of `count` heads a collector sends.
    fn heads(count: usize) -> Vec<u8> {
        let root = ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]));
        let mut client = IngestClient::new(LIMITS, root.keys(ConnectionId([1; 16])));
        for _ in 0..count {
            client.head(b"/a").unwrap();
        }
        let mut sent = Vec::new();
        client.drain_output(&mut sent);
        sent
    }

    #[test]
    fn a_read_counts_the_requests_taken_and_refused_as_busy_and_the_bytes_held() {
        let cost = ingest::LINE_COST + 2;
        let budget = Budget::new(cost, Duration::from_secs(1), Rc::new(taipe_wire::OsRandom));
        let metrics = taipe_metrics::MemoryMetrics::new();
        let mut holding = IngestServer::new(LIMITS, Rc::clone(&budget));
        holding.push(&heads(1));
        let held = holding.next_request(SystemClock.now()).unwrap();
        assert!(held.is_some());
        Front::record_read(&metrics, &mut holding, 1, &budget);
        let mut refusing = IngestServer::new(LIMITS, Rc::clone(&budget));
        refusing.push(&heads(2));
        assert!(refusing.next_request(SystemClock.now()).unwrap().is_none());
        Front::record_read(&metrics, &mut refusing, 0, &budget);

        assert_eq!(metrics.counter(table::INGEST_REQUESTS), 3);
        let busy = table::INGEST_REQUESTS_FAILED.at(IngestFailure::Busy);
        assert_eq!(metrics.counter(busy), 2);
        assert_eq!(metrics.gauge(table::INGEST_IN_FLIGHT_BYTES), cost);
        drop(held);
        Front::record_read(&metrics, &mut refusing, 0, &budget);
        assert_eq!(metrics.gauge(table::INGEST_IN_FLIGHT_BYTES), 0);
        assert_eq!(metrics.counter(table::INGEST_REQUESTS), 3);
    }

    #[test]
    fn a_request_refused_from_the_end_of_its_connections_lifetime_ends_it_as_expired() {
        let before = SystemClock.now();
        let lifetime_end = before + Duration::from_nanos(1);
        assert_eq!(
            after_a_refused_head(lifetime_end, lifetime_end),
            Some(Event::End(Reason::Expired))
        );
        assert_eq!(
            after_a_refused_head(lifetime_end, before),
            Some(Event::End(Reason::Protocol))
        );
    }
}
