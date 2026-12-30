use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use compio::io::{AsyncRead, AsyncWrite};
use compio::runtime::{CancelToken, JoinHandle};
use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;
use futures_util::future::{Either, select, try_join};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId};
use taipe_ipc::{Client, Method, Unanswered};
use taipe_metrics::MetricsWrite;
use taipe_metrics::table::{self, QueryFailure, QueryMethod};
use taipe_wire::auth::{
    Authenticated, ConnectionId, DenialVoucher, Forwarded, ListVoucher, Sent, Voucher,
};
use taipe_wire::noise::{KEY_LEN, Transport};
use taipe_wire::query::{self as wire, QueryServer, Reason, Request, Unauthenticated};
use taipe_wire::{Random, RetryAfter};
use tracing::{debug, warn};

use super::schedule::{self, Next, Scheduler};
use super::{Answered, Deny, List, Queries, Search, Show};
use crate::Unchecked;
use crate::acl::{Acl, Authorize, AuthorizeList, Unauthorized};
use crate::front::{
    self as shared, CloseGuard, Connection, Front as _, Gate, Listed, Recorded, Session,
};
pub use crate::front::{Accepting, HandshakeTimeout, Listener, Source};
use crate::key_holder::KeyHolder;
pub use crate::query::mux::{
    MuxDriver, MuxDriverError, MuxListener, MuxReadHalf, MuxShutdown, MuxStream, MuxWriteHalf,
    QueryListener, QueryReadHalf, QueryStream, QueryWriteHalf,
};

/// What a request is assumed to cost before its identity's requests were
/// measured.
const FIRST_ESTIMATE: Duration = Duration::from_millis(20);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Requests of one connection read and not yet answered, past which the
    /// front stops reading it.
    #[serde(default = "Config::default_max_in_flight")]
    pub max_in_flight: NonZeroU32,
    /// Connections served at once; a CLI past them is told to come back once
    /// its handshake is done. Each holds at most `4 × max_in_flight + 7`
    /// buffers of 64 KiB, under 1 MiB with the defaults, which bound the
    /// front's connections at 128 MiB.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Connections served at once for one identity; a CLI past them is told
    /// to come back once its handshake is done.
    #[serde(default = "Config::default_max_connections_per_identity")]
    pub max_connections_per_identity: NonZeroUsize,
    /// Requests waiting for the worker from one identity, and from one
    /// topic; one past them is refused as busy.
    #[serde(default = "Config::default_max_queued_per_identity")]
    pub max_queued_per_identity: NonZeroUsize,
    #[serde(default = "Config::default_max_queued_per_topic")]
    pub max_queued_per_topic: NonZeroUsize,
    /// How long a search may take, such as `2s`.
    #[serde(
        default = "Config::default_search_budget",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub search_budget: Duration,
    /// How long a show may take, such as `1s`.
    #[serde(
        default = "Config::default_show_budget",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub show_budget: Duration,
    /// How far behind the others a topic or identity that becomes busy again
    /// starts, in worker time, such as `250ms`.
    #[serde(
        default = "Config::default_lag",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub lag: Duration,
    /// The least time a request must have left when its turn comes, such as
    /// `50ms`; one with less is refused as busy without running.
    #[serde(
        default = "Config::default_min_run",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub min_run: Duration,
    /// About how long a CLI refused as busy waits before trying again, such
    /// as `1s`.
    #[serde(
        default = "Config::default_retry_after",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub retry_after: Duration,
    /// How long a connection may have nothing in flight before the front ends
    /// it, such as `30s`.
    #[serde(
        default = "Config::default_idle_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub idle_timeout: Duration,
    #[serde(default)]
    pub accepting: Accepting,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_in_flight: Self::default_max_in_flight(),
            max_connections: Self::default_max_connections(),
            max_connections_per_identity: Self::default_max_connections_per_identity(),
            max_queued_per_identity: Self::default_max_queued_per_identity(),
            max_queued_per_topic: Self::default_max_queued_per_topic(),
            search_budget: Self::default_search_budget(),
            show_budget: Self::default_show_budget(),
            lag: Self::default_lag(),
            min_run: Self::default_min_run(),
            retry_after: Self::default_retry_after(),
            idle_timeout: Self::default_idle_timeout(),
            accepting: Accepting::default(),
        }
    }
}

impl Config {
    /// Returns the limits each reply announces.
    #[must_use]
    pub fn limits(&self) -> wire::Limits {
        wire::Limits {
            max_in_flight: self.max_in_flight.get(),
        }
    }

    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Accepting`] if the `accepting` section is
    /// refused, [`ConfigError::RetryAfterTooShort`] if the wait is below
    /// [`Self::MIN_RETRY_AFTER`], and [`ConfigError::Budget`] if a budget is
    /// shorter than [`Self::least_budget`].
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.accepting.validate()?;
        if self.retry_after < Self::MIN_RETRY_AFTER {
            return Err(ConfigError::RetryAfterTooShort);
        }
        let least = self.least_budget();
        if self.search_budget < least || self.show_budget < least {
            return Err(ConfigError::Budget);
        }
        Ok(())
    }

    /// Returns the least budget a request is given: one shorter would be
    /// refused as late on an idle server, as it would have less than
    /// `min_run` left by its turn.
    #[must_use]
    pub fn least_budget(&self) -> Duration {
        self.min_run.saturating_mul(2)
    }

    fn schedule(&self, lanes: usize) -> schedule::Config {
        schedule::Config {
            lanes,
            lag: self.lag,
            max_queued_per_identity: self.max_queued_per_identity.get(),
            max_queued_per_topic: self.max_queued_per_topic.get(),
            min_run: self.min_run,
            first_estimate: FIRST_ESTIMATE,
            max_estimate: self.search_budget.max(self.show_budget),
        }
    }

    fn default_max_in_flight() -> NonZeroU32 {
        const { NonZeroU32::new(2).unwrap() }
    }

    fn default_max_connections() -> NonZeroUsize {
        const { NonZeroUsize::new(128).unwrap() }
    }

    fn default_max_connections_per_identity() -> NonZeroUsize {
        const { NonZeroUsize::new(32).unwrap() }
    }

    fn default_max_queued_per_identity() -> NonZeroUsize {
        const { NonZeroUsize::new(64).unwrap() }
    }

    fn default_max_queued_per_topic() -> NonZeroUsize {
        const { NonZeroUsize::new(256).unwrap() }
    }

    fn default_search_budget() -> Duration {
        Duration::from_secs(2)
    }

    fn default_show_budget() -> Duration {
        Duration::from_secs(1)
    }

    fn default_lag() -> Duration {
        Duration::from_millis(250)
    }

    fn default_min_run() -> Duration {
        Duration::from_millis(50)
    }

    fn default_retry_after() -> Duration {
        Duration::from_secs(1)
    }

    /// The shortest wait a CLI refused as busy is told: the least drawn
    /// from it, half of it, is the least a CLI waits whatever it is told.
    pub const MIN_RETRY_AFTER: Duration = Duration::from_secs(1);

    fn default_idle_timeout() -> Duration {
        Duration::from_secs(30)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("the query front needs at least one worker channel")]
    NoWorker,
    #[error("query.front.{0}")]
    Accepting(#[from] HandshakeTimeout),
    #[error("query.front.search_budget and show_budget must be at least twice min_run")]
    Budget,
    #[error(
        "query.front.retry_after must be at least {least:#}, so that no wait drawn from it is \
         shorter than a CLI waits anyway",
        least = jiff::SignedDuration::try_from(Config::MIN_RETRY_AFTER)
            .expect("the least wait fits a signed duration")
    )]
    RetryAfterTooShort,
}

/// Serves query CLIs' connections, passing their requests, once the ACL
/// server authorizes them, to the query worker's channels in the order a
/// fair scheduler picks.
pub struct Front {
    gate: Gate,
    config: Config,
    work: Rc<Work>,
    connections: RefCell<HashMap<ConnectionId, Rc<Connection<QueryServer>>>>,
    _dispatching: JoinHandle<()>,
}

/// The worker's channels and the scheduler that shares them, held by the
/// front and by the task that dispatches requests.
struct Work {
    workers: Vec<Client<Queries>>,
    retry_after: RetryAfter,
    random: Rc<dyn Random>,
    clock: Rc<dyn Clock>,
    metrics: Rc<dyn MetricsWrite>,
    scheduler: RefCell<Scheduler<Queued>>,
    /// Notified when a request is queued or done.
    changed: Event,
}

/// A request waiting for the worker, with its deadline and where its answer
/// goes: what answers it, `None` for nothing, and the connection then ends
/// `PROTOCOL`.
enum Job {
    Search(Search, oneshot::Sender<Option<Given>>),
    Show(Show, oneshot::Sender<Option<Given>>),
    List(List, oneshot::Sender<Option<Given>>),
    Deny(Deny, oneshot::Sender<Option<Given>>),
}

/// A job in the scheduler's queue since `at`.
struct Queued {
    job: Job,
    at: Instant,
}

/// What answers a request.
enum Given {
    /// A response its worker MAC'd.
    Authenticated(Authenticated),
    /// A denial its worker MAC'd.
    Denied(Authenticated),
    /// A failure sent without a `Mac`.
    Unauthenticated(Unauthenticated),
}

/// Why a request got no voucher.
enum Unvouched {
    /// The registry denies it: the worker answers it under the denial
    /// voucher.
    Denied(DenialVoucher),
    /// What answers it, `None` for one the ACL server refused, which gets
    /// no answer, and the reason the connection ends after it, if it does.
    Failed {
        given: Option<Given>,
        close: Option<Reason>,
    },
}

/// What the ACL server gave for a request it vouched for: a voucher for a
/// search or a show, a list voucher for a list.
enum Vouched {
    Search(Voucher),
    Show(Voucher),
    List(ListVoucher),
}

impl Vouched {
    /// Returns the job that runs `sent` under it, answering to `answer`,
    /// and the topic it runs on, `None` for a list.
    fn job(self, sent: Sent, answer: oneshot::Sender<Option<Given>>) -> (Option<TopicId>, Job) {
        match self {
            Self::Search(voucher) => {
                let topic = voucher.authorized.topic;
                let forwarded = Forwarded::new(voucher, sent);
                (Some(topic), Job::Search(Search { forwarded }, answer))
            }
            Self::Show(voucher) => {
                let topic = voucher.authorized.topic;
                let forwarded = Forwarded::new(voucher, sent);
                (Some(topic), Job::Show(Show { forwarded }, answer))
            }
            Self::List(voucher) => {
                let listed = Forwarded::new(voucher, sent);
                (None, Job::List(List { listed }, answer))
            }
        }
    }
}

/// The ACL server's answer about one request: what it gave to run it
/// under, or why it gave nothing.
type Authorizing = Pin<Box<dyn Future<Output = Result<Vouched, Unvouched>>>>;

impl Unvouched {
    /// Returns the voucher or list voucher in what the ACL server
    /// `answered`, taken at `now`, about a request of `identity` on a
    /// connection whose lifetime ends at `lifetime_end`, or why there is
    /// none.
    fn of<V>(
        answered: Result<Result<V, Unauthorized>, taipe_ipc::Error>,
        identity: IdentityId,
        lifetime_end: Instant,
        now: Instant,
    ) -> Result<V, Self> {
        let unavailable = Some(Given::Unauthenticated(Unauthenticated::Unavailable));
        let (given, close) = match answered {
            Ok(Ok(voucher)) => return Ok(voucher),
            Ok(Err(Unauthorized::Denied(voucher))) => {
                debug!(%identity, "request denied");
                return Err(Self::Denied(voucher));
            }
            Ok(Err(Unauthorized::Unavailable)) => (unavailable, None),
            // The ACL server forgets a connection at the end of its
            // lifetime, so its refusal past then does not say why.
            Ok(Err(Unauthorized::Refused)) => {
                debug!(%identity, "request refused by the ACL server");
                (None, (now >= lifetime_end).then_some(Reason::Expired))
            }
            Err(error) => {
                warn!(%error, "the ACL server did not answer");
                (unavailable, Some(Reason::Shutdown))
            }
        };
        Err(Self::Failed { given, close })
    }
}

impl Front {
    /// The topic the scheduler queues every denial and list under, so that
    /// they open no queue per topic named: they share one topic's part of
    /// the worker, and within it each identity its own. Topics are drawn at
    /// random, so a real one is all zeros only by a 2⁻¹²⁸ chance.
    const NO_TOPIC: TopicId = TopicId([0; 16]);

    /// Serves hellos to the server's keys whose public keys are `keys`, the
    /// primary key first, which `key_holder` answers, asking `acl` about
    /// each ticket and request, and running requests on `workers`, one at a
    /// time on each, and recording into `metrics`. `connection_ttl` is the
    /// one `key_holder` draws lifetimes from. Starts the task that dispatches
    /// requests, so it must be called on a compio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoWorker`] without workers, and what
    /// [`Config::validate`] returns.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part its process hands the front"
    )]
    pub fn new(
        config: Config,
        connection_ttl: Duration,
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<Acl>,
        workers: Vec<Client<Queries>>,
        random: Rc<dyn Random>,
        clock: Rc<dyn Clock>,
        metrics: Rc<dyn MetricsWrite>,
    ) -> Result<Self, ConfigError> {
        if workers.is_empty() {
            return Err(ConfigError::NoWorker);
        }
        config.validate()?;
        let scheduler = Scheduler::new(config.schedule(workers.len()));
        let work = Rc::new(Work {
            workers,
            retry_after: RetryAfter::new(config.retry_after),
            random: Rc::clone(&random),
            clock: Rc::clone(&clock),
            metrics,
            scheduler: RefCell::new(scheduler),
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
                connection_ttl,
                random,
                clock,
            ),
            config,
            work,
            connections: RefCell::default(),
            _dispatching: dispatching,
        })
    }

    /// Accepts connections on `listener` and serves each on a task of its own,
    /// until `stop` resolves. Then it ends every connection as the server
    /// shuts down, and returns once they have drained or the drain timeout
    /// dropped them.
    pub async fn run<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>) {
        self.accept_until(listener, stop).await;
    }

    /// Returns how many connections past their handshake the front serves.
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
    /// ends. At the end of its lifetime it closes it as expired and answers
    /// each request the worker has not answered `UNAVAILABLE`, cancelling
    /// its call.
    async fn drive(
        &self,
        identity: IdentityId,
        recorded: &Recorded,
        connection: &Connection<QueryServer>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (requests, received) = mpsc::unbounded();
        let active = &Cell::new(self.gate.clock().now());
        let expired = &CancelToken::new();
        connection.writable.notify_all();
        let (id, lifetime_end) = (recorded.connection(), recorded.lifetime_end());
        let work = async {
            let read = connection.read(identity, reader, move || {
                let mut server = connection.server.borrow_mut();
                loop {
                    match server.next_request() {
                        Ok(Some(request)) => {
                            active.set(self.gate.clock().now());
                            let acl =
                                Self::authorize(&self.gate, identity, id, lifetime_end, &request);
                            let outstanding = Outstanding::new(&*self.work.metrics, &request);
                            let _ = requests.unbounded_send((
                                request,
                                self.gate.clock().now(),
                                acl,
                                outstanding,
                            ));
                        }
                        Ok(None) => break,
                        Err(error) => {
                            debug!(%identity, %error, "query CLI broke the protocol");
                            break;
                        }
                    }
                }
            });
            let handle = async {
                received
                    .for_each_concurrent(None, |(request, read, acl, outstanding)| async move {
                        let failed = self
                            .answer(identity, connection, request, read, acl, expired)
                            .await;
                        outstanding.answered(failed);
                        active.set(self.gate.clock().now());
                    })
                    .await;
                Ok(())
            };
            let serving = pin!(try_join(read, handle));
            let watching = async {
                let expiring = async {
                    connection
                        .close_at(lifetime_end, Reason::Expired, &**self.gate.clock())
                        .await;
                    expired.clone().cancel();
                };
                select(pin!(self.watch_idle(connection, active)), pin!(expiring)).await;
            };
            match select(serving, pin!(watching)).await {
                Either::Left((served, _)) => served.map(drop),
                Either::Right(((), serving)) => serving.await.map(drop),
            }
        };
        let writing = pin!(connection.write(writer, self.gate.write_timeout()));
        match select(writing, pin!(work)).await {
            Either::Left((written, _)) => written,
            Either::Right((Err(error), _)) => Err(error),
            Either::Right((Ok(()), writing)) => writing.await,
        }
    }

    /// Answers one request once `acl` gives the ACL server's answer about
    /// it: queues it for the worker, and gives the server its answer, which
    /// the server sends in its turn, or `UNAVAILABLE` once `expired` is
    /// cancelled, dropping the worker's call. Returns why it got no answer of
    /// the worker running it, if it did not.
    async fn answer(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        request: Request,
        read: Instant,
        acl: Authorizing,
        expired: &CancelToken,
    ) -> Option<QueryFailure> {
        let (sent, reply, budget) = match request {
            Request::Search { sent, reply, .. } => (sent, reply, self.config.search_budget),
            Request::Show { sent, reply, .. } | Request::List { sent, reply } => {
                (sent, reply, self.config.show_budget)
            }
        };
        let asked = pin!(self.ask(identity, connection, acl, sent, read + budget));
        let given = match select(asked, pin!(expired.clone().wait())).await {
            Either::Left((given, _)) => given,
            Either::Right(((), _)) => Some(Given::Unauthenticated(Unauthenticated::Unavailable)),
        };
        let failed = Given::failure(given.as_ref());
        let mut server = connection.server.borrow_mut();
        match given {
            Some(Given::Authenticated(answer) | Given::Denied(answer)) => {
                server.answer(reply, answer);
            }
            Some(Given::Unauthenticated(failure)) => server.fail(reply, failure),
            None => server.abandon(reply),
        }
        drop(server);
        connection.wake();
        failed
    }

    /// Queues the job of `sent` under what `acl` resolves to, a voucher or
    /// a list voucher, or a denial of `sent` under the denial voucher it
    /// resolves to, and returns what answers it, `None` for nothing, closing
    /// the connection if the ACL server's failure says to.
    async fn ask(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        acl: Authorizing,
        sent: Sent,
        deadline: Instant,
    ) -> Option<Given> {
        let (sender, receiver) = oneshot::channel();
        match acl.await {
            Ok(vouched) => {
                let (topic, job) = vouched.job(sent, sender);
                self.queue(topic, identity, deadline, job);
            }
            Err(Unvouched::Denied(voucher)) => {
                let denied = Forwarded::new(voucher, sent);
                let job = Job::Deny(Deny { denied }, sender);
                self.queue(None, identity, deadline, job);
            }
            Err(Unvouched::Failed { given, close }) => {
                if let Some(reason) = close {
                    connection.close(reason);
                }
                return given;
            }
        }
        receiver
            .await
            .unwrap_or(Some(Given::Unauthenticated(Unauthenticated::Unavailable)))
    }

    /// Asks the ACL server of `gate` for a voucher for `request` of
    /// `identity` on the connection `connection`, whose lifetime ends at
    /// `lifetime_end`, on the topic it names, or for a list voucher, sending
    /// a list whole, before returning, so that it is asked in the order of
    /// these calls.
    fn authorize(
        gate: &Gate,
        identity: IdentityId,
        connection: ConnectionId,
        lifetime_end: Instant,
        request: &Request,
    ) -> Authorizing {
        let clock = Rc::clone(gate.clock());
        let sent = request.sent();
        let vouched: fn(Voucher) -> Vouched = match request {
            Request::List { .. } => {
                let call = gate.authorize(AuthorizeList {
                    connection,
                    request: sent.bytes.clone(),
                });
                return Box::pin(async move {
                    Unvouched::of(call.await, identity, lifetime_end, clock.now())
                        .map(Vouched::List)
                });
            }
            Request::Search { .. } => Vouched::Search,
            Request::Show { .. } => Vouched::Show,
        };
        let call = gate.authorize(Authorize {
            connection,
            method: sent.method,
            id: sent.id,
            hash: sent.hash,
            topic: request.topic(),
        });
        Box::pin(async move {
            Unvouched::of(call.await, identity, lifetime_end, clock.now()).map(vouched)
        })
    }

    /// Queues `job` for the worker, or answers it as busy if its identity or
    /// topic has as many requests queued as it may.
    fn queue(&self, topic: Option<TopicId>, identity: IdentityId, deadline: Instant, job: Job) {
        let queued = Queued {
            job,
            at: self.work.clock.now(),
        };
        let pushed = self.work.scheduler.borrow_mut().push(
            topic.unwrap_or(Self::NO_TOPIC),
            identity,
            deadline,
            queued,
        );
        match pushed {
            Ok(_) => self.work.changed.notify_all(),
            Err(Queued { job, .. }) => {
                debug!(
                    topic = topic.map(tracing::field::display),
                    %identity,
                    "request refused as busy"
                );
                job.fail(Unauthenticated::Busy {
                    retry_after_ms: self.work.retry_after_ms(),
                });
            }
        }
    }

    /// Ends `connection` once it has had nothing in flight for the idle
    /// timeout, or returns once it is finished.
    async fn watch_idle(&self, connection: &Connection<QueryServer>, active: &Cell<Instant>) {
        loop {
            let finished = shared::until(&connection.writable, || {
                connection.server.borrow().is_finished()
            });
            let idle_at = active.get() + self.config.idle_timeout;
            let wait = idle_at.saturating_duration_since(self.gate.clock().now());
            if compio::time::timeout(wait, finished).await.is_ok() {
                return;
            }
            let idle = connection.server.borrow().in_flight() == 0;
            if idle && self.gate.clock().now() >= active.get() + self.config.idle_timeout {
                connection.close(Reason::Idle);
                return;
            }
            if !idle {
                active.set(self.gate.clock().now());
            }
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
        source: Source,
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let connection_id = recorded.connection();
        let started = self.gate.clock().now();
        debug!(
            %identity,
            %source,
            connection = %connection_id,
            "connection established"
        );
        let connection = Rc::new(Connection::new(
            QueryServer::new(self.config.limits()),
            transport,
            reply,
        ));
        let _report = CloseGuard::new(
            &**self.gate.clock(),
            Rc::clone(&connection),
            started,
            |reason, duration_ms, _| {
                debug!(
                    %identity,
                    %source,
                    connection = %connection_id,
                    reason,
                    duration_ms,
                    "connection closed"
                );
            },
        );
        if self.gate.is_stopping() {
            connection.close(Reason::Shutdown);
            return self
                .drive(identity, &recorded, &connection, reader, writer)
                .await;
        }
        let _listed = Listed::new(&self.connections, connection_id, &connection);
        self.drive(identity, &recorded, &connection, reader, writer)
            .await
    }

    async fn busy(
        &self,
        source: Source,
        transport: Transport,
        reply: Vec<u8>,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let retry_after_ms = self.work.retry_after_ms();
        debug!(%source, retry_after_ms, "connection turned away");
        let connection = Connection::new(QueryServer::new(self.config.limits()), transport, reply);
        connection.close(Reason::Busy { retry_after_ms });
        connection.write(writer, self.gate.write_timeout()).await
    }

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

impl Work {
    fn retry_after_ms(&self) -> u32 {
        self.retry_after.draw_ms(&*self.random)
    }

    /// Runs what the scheduler picks on its lane until the front goes away:
    /// one call at a time on each channel, so that the scheduler, not the
    /// worker's queue, decides what runs next.
    async fn dispatch(self: Rc<Self>) {
        loop {
            let changed = self.changed.listen();
            let next = self.scheduler.borrow_mut().next(self.clock.now());
            match next {
                Next::Run { turn, item, .. } if item.job.is_abandoned() => {
                    self.scheduler.borrow_mut().skipped(turn);
                }
                Next::Run {
                    turn,
                    lane,
                    deadline,
                    item,
                } => {
                    self.metrics.time(
                        table::QUERY_WAIT_DURATION,
                        self.clock.now().saturating_duration_since(item.at),
                    );
                    let work = Rc::clone(&self);
                    compio::runtime::spawn(async move {
                        let started = work.clock.now();
                        item.job.run(&work.workers[lane], deadline).await;
                        work.scheduler
                            .borrow_mut()
                            .done(turn, work.clock.now().saturating_duration_since(started));
                        work.changed.notify_all();
                    })
                    .detach();
                }
                Next::Late(Queued { job, .. }) => job.fail(Unauthenticated::Busy {
                    retry_after_ms: self.retry_after_ms(),
                }),
                Next::Wait { until: None } => changed.await,
                Next::Wait { until: Some(until) } => {
                    let wait = until.saturating_duration_since(self.clock.now());
                    let _ = compio::time::timeout(wait, changed).await;
                }
            }
        }
    }
}

impl Job {
    /// Returns whether no one waits for the answer any more.
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Search(_, answer)
            | Self::Show(_, answer)
            | Self::List(_, answer)
            | Self::Deny(_, answer) => answer.is_canceled(),
        }
    }

    fn fail(self, failure: Unauthenticated) {
        match self {
            Self::Search(_, answer)
            | Self::Show(_, answer)
            | Self::List(_, answer)
            | Self::Deny(_, answer) => {
                let _ = answer.send(Some(Given::Unauthenticated(failure)));
            }
        }
    }

    /// Runs the job on `worker` by `deadline` and sends its answer.
    async fn run(self, worker: &Client<Queries>, deadline: Instant) {
        match self {
            Self::Search(search, answer) => {
                let topic = search.forwarded.voucher.authorized.topic;
                let given = |answered| Self::given(Some(topic), answered);
                Self::submit(worker, search, deadline, answer, given).await;
            }
            Self::Show(show, answer) => {
                let topic = show.forwarded.voucher.authorized.topic;
                let given = |answered| Self::given(Some(topic), answered);
                Self::submit(worker, show, deadline, answer, given).await;
            }
            Self::List(list, answer) => {
                let given = |answered| Self::given(None, answered);
                Self::submit(worker, list, deadline, answer, given).await;
            }
            Self::Deny(deny, answer) => {
                Self::submit(worker, deny, deadline, answer, Self::denied).await;
            }
        }
    }

    /// Submits `request` to `worker` and sends the answer `given` makes of
    /// what the worker answered, cancelling the call if the client waiting
    /// on `answer` goes away first. Returns once the worker let go of it.
    async fn submit<M: Method<Queries>>(
        worker: &Client<Queries>,
        request: M,
        deadline: Instant,
        mut answer: oneshot::Sender<Option<Given>>,
        given: impl FnOnce(Result<M::Response, taipe_ipc::Error>) -> Option<Given>,
    ) {
        let mut call = pin!(worker.submit(request, Some(deadline)));
        let answered = match select(call.as_mut(), answer.cancellation()).await {
            Either::Left((answered, _)) => answered,
            Either::Right(((), _)) => {
                call.cancel();
                call.await
            }
        };
        let _ = answer.send(given(answered));
    }

    /// Returns what answers the client from what the worker `answered` to
    /// a denial: `DENIED` or `INVALID`, as the denial voucher and the
    /// request decide, or nothing for a request that failed its checks.
    fn denied(answered: Result<Option<Authenticated>, taipe_ipc::Error>) -> Option<Given> {
        let failure = match answered {
            Ok(denied) => return denied.map(Given::Denied),
            Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)) => Unauthenticated::Deadline,
            Err(taipe_ipc::Error::Unanswered(Unanswered::Cancelled)) => {
                Unauthenticated::Unavailable
            }
            Err(error) => {
                warn!(%error, "the query worker did not answer a denial");
                Unauthenticated::Unavailable
            }
        };
        Some(Given::Unauthenticated(failure))
    }

    /// Returns what answers the client from what the worker `answered`
    /// about a request of `topic`, `None` for a list.
    fn given(
        topic: Option<TopicId>,
        answered: Result<Result<Answered, Unchecked>, taipe_ipc::Error>,
    ) -> Option<Given> {
        let failure = match answered {
            Ok(Ok(Answered::Authenticated(answer))) => return Some(Given::Authenticated(answer)),
            Ok(Err(Unchecked::Rejected)) => return None,
            Ok(Ok(Answered::Deadline)) | Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)) => {
                Unauthenticated::Deadline
            }
            Ok(Ok(Answered::Unavailable) | Err(Unchecked::Expired))
            | Err(taipe_ipc::Error::Unanswered(Unanswered::Cancelled)) => {
                Unauthenticated::Unavailable
            }
            Err(error) => {
                warn!(
                    topic = topic.map(tracing::field::display),
                    %error,
                    "the query worker did not answer"
                );
                Unauthenticated::Unavailable
            }
        };
        Some(Given::Unauthenticated(failure))
    }
}

impl Given {
    /// Returns why `given`, `None` for nothing, is no answer of the worker
    /// running its request, if it is not.
    fn failure(given: Option<&Self>) -> Option<QueryFailure> {
        match given {
            Some(Self::Authenticated(_)) => None,
            Some(Self::Denied(_)) => Some(QueryFailure::Denied),
            Some(Self::Unauthenticated(Unauthenticated::Busy { .. })) => Some(QueryFailure::Busy),
            Some(Self::Unauthenticated(Unauthenticated::Deadline)) => Some(QueryFailure::Deadline),
            Some(Self::Unauthenticated(Unauthenticated::Unavailable)) => {
                Some(QueryFailure::Unavailable)
            }
            None => Some(QueryFailure::Unanswered),
        }
    }
}

/// A request read and not yet answered, counted into `metrics` as it is
/// read; counted as left unanswered if dropped before
/// [`answered`](Self::answered).
struct Outstanding<'m> {
    metrics: &'m dyn MetricsWrite,
    method: QueryMethod,
    answered: bool,
}

impl<'m> Outstanding<'m> {
    fn new(metrics: &'m dyn MetricsWrite, request: &Request) -> Self {
        let method = match request {
            Request::Search { .. } => QueryMethod::Search,
            Request::Show { .. } => QueryMethod::Show,
            Request::List { .. } => QueryMethod::List,
        };
        metrics.add(table::QUERY_REQUESTS.at(method), 1);
        Self {
            metrics,
            method,
            answered: false,
        }
    }

    /// Counts the request as answered, a failure if `failed` says why.
    fn answered(mut self, failed: Option<QueryFailure>) {
        self.answered = true;
        if let Some(failure) = failed {
            self.fail(failure);
        }
    }

    fn fail(&self, failure: QueryFailure) {
        self.metrics
            .add(table::QUERY_REQUESTS_FAILED.at((self.method, failure)), 1);
    }
}

impl Drop for Outstanding<'_> {
    fn drop(&mut self) {
        if !self.answered {
            self.fail(QueryFailure::Unanswered);
        }
    }
}

impl Session for QueryServer {
    type Reason = Reason;

    fn push(&mut self, bytes: &[u8]) {
        QueryServer::push(self, bytes);
    }

    fn close(&mut self, reason: Reason) {
        QueryServer::close(self, reason);
    }

    fn drain_output(&mut self, out: &mut Vec<u8>) {
        QueryServer::drain_output(self, out);
    }

    fn wants_input(&self) -> bool {
        QueryServer::wants_input(self)
    }

    fn is_finished(&self) -> bool {
        QueryServer::is_finished(self)
    }

    fn eof(&mut self) -> Result<(), String> {
        QueryServer::eof(self).map_err(|error| error.to_string())
    }

    fn close_reason(&self) -> Option<&'static str> {
        QueryServer::close_reason(self).map(wire::CloseReason::name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taipe_core::clock::SystemClock;

    #[test]
    fn the_scheduler_assumes_no_request_costs_more_than_the_longest_budget() {
        let config = |search_budget, show_budget| Config {
            search_budget,
            show_budget,
            ..Config::default()
        };
        let (short, long) = (Duration::from_secs(1), Duration::from_secs(30));
        assert_eq!(config(long, short).schedule(1).max_estimate, long);
        assert_eq!(config(short, long).schedule(1).max_estimate, long);
    }

    /// Returns the reason the connection ends for after a refusal answered
    /// at `now` on a connection whose lifetime ends at `lifetime_end`.
    fn closed_after_a_refusal(lifetime_end: Instant, now: Instant) -> Option<Reason> {
        let refused: Result<Result<Voucher, _>, _> = Ok(Err(Unauthorized::Refused));
        match Unvouched::of(refused, IdentityId([7; 16]), lifetime_end, now) {
            Err(Unvouched::Failed { given: None, close }) => close,
            _ => panic!("a refusal gets no answer"),
        }
    }

    #[test]
    fn a_refusal_from_the_end_of_its_connections_lifetime_ends_it_as_expired() {
        let before = SystemClock.now();
        let lifetime_end = before + Duration::from_nanos(1);
        assert_eq!(
            closed_after_a_refusal(lifetime_end, lifetime_end),
            Some(Reason::Expired)
        );
        assert_eq!(closed_after_a_refusal(lifetime_end, before), None);
    }
}
