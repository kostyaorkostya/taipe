use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::io::{AsyncRead, AsyncWrite};
use compio::runtime::JoinHandle;
use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;
use futures_util::future::{Either, select, try_join};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::search::{Page, Shown};
use taipe_ipc::{Client, Method, Unanswered};
use taipe_wire::RetryAfter;
use taipe_wire::auth::{ConnectionId, Forwarded, Sent, Voucher};
use taipe_wire::noise::{KEY_LEN, Transport};
use taipe_wire::query::{self as wire, Failure, QueryServer, Reason, Request};
use tracing::{debug, error, warn};

use super::schedule::{self, Next, Scheduler};
use super::{Queries, ReadError, Search, SearchBudgets, SearchError, Show, ShowError};
use crate::Unchecked;
use crate::acl::{Acl, Authorize, Unauthorized};
use crate::front::{self as shared, Connection, Front as _, Gate, Listed, Recorded, Session};
pub use crate::front::{Accepting, HandshakeTimeout, Listener, Source};
use crate::key_holder::KeyHolder;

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
    /// How long a search may take when its CLI names no budget, such as `2s`.
    #[serde(
        default = "Config::default_search_budget",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub search_budget: Duration,
    /// The longest budget a CLI may name for a search, such as `5s`.
    #[serde(
        default = "Config::default_max_search_budget",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub max_search_budget: Duration,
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
            max_search_budget: Self::default_max_search_budget(),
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
    /// refused, and [`ConfigError::Budget`] if a budget is shorter than
    /// [`Self::least_budget`] or the search budget longer than its maximum.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.accepting.validate()?;
        let least = self.least_budget();
        if !(least..=self.max_search_budget).contains(&self.search_budget)
            || self.show_budget < least
        {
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

    /// Returns the budgets a search is given.
    #[must_use]
    pub fn search_budgets(&self) -> SearchBudgets {
        SearchBudgets {
            default: self.search_budget,
            least: self.least_budget(),
            most: self.max_search_budget,
        }
    }

    fn schedule(&self, lanes: usize) -> schedule::Config {
        schedule::Config {
            lanes,
            lag: self.lag,
            max_queued_per_identity: self.max_queued_per_identity.get(),
            max_queued_per_topic: self.max_queued_per_topic.get(),
            min_run: self.min_run,
            first_estimate: FIRST_ESTIMATE,
            max_estimate: self.max_search_budget.max(self.show_budget),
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

    fn default_max_search_budget() -> Duration {
        Duration::from_secs(5)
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
    #[error(
        "query.search_budget must lie between twice min_run and max_search_budget, \
         and show_budget must be at least twice min_run"
    )]
    Budget,
}

/// Serves query CLIs' connections, passing their requests, once the ACL
/// server allows them, to the query worker's channels in the order a fair
/// scheduler picks.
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
    scheduler: RefCell<Scheduler<Job>>,
    /// Notified when a request is queued or done.
    changed: Event,
}

/// A request waiting for the worker, with its deadline and where its answer
/// goes.
enum Job {
    Search(Search, oneshot::Sender<Result<Page, Failed>>),
    Show(Show, oneshot::Sender<Result<Shown, Failed>>),
}

/// The failure that answers a request (`None`: no answer, and the
/// connection ends `PROTOCOL`), and the reason the connection ends after it,
/// if any.
type Failed = (Option<Failure>, Option<Reason>);

/// The ACL server's answer about one request: its voucher, or why it has
/// none.
type Authorizing = Pin<Box<dyn Future<Output = Result<Voucher, Failed>>>>;

impl Front {
    /// Serves hellos to the server's keys whose public keys are `keys`, the
    /// primary key first, which `key_holder` answers, asking `acl` about
    /// each ticket and request, and running requests on `workers`, one at a
    /// time on each. Starts the task
    /// that dispatches requests, so it must be called on a compio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoWorker`] without workers, and what
    /// [`Config::validate`] returns.
    pub fn new(
        config: Config,
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<Acl>,
        workers: Vec<Client<Queries>>,
    ) -> Result<Self, ConfigError> {
        if workers.is_empty() {
            return Err(ConfigError::NoWorker);
        }
        config.validate()?;
        let scheduler = Scheduler::new(config.schedule(workers.len()));
        let work = Rc::new(Work {
            workers,
            retry_after: RetryAfter::new(config.retry_after),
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

    async fn drive(
        &self,
        identity: IdentityId,
        id: ConnectionId,
        connection: &Connection<QueryServer>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (requests, received) = mpsc::unbounded();
        let active = &Cell::new(Instant::now());
        connection.writable.notify_all();
        let work = async {
            let read = connection.read(identity, reader, move || {
                let mut server = connection.server.borrow_mut();
                loop {
                    match server.next_request() {
                        Ok(Some(request)) => {
                            active.set(Instant::now());
                            let acl = Self::authorize(&self.gate, identity, id, request.sent());
                            let _ = requests.unbounded_send((request, Instant::now(), acl));
                        }
                        Ok(None) => break,
                        Err(error) => {
                            debug!(?identity, %error, "query CLI broke the protocol");
                            break;
                        }
                    }
                }
            });
            let handle = async {
                received
                    .for_each_concurrent(None, |(request, read, acl)| async move {
                        self.answer(identity, connection, request, read, acl).await;
                        active.set(Instant::now());
                    })
                    .await;
                Ok(())
            };
            let serving = pin!(try_join(read, handle));
            match select(serving, pin!(self.watch_idle(connection, active))).await {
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
    /// the server sends in its turn.
    async fn answer(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        request: Request,
        read: Instant,
        acl: Authorizing,
    ) {
        match request {
            Request::Search {
                budget,
                sent,
                reply,
            } => {
                let budget = self.config.search_budgets().clamp(budget);
                let job = |voucher, sender| {
                    let forwarded = Forwarded::new(voucher, sent);
                    Job::Search(Search { forwarded }, sender)
                };
                let answer = self
                    .ask(identity, connection, acl, read + budget, job)
                    .await;
                let mut server = connection.server.borrow_mut();
                match answer {
                    Some(answer) => server.answer_search(reply, answer),
                    None => server.abandon_search(reply),
                }
            }
            Request::Show { sent, reply } => {
                let job = |voucher, sender| {
                    let forwarded = Forwarded::new(voucher, sent);
                    Job::Show(Show { forwarded }, sender)
                };
                let deadline = read + self.config.show_budget;
                let answer = self.ask(identity, connection, acl, deadline, job).await;
                let mut server = connection.server.borrow_mut();
                match answer {
                    Some(answer) => server.answer_show(reply, answer),
                    None => server.abandon_show(reply),
                }
            }
        }
        connection.wake();
    }

    /// Queues the job `job` makes of the voucher `acl` resolves to, of its
    /// topic, and returns the worker's answer, `None` for no answer, closing
    /// the connection if the failure that answers it says to.
    async fn ask<T>(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        acl: Authorizing,
        deadline: Instant,
        job: impl FnOnce(Voucher, oneshot::Sender<Result<T, Failed>>) -> Job,
    ) -> Option<Result<T, Failure>> {
        let answer = match acl.await {
            Ok(voucher) => {
                let topic = voucher.authorized.topic;
                let (sender, receiver) = oneshot::channel();
                self.queue(topic, identity, deadline, job(voucher, sender));
                receiver
                    .await
                    .unwrap_or(Err((Some(Failure::Unavailable), None)))
            }
            Err(failed) => Err(failed),
        };
        match answer {
            Ok(answer) => Some(Ok(answer)),
            Err((failure, close_with)) => {
                if let Some(reason) = close_with {
                    connection.close(reason);
                }
                failure.map(Err)
            }
        }
    }

    /// Asks the ACL server of `gate` for a voucher for the request `sent` of
    /// `identity` on the connection `connection` before returning, so that
    /// it is asked in the order of these calls.
    fn authorize(
        gate: &Gate,
        identity: IdentityId,
        connection: ConnectionId,
        sent: &Sent,
    ) -> Authorizing {
        let call = gate.authorize(Authorize {
            connection,
            method: sent.method,
            id: sent.id,
            hash: sent.hash,
        });
        Box::pin(async move {
            match call.await {
                Ok(Ok(voucher)) => Ok(voucher),
                Ok(Err(Unauthorized::Denied)) => {
                    debug!(?identity, "request denied");
                    Err((Some(Failure::Denied), None))
                }
                Ok(Err(Unauthorized::Unavailable)) => Err((Some(Failure::Unavailable), None)),
                Ok(Err(Unauthorized::Refused)) => {
                    debug!(?identity, "request refused by the ACL server");
                    Err((None, None))
                }
                Err(error) => {
                    warn!(%error, "the ACL server did not answer");
                    Err((Some(Failure::Unavailable), Some(Reason::Shutdown)))
                }
            }
        })
    }

    /// Queues `job` for the worker, or answers it as busy if its identity or
    /// topic has as many requests queued as it may.
    fn queue(&self, topic: TopicId, identity: IdentityId, deadline: Instant, job: Job) {
        let pushed = self
            .work
            .scheduler
            .borrow_mut()
            .push(topic, identity, deadline, job);
        match pushed {
            Ok(_) => self.work.changed.notify_all(),
            Err(job) => {
                debug!(?topic, ?identity, "request refused as busy");
                job.fail(Failure::Busy {
                    retry_after_ms: self.work.retry_after.draw_ms(),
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
            if compio::time::timeout_at(idle_at, finished).await.is_ok() {
                return;
            }
            let idle = connection.server.borrow().in_flight() == 0;
            if idle && Instant::now() >= active.get() + self.config.idle_timeout {
                connection.close(Reason::Idle);
                return;
            }
            if !idle {
                active.set(Instant::now());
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
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let connection = Rc::new(Connection::new(
            QueryServer::new(self.config.limits()),
            transport,
            reply,
        ));
        let id = recorded.connection();
        if self.gate.is_stopping() {
            connection.close(Reason::Shutdown);
            return self.drive(identity, id, &connection, reader, writer).await;
        }
        let _listed = Listed::new(&self.connections, id, &connection);
        self.drive(identity, id, &connection, reader, writer).await
    }

    async fn busy(
        &self,
        transport: Transport,
        reply: Vec<u8>,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        debug!("connection turned away");
        let connection = Connection::new(QueryServer::new(self.config.limits()), transport, reply);
        connection.close(Reason::Busy {
            retry_after_ms: self.work.retry_after.draw_ms(),
        });
        connection.write(writer, self.gate.write_timeout()).await
    }

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

impl Work {
    /// Runs what the scheduler picks on its lane until the front goes away:
    /// one call at a time on each channel, so that the scheduler, not the
    /// worker's queue, decides what runs next.
    async fn dispatch(self: Rc<Self>) {
        loop {
            let changed = self.changed.listen();
            let next = self.scheduler.borrow_mut().next(Instant::now());
            match next {
                Next::Run { turn, item, .. } if item.is_abandoned() => {
                    self.scheduler.borrow_mut().skipped(turn);
                }
                Next::Run {
                    turn,
                    lane,
                    deadline,
                    item,
                } => {
                    let work = Rc::clone(&self);
                    compio::runtime::spawn(async move {
                        let started = Instant::now();
                        item.run(&work.workers[lane], deadline).await;
                        work.scheduler.borrow_mut().done(turn, started.elapsed());
                        work.changed.notify_all();
                    })
                    .detach();
                }
                Next::Late(job) => job.fail(Failure::Busy {
                    retry_after_ms: self.retry_after.draw_ms(),
                }),
                Next::Wait { until: None } => changed.await,
                Next::Wait { until: Some(until) } => {
                    let _ = compio::time::timeout_at(until, changed).await;
                }
            }
        }
    }
}

impl Job {
    /// Returns whether no one waits for the answer any more.
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Search(_, answer) => answer.is_canceled(),
            Self::Show(_, answer) => answer.is_canceled(),
        }
    }

    fn fail(self, failure: Failure) {
        match self {
            Self::Search(_, answer) => {
                let _ = answer.send(Err((Some(failure), None)));
            }
            Self::Show(_, answer) => {
                let _ = answer.send(Err((Some(failure), None)));
            }
        }
    }

    /// Runs the job on `worker` by `deadline` and sends its answer.
    async fn run(self, worker: &Client<Queries>, deadline: Instant) {
        match self {
            Self::Search(search, answer) => {
                let topic = search.forwarded.voucher.authorized.topic;
                Self::submit(worker, topic, search, deadline, answer).await;
            }
            Self::Show(show, answer) => {
                let topic = show.forwarded.voucher.authorized.topic;
                Self::submit(worker, topic, show, deadline, answer).await;
            }
        }
    }

    /// Submits `request` of `topic` to `worker` and sends its answer,
    /// cancelling it if the client waiting on `answer` goes away first.
    /// Returns once the worker let go of it.
    async fn submit<M, T, E>(
        worker: &Client<Queries>,
        topic: TopicId,
        request: M,
        deadline: Instant,
        mut answer: oneshot::Sender<Result<T, Failed>>,
    ) where
        M: Method<Queries, Response = Result<T, E>>,
        E: Failing,
    {
        let mut call = pin!(worker.submit(request, Some(deadline)));
        let answered = match select(call.as_mut(), answer.cancellation()).await {
            Either::Left((answered, _)) => answered,
            Either::Right(((), _)) => {
                call.cancel();
                call.await
            }
        };
        let _ = answer.send(Self::failed(topic, answered));
    }

    /// Returns what answers the client from what the worker said about a
    /// request of `topic`.
    fn failed<T, E: Failing>(
        topic: TopicId,
        answered: Result<Result<T, E>, taipe_ipc::Error>,
    ) -> Result<T, Failed> {
        match answered {
            Ok(answer) => answer.map_err(Failing::failed),
            Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)) => {
                Err((Some(Failure::Deadline), None))
            }
            Err(taipe_ipc::Error::Unanswered(Unanswered::Cancelled)) => {
                Err((Some(Failure::Unavailable), None))
            }
            Err(error) => {
                error!(?topic, %error, "the query worker did not answer");
                Err((Some(Failure::Unavailable), None))
            }
        }
    }
}

/// A worker's error, as what answers its request.
trait Failing {
    fn failed(self) -> Failed;
}

impl Failing for Unchecked {
    fn failed(self) -> Failed {
        match self {
            Self::Rejected => (None, None),
            Self::Expired => (Some(Failure::Unavailable), None),
        }
    }
}

impl Failing for SearchError {
    fn failed(self) -> Failed {
        let failure = match self {
            Self::Read(ReadError::UnknownTopic) | Self::NotIndexed => Failure::NotIndexed,
            Self::Read(ReadError::Storage(_)) => Failure::Unavailable,
            Self::StaleCursor(_) | Self::CursorOrder => Failure::Stale,
            Self::Invalid(detail) => Failure::Invalid(detail),
            Self::Interrupted => Failure::Deadline,
            Self::Unchecked(unchecked) => return unchecked.failed(),
        };
        (Some(failure), None)
    }
}

impl Failing for ShowError {
    fn failed(self) -> Failed {
        let failure = match self {
            Self::Read(ReadError::UnknownTopic) | Self::Stale => Failure::Stale,
            Self::Read(ReadError::Storage(_)) => Failure::Unavailable,
            Self::NotIndexed => Failure::NotIndexed,
            Self::Invalid(detail) => Failure::Invalid(detail),
            Self::Unchecked(unchecked) => return unchecked.failed(),
        };
        (Some(failure), None)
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
}

#[cfg(test)]
mod tests {
    use taipe_core::log::Lsn;

    use super::*;

    #[test]
    fn a_search_error_answers_with_its_failure_and_a_rejection_goes_unanswered() {
        let storage = || ReadError::Storage("gone".to_owned());
        for (error, failed) in [
            (
                SearchError::Read(ReadError::UnknownTopic),
                (Some(Failure::NotIndexed), None),
            ),
            (SearchError::NotIndexed, (Some(Failure::NotIndexed), None)),
            (
                SearchError::Read(storage()),
                (Some(Failure::Unavailable), None),
            ),
            (
                SearchError::StaleCursor(Lsn(1)),
                (Some(Failure::Stale), None),
            ),
            (SearchError::CursorOrder, (Some(Failure::Stale), None)),
            (
                SearchError::Invalid("why".to_owned()),
                (Some(Failure::Invalid("why".to_owned())), None),
            ),
            (SearchError::Interrupted, (Some(Failure::Deadline), None)),
            (SearchError::Unchecked(Unchecked::Rejected), (None, None)),
            (
                SearchError::Unchecked(Unchecked::Expired),
                (Some(Failure::Unavailable), None),
            ),
        ] {
            assert_eq!(error.failed(), failed);
        }
    }

    #[test]
    fn a_show_error_answers_with_its_failure_and_a_rejection_goes_unanswered() {
        for (error, failed) in [
            (
                ShowError::Read(ReadError::UnknownTopic),
                (Some(Failure::Stale), None),
            ),
            (ShowError::Stale, (Some(Failure::Stale), None)),
            (
                ShowError::Read(ReadError::Storage("gone".to_owned())),
                (Some(Failure::Unavailable), None),
            ),
            (ShowError::NotIndexed, (Some(Failure::NotIndexed), None)),
            (
                ShowError::Invalid("why".to_owned()),
                (Some(Failure::Invalid("why".to_owned())), None),
            ),
            (ShowError::Unchecked(Unchecked::Rejected), (None, None)),
            (
                ShowError::Unchecked(Unchecked::Expired),
                (Some(Failure::Unavailable), None),
            ),
        ] {
            assert_eq!(error.failed(), failed);
        }
    }
}
