use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite};
use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;
use futures_util::future::{Either, join, select};
use futures_util::stream::FuturesUnordered;
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::IdentityId;
use taipe_core::registry::Access;
use taipe_core::search::{Page, Shown};
use taipe_ipc::{Client, Unanswered};
use taipe_wire::noise::{ServerKey, Transport};
use taipe_wire::query::{self as wire, Failure, QueryServer, Reason, Request};
use tracing::{debug, error, warn};

use super::schedule::{self, Next, Scheduler};
use super::{Queries, ReadError, Search, SearchError, Show, ShowError};
use crate::acl::{Acl, AclError, Authorize};
use crate::front::{self as shared, Accepting, Connection, Gate, OpenGuard, Session};
pub use crate::front::{Listener, Source};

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
    /// its handshake is done. Each holds at most `3 × max_in_flight + 2`
    /// messages of 64 KiB, so the defaults bound the front's messages at
    /// 128 MiB.
    #[serde(default = "Config::default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Connections served at once for one identity.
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
    /// connection from it is closed unread.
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
            drain_timeout: Self::default_drain_timeout(),
            max_handshakes: Self::default_max_handshakes(),
            max_handshakes_per_source: Self::default_max_handshakes_per_source(),
            handshake_timeout_min: Self::default_handshake_timeout_min(),
            handshake_timeout_max: Self::default_handshake_timeout_max(),
        }
    }
}

impl Config {
    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::HandshakeTimeout`] if the least handshake
    /// timeout exceeds the most, and [`ConfigError::Budget`] if a budget is
    /// shorter than [`Self::least_budget`] or the search budget longer than
    /// its maximum.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.handshake_timeout_min > self.handshake_timeout_max {
            return Err(ConfigError::HandshakeTimeout);
        }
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

    fn accepting(&self) -> Accepting {
        Accepting {
            max_handshakes: self.max_handshakes,
            max_handshakes_per_source: self.max_handshakes_per_source,
            handshake_timeout_min: self.handshake_timeout_min,
            handshake_timeout_max: self.handshake_timeout_max,
            drain_timeout: self.drain_timeout,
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
        const { NonZeroUsize::new(256).unwrap() }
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
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("the query front needs at least one worker channel")]
    NoWorker,
    #[error("query.handshake_timeout_min must not be longer than handshake_timeout_max")]
    HandshakeTimeout,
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
    open: Cell<usize>,
    by_identity: RefCell<HashMap<IdentityId, usize>>,
    connections: RefCell<HashMap<u64, Rc<Connection<QueryServer>>>>,
    next_serial: Cell<u64>,
}

/// The worker's channels and the scheduler that shares them, held by the
/// front and by the task that dispatches requests.
struct Work {
    workers: Vec<Client<Queries>>,
    /// About how long a client refused as busy waits.
    retry_after: Duration,
    scheduler: RefCell<Scheduler<Job>>,
    /// Notified when a request is queued or done, or the front goes away.
    changed: Event,
    closed: Cell<bool>,
}

/// A request waiting for the worker, with its deadline and where its answer
/// goes.
enum Job {
    Search(Box<Search>, Instant, oneshot::Sender<Result<Page, Failure>>),
    Show(Show, Instant, oneshot::Sender<Result<Shown, Failure>>),
}

impl Front {
    /// Names the listener in the Noise prologue.
    pub const SERVICE: &str = "query";

    /// Serves with `key`, asking `acl` about each hello and request, and
    /// running requests on `workers`, one at a time on each. Starts the task
    /// that dispatches requests, so it must be called on a compio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoWorker`] without workers, and what
    /// [`Config::validate`] returns.
    pub fn new(
        config: Config,
        key: ServerKey,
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
            retry_after: config.retry_after,
            scheduler: RefCell::new(scheduler),
            changed: Event::new(),
            closed: Cell::new(false),
        });
        compio::runtime::spawn(Rc::clone(&work).dispatch()).detach();
        Ok(Self {
            gate: Gate::new(Self::SERVICE, key, acl, config.accepting()),
            config,
            work,
            open: Cell::new(0),
            by_identity: RefCell::default(),
            connections: RefCell::default(),
            next_serial: Cell::new(0),
        })
    }

    /// Accepts connections on `listener` and serves each on a task of its own,
    /// until `stop` resolves. Then it ends every connection as the server
    /// shuts down, and returns once they have drained or the drain timeout
    /// dropped them.
    pub async fn run<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>) {
        shared::run(self, listener, stop).await;
    }

    /// Serves a connection on `stream` until it ends. Its handshake must
    /// complete by `deadline`, or the connection closes as it would after a
    /// bad hello.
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
        for connection in self.connections.borrow().values() {
            close(connection, reason);
        }
    }

    async fn drive(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> io::Result<()> {
        let (requests, received) = mpsc::unbounded();
        let active = &Cell::new(Instant::now());
        connection.writable.notify(usize::MAX);
        let work = async {
            let read = connection.read(identity, reader, move || {
                let mut server = connection.server.borrow_mut();
                loop {
                    match server.next_request() {
                        Ok(Some(request)) => {
                            active.set(Instant::now());
                            let _ = requests.unbounded_send((request, Instant::now()));
                        }
                        Ok(None) => break,
                        Err(error) => {
                            debug!(?identity, %error, "query CLI broke the protocol");
                            break;
                        }
                    }
                }
            });
            let serving = pin!(join(
                read,
                self.handle(identity, connection, received, active),
            ));
            match select(serving, pin!(self.watch_idle(connection, active))).await {
                Either::Left(((read, ()), _)) => read,
                Either::Right(((), serving)) => serving.await.0,
            }
        };
        let writing = pin!(connection.write(writer));
        match select(writing, pin!(work)).await {
            Either::Left((written, _)) => written,
            Either::Right((Err(error), _)) => Err(error),
            Either::Right((Ok(()), writing)) => writing.await,
        }
    }

    /// Handles each request as it is read, side by side: asks the ACL server
    /// about it, queues it for the worker, and gives the server its answer,
    /// which the server sends in its turn.
    async fn handle(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        mut received: mpsc::UnboundedReceiver<(Request, Instant)>,
        active: &Cell<Instant>,
    ) {
        enum Event {
            Read(Option<(Request, Instant)>),
            Answered(Option<()>),
        }
        let mut handling = FuturesUnordered::new();
        loop {
            let event = match select(received.next(), handling.next()).await {
                Either::Left((read, _)) => Event::Read(read),
                Either::Right((answered, _)) => Event::Answered(answered),
            };
            let read = match event {
                Event::Read(read) => read,
                Event::Answered(Some(())) => {
                    active.set(Instant::now());
                    continue;
                }
                Event::Answered(None) => received.next().await,
            };
            let Some((request, read)) = read else {
                while handling.next().await.is_some() {}
                return;
            };
            handling.push(self.answer(identity, connection, request, read));
        }
    }

    async fn answer(
        &self,
        identity: IdentityId,
        connection: &Connection<QueryServer>,
        request: Request,
        read: Instant,
    ) {
        match request {
            Request::Search {
                query,
                budget,
                reply,
            } => {
                let budget = budget
                    .unwrap_or(self.config.search_budget)
                    .clamp(self.config.least_budget(), self.config.max_search_budget);
                let answer = match self.authorize(identity, Access::Search).await {
                    Ok(topic) => {
                        let (sender, receiver) = oneshot::channel();
                        let search = Search {
                            topic,
                            query: *query,
                        };
                        let job = Job::Search(Box::new(search), read + budget, sender);
                        self.queue(topic, identity, read + budget, job);
                        receiver.await.unwrap_or(Err(Failure::Unavailable))
                    }
                    Err((failure, close_with)) => {
                        if let Some(reason) = close_with {
                            close(connection, reason);
                        }
                        Err(failure)
                    }
                };
                connection.server.borrow_mut().answer_search(reply, answer);
            }
            Request::Show { show, reply } => {
                let answer = match self.authorize(identity, Access::Read).await {
                    Ok(topic) => {
                        let (sender, receiver) = oneshot::channel();
                        let show = Show {
                            topic,
                            entry: show.entry,
                            before: show.before,
                            after: show.after,
                            from: show.from,
                        };
                        let deadline = read + self.config.show_budget;
                        self.queue(topic, identity, deadline, Job::Show(show, deadline, sender));
                        receiver.await.unwrap_or(Err(Failure::Unavailable))
                    }
                    Err((failure, close_with)) => {
                        if let Some(reason) = close_with {
                            close(connection, reason);
                        }
                        Err(failure)
                    }
                };
                connection.server.borrow_mut().answer_show(reply, answer);
            }
        }
        connection.wake();
    }

    /// Returns the topic `identity` may reach with `access`, or the failure
    /// that answers the request and whether the connection ends after it.
    async fn authorize(
        &self,
        identity: IdentityId,
        access: Access,
    ) -> Result<taipe_core::log::TopicId, (Failure, Option<Reason>)> {
        match self.gate.acl().call(Authorize { identity, access }).await {
            Ok(Ok(topic)) => Ok(topic),
            Ok(Err(AclError::Denied(denied))) => {
                debug!(?identity, %denied, "request refused");
                Err((Failure::Denied, None))
            }
            Ok(Err(AclError::Storage(_))) => Err((Failure::Unavailable, None)),
            Err(error) => {
                warn!(%error, "the ACL server did not answer");
                Err((Failure::Unavailable, Some(Reason::Shutdown)))
            }
        }
    }

    /// Queues `job` for the worker, or answers it as busy if its identity or
    /// topic has as many requests queued as it may.
    fn queue(
        &self,
        topic: taipe_core::log::TopicId,
        identity: IdentityId,
        deadline: Instant,
        job: Job,
    ) {
        let pushed = self
            .work
            .scheduler
            .borrow_mut()
            .push(topic, identity, deadline, job);
        match pushed {
            Ok(_) => self.work.changed.notify(usize::MAX),
            Err(job) => {
                debug!(?topic, ?identity, "request refused as busy");
                job.fail(Failure::Busy {
                    retry_after_ms: self.work.retry_after_ms(),
                });
            }
        }
    }

    /// Ends `connection` once it has had nothing in flight for the idle
    /// timeout, or returns once it is finished.
    async fn watch_idle(&self, connection: &Connection<QueryServer>, active: &Cell<Instant>) {
        loop {
            let until = active.get() + self.config.idle_timeout;
            let finished = connection.writable.listen();
            if connection.server.borrow().is_finished() {
                return;
            }
            match select(pin!(compio::time::sleep_until(until)), finished).await {
                Either::Left(((), _)) => {
                    let idle = connection.server.borrow().in_flight() == 0;
                    if idle && Instant::now() >= active.get() + self.config.idle_timeout {
                        close(connection, Reason::Idle);
                        return;
                    }
                    if !idle {
                        active.set(Instant::now());
                    }
                }
                Either::Right(((), _)) => {}
            }
        }
    }
}

impl Drop for Front {
    fn drop(&mut self) {
        self.work.closed.set(true);
        self.work.changed.notify(usize::MAX);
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
        let hello = wire::Hello {
            max_in_flight: self.config.max_in_flight.get(),
        };
        let connection = Rc::new(Connection::new(QueryServer::new(hello), transport, reply));
        if self.gate.is_stopping() {
            close(&connection, Reason::Shutdown);
            return self.drive(identity, &connection, reader, writer).await;
        }
        let of_identity = self
            .by_identity
            .borrow()
            .get(&identity)
            .copied()
            .unwrap_or(0);
        if self.open.get() >= self.config.max_connections.get()
            || of_identity >= self.config.max_connections_per_identity.get()
        {
            debug!(?identity, "connection turned away");
            close(
                &connection,
                Reason::Busy {
                    retry_after_ms: self.work.retry_after_ms(),
                },
            );
            return self.drive(identity, &connection, reader, writer).await;
        }
        let _open = OpenGuard::new(&self.open);
        let _counted = Counted::new(self, identity, &connection);
        self.drive(identity, &connection, reader, writer).await
    }

    fn shut_down(&self) {
        self.close_all(Reason::Shutdown);
    }
}

/// Counts a connection among its identity's and lists it for closing, until
/// it is dropped, which happens too when a drain that timed out drops the
/// connection's task.
struct Counted<'a> {
    front: &'a Front,
    identity: IdentityId,
    serial: u64,
}

impl<'a> Counted<'a> {
    fn new(
        front: &'a Front,
        identity: IdentityId,
        connection: &Rc<Connection<QueryServer>>,
    ) -> Self {
        *front.by_identity.borrow_mut().entry(identity).or_default() += 1;
        let serial = front.next_serial.replace(front.next_serial.get() + 1);
        front
            .connections
            .borrow_mut()
            .insert(serial, Rc::clone(connection));
        Self {
            front,
            identity,
            serial,
        }
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.front.connections.borrow_mut().remove(&self.serial);
        let mut by_identity = self.front.by_identity.borrow_mut();
        if let Some(count) = by_identity.get_mut(&self.identity) {
            *count -= 1;
            if *count == 0 {
                by_identity.remove(&self.identity);
            }
        }
    }
}

impl Work {
    /// Returns a wait to suggest to a client refused as busy, drawn between
    /// half and one and a half of the configured one, so that the clients
    /// turned away together do not all come back together.
    fn retry_after_ms(&self) -> u32 {
        let base = u32::try_from(self.retry_after.as_millis()).unwrap_or(u32::MAX);
        let jitter = getrandom::u32().map_or(base / 2, |random| random % base.max(1));
        (base / 2).saturating_add(jitter)
    }

    /// Runs what the scheduler picks on its lane until the front goes away:
    /// one call at a time on each channel, so that the scheduler, not the
    /// worker's queue, decides what runs next.
    async fn dispatch(self: Rc<Self>) {
        loop {
            if self.closed.get() {
                return;
            }
            let changed = self.changed.listen();
            let next = self.scheduler.borrow_mut().next(Instant::now());
            match next {
                Next::Run { ticket, item, .. } if item.is_abandoned() => {
                    self.scheduler.borrow_mut().skipped(ticket);
                }
                Next::Run { ticket, lane, item } => {
                    let work = Rc::clone(&self);
                    compio::runtime::spawn(async move {
                        let started = Instant::now();
                        item.run(&work.workers[lane]).await;
                        work.scheduler.borrow_mut().done(ticket, started.elapsed());
                        work.changed.notify(usize::MAX);
                    })
                    .detach();
                }
                Next::Late(job) => job.fail(Failure::Busy {
                    retry_after_ms: self.retry_after_ms(),
                }),
                Next::Wait { until } => match until {
                    None => changed.await,
                    Some(until) => {
                        let _ = select(changed, pin!(compio::time::sleep_until(until))).await;
                    }
                },
            }
        }
    }
}

impl Job {
    /// Returns whether no one waits for the answer any more.
    fn is_abandoned(&self) -> bool {
        match self {
            Self::Search(_, _, answer) => answer.is_canceled(),
            Self::Show(_, _, answer) => answer.is_canceled(),
        }
    }

    fn fail(self, failure: Failure) {
        match self {
            Self::Search(_, _, answer) => {
                let _ = answer.send(Err(failure));
            }
            Self::Show(_, _, answer) => {
                let _ = answer.send(Err(failure));
            }
        }
    }

    /// Runs the job on `worker` and sends its answer, stopping it if its
    /// client goes away meanwhile. Returns once the worker let go of it.
    async fn run(self, worker: &Client<Queries>) {
        match self {
            Self::Search(search, deadline, mut answer) => {
                let topic = search.topic;
                let call = worker.submit(*search, Some(deadline));
                let answered = until_answered(call, &mut answer).await;
                let _ = answer.send(search_answer(topic, answered));
            }
            Self::Show(show, deadline, mut answer) => {
                let topic = show.topic;
                let call = worker.submit(show, Some(deadline));
                let answered = until_answered(call, &mut answer).await;
                let _ = answer.send(show_answer(topic, answered));
            }
        }
    }
}

/// Awaits `call`, cancelling it if the client waiting on `answer` goes away
/// first, and returns once the worker answered.
async fn until_answered<T, R>(
    call: taipe_ipc::Submitted<Queries, R>,
    answer: &mut oneshot::Sender<T>,
) -> Result<R, taipe_ipc::Error> {
    let mut call = pin!(call);
    match select(call.as_mut(), answer.cancellation()).await {
        Either::Left((answered, _)) => answered,
        Either::Right(((), _)) => {
            call.cancel();
            call.await
        }
    }
}

fn search_answer(
    topic: taipe_core::log::TopicId,
    answered: Result<Result<Page, SearchError>, taipe_ipc::Error>,
) -> Result<Page, Failure> {
    match answered {
        Ok(Ok(page)) => Ok(page),
        Ok(Err(SearchError::Read(ReadError::UnknownTopic) | SearchError::NotIndexed)) => {
            Err(Failure::NotIndexed)
        }
        Ok(Err(SearchError::Read(ReadError::Storage(_)))) => Err(Failure::Unavailable),
        Ok(Err(SearchError::StaleCursor(_) | SearchError::CursorOrder)) => Err(Failure::Stale),
        Ok(Err(SearchError::Invalid(detail))) => Err(Failure::Invalid(detail)),
        Ok(Err(SearchError::Interrupted)) => Err(Failure::Deadline),
        Err(error) => Err(unanswered(topic, &error)),
    }
}

fn show_answer(
    topic: taipe_core::log::TopicId,
    answered: Result<Result<Shown, ShowError>, taipe_ipc::Error>,
) -> Result<Shown, Failure> {
    match answered {
        Ok(Ok(shown)) => Ok(shown),
        Ok(Err(ShowError::Read(ReadError::UnknownTopic) | ShowError::Stale)) => Err(Failure::Stale),
        Ok(Err(ShowError::Read(ReadError::Storage(_)))) => Err(Failure::Unavailable),
        Ok(Err(ShowError::NotIndexed)) => Err(Failure::NotIndexed),
        Ok(Err(ShowError::Invalid(detail))) => Err(Failure::Invalid(detail)),
        Err(error) => Err(unanswered(topic, &error)),
    }
}

fn unanswered(topic: taipe_core::log::TopicId, error: &taipe_ipc::Error) -> Failure {
    match error {
        taipe_ipc::Error::Unanswered(Unanswered::Expired) => Failure::Deadline,
        taipe_ipc::Error::Unanswered(Unanswered::Cancelled) => Failure::Unavailable,
        error => {
            error!(?topic, %error, "the query worker did not answer");
            Failure::Unavailable
        }
    }
}

impl Session for QueryServer {
    fn push(&mut self, bytes: &[u8]) {
        QueryServer::push(self, bytes);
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

fn close(connection: &Connection<QueryServer>, reason: Reason) {
    connection.server.borrow_mut().close(reason);
    connection.wake();
}
