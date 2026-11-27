//! The server's processes as they run: each role from `taipe-roles`
//! assembled with SQLite storage and the agents' parsers.

mod admin;
mod admin_cli;
mod backup;
mod backup_cli;
mod cgroup;
mod chaos;
pub mod child;
mod config;
mod control;
mod handover;
mod pressure;
mod print;
mod resources;
mod role;
pub mod starter;
mod watchdog;

use std::future::Future;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use taipe_core::log::{Lsn, ReadLimit, StorageError, TopicId};
use taipe_ipc::{Cancels, Client, Clock, Handler, IncarnationId, Reply, Sent, Server, Share, Tick};
use taipe_redact::RuleError;
use taipe_roles::acl::Acl;
use taipe_roles::indexer::Watchdog;
use taipe_roles::ingest::Ingest;
use taipe_roles::ingest::backup::Backup;
use taipe_roles::ingest::front::{self, Front, Listener};
use taipe_roles::key_holder::KeyHolder;
use taipe_roles::query::Queries;
use taipe_roles::{acl, indexer, ingest, query, verifier};
use taipe_sqlite::{SqliteIndexes, SqliteLogs, SqliteReaders, SqliteRegistryReader};
use taipe_wire::auth::{self, TicketKey, VoucherKey, WorkerKeys};
use taipe_wire::noise::KEY_LEN;
use tracing::{info, info_span, warn};

pub use admin::admin;
pub use admin_cli::AdminArgs;
pub use backup::backup;
pub use chaos::{ChaosConfig, ChaosError, ChaosMode};
pub use config::{
    CgroupMode, ConfigError, IngestSection, Listen, QuerySection, QueryWorkerSection, ServerConfig,
    StarterSection,
};
pub use print::PrintArgs;
pub use role::{Process, Role};
pub use taipe_log::{LogConfig, LogError, LogFormat, LogLevel};

/// How a process that writes databases checkpoints them.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoints {
    /// Size in bytes past which a database's WAL is truncated.
    #[serde(default = "default_wal_limit")]
    pub wal_limit: u64,
    /// Time between checkpoints of every database, such as `1s`.
    #[serde(
        default = "default_every",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub every: Duration,
}

impl Default for Checkpoints {
    fn default() -> Self {
        Self {
            wal_limit: default_wal_limit(),
            every: default_every(),
        }
    }
}

fn default_wal_limit() -> u64 {
    64 << 20
}

fn default_every() -> Duration {
    Duration::from_secs(1)
}

#[derive(Debug)]
pub struct IngestConfig {
    /// Holds each topic's log under `logs/`.
    pub data: PathBuf,
    pub checkpoints: Checkpoints,
    pub ingest: ingest::Config,
    /// The ingest front's, which the worker checks appends against.
    pub line_ceiling: u64,
}

#[derive(Debug)]
pub struct QueryConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`.
    pub data: PathBuf,
    /// The query front's, which the worker keeps searches to.
    pub budgets: query::SearchBudgets,
}

#[derive(Debug)]
pub struct AclConfig {
    /// Holds the control database under `control/`.
    pub data: PathBuf,
    pub acl: acl::Config,
    /// The listener of the ACL server's front.
    pub listener: auth::Listener,
    /// The longest its front gives a handshake.
    pub handshake_timeout: Duration,
    /// The caps on its front's connections.
    pub caps: acl::Caps,
    /// How long a search's voucher holds: the query front's longest search
    /// budget.
    pub search: Duration,
    /// How long a show's voucher holds: the query front's show budget.
    pub show: Duration,
    /// How long a head's or an append's voucher holds past the end of its
    /// connection's lifetime: its front's drain timeout.
    pub drain: Duration,
}

/// What a key holder announces in each reply: its service's limits, and a
/// lifetime drawn from the connection TTL.
#[derive(Debug)]
pub struct KeyHolderConfig<L> {
    pub limits: L,
    pub connection_ttl: Duration,
}

/// A front's section, and the connection TTL its key holder draws lifetimes
/// from.
#[derive(Debug)]
pub struct FrontConfig<C> {
    pub front: C,
    pub connection_ttl: Duration,
}

#[derive(Debug)]
pub struct IndexerConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`.
    pub data: PathBuf,
    pub checkpoints: Checkpoints,
    pub indexer: indexer::Config,
}

#[derive(Debug)]
pub struct VerifierConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`.
    pub data: PathBuf,
    pub verifier: verifier::Config,
    /// The indexer's, so the verifier fits the indexer's memory floor.
    pub batch: ReadLimit,
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error(transparent)]
    Rule(#[from] RuleError),
    #[error("cannot start the checkpointer: {0}")]
    Checkpointer(io::Error),
    #[error(transparent)]
    Channel(#[from] taipe_ipc::Error),
    #[error(transparent)]
    Serve(#[from] ingest::ServeError),
}

fn report_checkpoint(path: &Path, error: &StorageError) {
    warn!(path = %path.display(), %error, "checkpoint failed");
}

/// Runs the ingest worker on the logs under `config.data`, following the
/// topic registry in its control database, with a checkpointer beside it,
/// serving `channels` as [`ingest::Worker::serve`] does until a peer closes
/// its channel, and reports which. It checks the front's requests with
/// `keys` and measures time with `clock`.
///
/// # Errors
///
/// Returns [`RunError`] if a redaction rule is refused, the checkpointer
/// does not start, or a channel fails.
pub fn ingest(
    config: IngestConfig,
    channels: ingest::Channels<'_>,
    keys: &WorkerKeys,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
) -> Result<(), RunError> {
    let _span = info_span!("ingest").entered();
    let mut registry = SqliteRegistryReader::new(&config.data);
    let mut handover = handover::DirectoryHandover::new(&config.data);
    let mut logs = SqliteLogs::new(config.data);
    let _checkpointer = logs
        .checkpointer(
            config.checkpoints.every,
            config.checkpoints.wal_limit,
            |path, error| report_checkpoint(path, &error),
        )
        .map_err(RunError::Checkpointer)?;
    let closed = ingest::Worker::new(&mut logs, &mut registry, &mut handover, config.ingest)?
        .serve(
            channels,
            keys,
            config.line_ceiling,
            incarnation,
            max_frame,
            clock,
        )?;
    info!(peer = closed.name(), "the peer closed its channel");
    Ok(())
}

/// Runs the ingest worker of restore mode on the logs under `config.data`,
/// serving the backup server on `backup` until it closes it, and ticking
/// every `config.ingest.sync` to store what the backup server hands over,
/// measuring time with `clock`. It removes the marker of the restore the
/// starter made once the restore is finished.
///
/// # Errors
///
/// Returns [`RunError`] if a redaction rule is refused, the checkpointer
/// does not start, the channel fails, or the marker cannot be removed.
pub fn ingest_restoring(
    config: IngestConfig,
    backup: &mut UnixStream,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
) -> Result<(), RunError> {
    let _span = info_span!("ingest").entered();
    let mut registry = SqliteRegistryReader::new(&config.data);
    let mut handover = handover::DirectoryHandover::new(&config.data);
    let mut marker = RestoringMarker {
        data: config.data.clone(),
    };
    let mut logs = SqliteLogs::new(config.data);
    let _checkpointer = logs
        .checkpointer(
            config.checkpoints.every,
            config.checkpoints.wal_limit,
            |path, error| report_checkpoint(path, &error),
        )
        .map_err(RunError::Checkpointer)?;
    let mut worker =
        ingest::Worker::new(&mut logs, &mut registry, &mut handover, config.ingest)?.restoring();
    let on_backup = |error| ingest::ServeError {
        peer: Some(ingest::Peer::Backup),
        error,
    };
    let mut server = Server::new(clock);
    server
        .channel::<Backup>(backup, incarnation, Share::WHOLE, None, max_frame)
        .map_err(on_backup)?;
    let mut restoring = RestoreServing {
        worker: &mut worker,
        marker: &mut marker,
        finished: false,
    };
    server
        .serve(&mut restoring)
        .map_err(|failed| ingest::ServeError {
            peer: failed.channel.map(|_| ingest::Peer::Backup),
            error: *failed.error,
        })?;
    info!(
        peer = ingest::Peer::Backup.name(),
        "the peer closed its channel"
    );
    Ok(())
}

struct RestoringMarker {
    data: PathBuf,
}

impl ingest::RestoreMarker for RestoringMarker {
    fn is_present(&self) -> Result<bool, StorageError> {
        taipe_sqlite::is_restoring(&self.data)
    }

    fn remove(&mut self) -> Result<(), StorageError> {
        taipe_sqlite::unmark_restoring(&self.data)
    }
}

/// Serves the backup server in restore mode as [`ingest::Restoring`] does,
/// and on each tick removes the marker once a restore handed over through
/// `incoming/` is finished.
struct RestoreServing<'w, 'a> {
    worker: &'w mut ingest::Worker<'a>,
    marker: &'w mut RestoringMarker,
    finished: bool,
}

impl Handler<Backup> for RestoreServing<'_, '_> {
    fn handle<'r>(
        &mut self,
        request: ingest::backup::Request,
        reply: Reply<'r, Backup>,
    ) -> Result<Sent<'r>, taipe_ipc::Error> {
        self.worker
            .serving_restore(self.marker)
            .handle(request, reply)
    }
}

impl Tick for RestoreServing<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        let taken = self.worker.tick_alone(now);
        if taken.finished && !self.finished {
            ingest::RestoreMarker::remove(self.marker).map_err(|error| {
                taipe_ipc::Error::Io(io::Error::other(format!(
                    "cannot remove the marker of a restore: {error}"
                )))
            })?;
            info!("restored");
            self.finished = true;
        }
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        Some(self.worker.next_tick(now))
    }
}

/// Runs the query worker on the logs and indexes under `config.data`, a
/// thread for each of `channels` with readers of its own, until the query
/// front closes them all, stopping the requests it marks in each channel's
/// cancels table. It checks the front's requests with `keys`.
///
/// # Errors
///
/// Returns the first channel's error, once every thread has ended.
pub fn query(
    config: &QueryConfig,
    channels: Vec<(UnixStream, Cancels)>,
    keys: &WorkerKeys,
    incarnation: IncarnationId,
    max_frame: usize,
) -> Result<(), taipe_ipc::Error> {
    thread::scope(|scope| {
        let threads: Vec<_> = channels
            .into_iter()
            .enumerate()
            .map(|(lane, (mut stream, cancels))| {
                scope.spawn(move || {
                    let _span = info_span!("query", lane).entered();
                    let mut readers = SqliteReaders::new(&config.data);
                    query::Worker::new(&mut readers).serve(
                        &mut stream,
                        Some(&cancels),
                        keys,
                        config.budgets,
                        incarnation,
                        max_frame,
                    )
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| {
                thread
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
            .collect::<Result<Vec<()>, _>>()
            .map(drop)
    })
}

/// Runs an ACL server on the control database under `config.data`, read
/// again whenever it changed, until its front closes `stream`. It opens
/// tickets with `ticket_key`, issues vouchers with `voucher_key`, and
/// reports an identity whose hello was to a key other than the one whose
/// public key is `primary`.
///
/// # Errors
///
/// Returns the channel's error.
pub fn acl(
    config: AclConfig,
    ticket_key: TicketKey,
    voucher_key: VoucherKey,
    primary: [u8; KEY_LEN],
    stream: &mut (impl Read + Write),
    incarnation: IncarnationId,
    max_frame: usize,
) -> Result<(), taipe_ipc::Error> {
    let _span = info_span!("acl").entered();
    let mut registry = SqliteRegistryReader::new(&config.data);
    let tickets = acl::Tickets {
        key: ticket_key,
        listener: config.listener,
        handshake_timeout: config.handshake_timeout,
        primary,
    };
    let vouchers = acl::Vouchers {
        key: voucher_key,
        search: config.search,
        show: config.show,
        drain: config.drain,
    };
    acl::Server::new(
        &mut registry,
        config.acl,
        tickets,
        vouchers,
        config.caps,
        jiff::Timestamp::now(),
    )
    .serve(stream, incarnation, max_frame)
}

/// The ingest front's channels to its worker, its ACL server and its key
/// holder.
pub struct IngestFrontChannels {
    pub worker: compio::net::UnixStream,
    pub acl: compio::net::UnixStream,
    pub key_holder: compio::net::UnixStream,
}

/// The query front's channels to its worker's threads, each with its cancels
/// table, to its ACL server and to its key holder.
pub struct QueryFrontChannels {
    pub workers: Vec<(compio::net::UnixStream, Cancels)>,
    pub acl: compio::net::UnixStream,
    pub key_holder: compio::net::UnixStream,
}

#[derive(Debug, thiserror::Error)]
pub enum FrontError {
    #[error(transparent)]
    Config(#[from] front::ConfigError),
    #[error(transparent)]
    QueryConfig(#[from] query::front::ConfigError),
    #[error(transparent)]
    Channel(#[from] taipe_ipc::Error),
    #[error("a channel's driver stopped before the channel closed")]
    Driver,
}

/// Runs the ingest front: accepts collectors on `listener`, reading hellos to
/// the server's keys whose public keys are `keys`, and passes their requests
/// over `channels` to the ingest worker once the ACL server allows them,
/// until `stop` resolves. Then it ends
/// every connection as the server shuts down, and returns once they have
/// drained, or the drain timeout dropped them, and every channel has
/// closed.
///
/// # Errors
///
/// Returns [`FrontError`] if the configuration is refused or a channel fails.
pub async fn ingest_front(
    config: FrontConfig<front::Config>,
    keys: Vec<[u8; KEY_LEN]>,
    listener: impl Listener,
    channels: IngestFrontChannels,
    incarnation: IncarnationId,
    max_frame: usize,
    stop: impl Future<Output = ()>,
) -> Result<(), FrontError> {
    let (worker, worker_driver) =
        Client::<Ingest>::connect(channels.worker, incarnation, max_frame).await?;
    let worker_driver = compio::runtime::spawn(worker_driver);
    let (acl, acl_driver) = Client::<Acl>::connect(channels.acl, incarnation, max_frame).await?;
    let acl_driver = compio::runtime::spawn(acl_driver);
    let (key_holder, key_holder_driver) =
        Client::<KeyHolder>::connect(channels.key_holder, incarnation, max_frame).await?;
    let key_holder_driver = compio::runtime::spawn(key_holder_driver);
    let front = Rc::new(Front::new(
        config.front,
        config.connection_ttl,
        keys,
        key_holder,
        acl,
        worker,
    )?);
    front.run(listener, stop).await;
    drop(front);
    worker_driver.await.map_err(|_| FrontError::Driver)??;
    acl_driver.await.map_err(|_| FrontError::Driver)??;
    key_holder_driver.await.map_err(|_| FrontError::Driver)??;
    Ok(())
}

/// Runs the query front: accepts query CLIs on `listener`, reading hellos to
/// the server's keys whose public keys are `keys`, and passes their
/// requests, once the ACL server allows them, to the worker's threads over
/// `channels`, until `stop` resolves. Then it ends
/// every connection as the server shuts down, and returns once they have
/// drained, or the drain timeout dropped them, and every channel has closed.
///
/// # Errors
///
/// Returns [`FrontError`] if the configuration is refused or a channel fails.
pub async fn query_front(
    config: FrontConfig<query::front::Config>,
    keys: Vec<[u8; KEY_LEN]>,
    listener: impl Listener,
    channels: QueryFrontChannels,
    incarnation: IncarnationId,
    max_frame: usize,
    stop: impl Future<Output = ()>,
) -> Result<(), FrontError> {
    let mut workers = Vec::new();
    let mut drivers = Vec::new();
    for (stream, cancels) in channels.workers {
        let (worker, driver) =
            Client::<Queries>::connect_cancellable(stream, cancels, incarnation, max_frame).await?;
        workers.push(worker);
        drivers.push(compio::runtime::spawn(driver));
    }
    let (acl, acl_driver) = Client::<Acl>::connect(channels.acl, incarnation, max_frame).await?;
    let acl_driver = compio::runtime::spawn(acl_driver);
    let (key_holder, key_holder_driver) =
        Client::<KeyHolder>::connect(channels.key_holder, incarnation, max_frame).await?;
    let key_holder_driver = compio::runtime::spawn(key_holder_driver);
    let front = Rc::new(query::front::Front::new(
        config.front,
        config.connection_ttl,
        keys,
        key_holder,
        acl,
        workers,
    )?);
    front.run(listener, stop).await;
    drop(front);
    for driver in drivers {
        driver.await.map_err(|_| FrontError::Driver)??;
    }
    acl_driver.await.map_err(|_| FrontError::Driver)??;
    key_holder_driver.await.map_err(|_| FrontError::Driver)??;
    Ok(())
}

/// Runs the indexer on the logs and indexes under `config.data`, with the
/// agents' parsers and a checkpointer beside it, until `stop` returns true.
///
/// # Errors
///
/// Returns the error of starting the checkpointer.
pub fn indexer(
    config: &IndexerConfig,
    watchdog: &dyn Watchdog,
    stop: &dyn Fn() -> bool,
) -> io::Result<()> {
    let _span = info_span!("indexer").entered();
    let mut topics = SqliteIndexes::new(&config.data);
    let _checkpointer = topics.checkpointer(
        config.checkpoints.every,
        config.checkpoints.wal_limit,
        |path, error| report_checkpoint(path, &error),
    )?;
    indexer::run(
        &config.indexer,
        &mut topics,
        taipe_parsers::parsers(),
        watchdog,
        stop,
    );
    Ok(())
}

pub fn verifier(
    config: &VerifierConfig,
    progress: &dyn Watchdog,
    crashed: Option<(TopicId, Lsn)>,
    stop: &dyn Fn() -> bool,
) {
    let _span = info_span!("verifier").entered();
    let mut topics = SqliteReaders::new(&config.data);
    verifier::run(
        &config.verifier,
        config.batch,
        &mut topics,
        taipe_parsers::parsers(),
        progress,
        crashed,
        stop,
    );
}
