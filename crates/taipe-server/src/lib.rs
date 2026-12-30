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
mod json;
mod metrics;
mod pressure;
mod print;
mod readiness;
mod resources;
mod role;
mod scrapes;
pub mod starter;
mod status;
mod storage;
mod temp;
#[cfg(test)]
mod testing;
mod watchdog;
mod web;

use std::future::Future;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::Beat;
use taipe_core::clock::Clock;
use taipe_core::log::{Lsn, ReadLimit, StorageError, TopicId};
use taipe_core::search::CursorSeal;
use taipe_ipc::{Cancels, Client, IncarnationId, Server, Share, Stream};
use taipe_metrics::{MetricsWrite, TopicMetricsWrite, table};
use taipe_redact::RuleError;
use taipe_roles::acl::Acl;
use taipe_roles::heartbeat::{self, Lanes, ProcessHeartbeat};
use taipe_roles::indexer::Watchdog;
use taipe_roles::ingest::Ingest;
use taipe_roles::ingest::backup::Backup;
use taipe_roles::ingest::front::{self, Front, Listener};
use taipe_roles::key_holder::KeyHolder;
use taipe_roles::query::Queries;
use taipe_roles::{acl, indexer, ingest, query, verifier};
use taipe_sqlite::{SqliteIndexes, SqliteLogs, SqliteReaders, SqliteRegistryReader};
use taipe_wire::Random;
use taipe_wire::auth::{self, TicketKey, VoucherKey, WorkerKeys};
use taipe_wire::noise::KEY_LEN;
use tracing::{info, info_span, warn};

pub use admin::admin;
pub use admin_cli::AdminArgs;
pub use backup::backup;
pub use chaos::{ChaosConfig, ChaosError, ChaosMode};
pub use config::{
    CgroupMode, ConfigError, IngestSection, IngestWorkerSection, Listen, QuerySection,
    QueryWorkerSection, RulesFileError, ServerConfig, StarterSection, WebSection,
};
pub use print::PrintArgs;
pub use role::{Process, Role};
pub use scrapes::{Served, ServedTopics, serve_metrics};
pub use status::StatusArgs;
pub use taipe_log::{LogConfig, LogError, LogFormat, LogLevel};
pub use watchdog::Page as HeartbeatPage;
pub use web::{WebConfig, WebError, serve_web};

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
    /// The ingest front's, past which no doc's text is read.
    pub line_ceiling: u64,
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
    /// How long a search's voucher holds: the query front's search budget.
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
    /// The ingest front's, which bounds the text of every doc.
    pub line_ceiling: u64,
}

#[derive(Debug)]
pub struct VerifierConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`.
    pub data: PathBuf,
    pub verifier: verifier::Config,
    /// The indexer's, so the verifier fits the indexer's memory floor.
    pub batch: ReadLimit,
    /// The ingest front's, which bounds the text of every doc.
    pub line_ceiling: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error(transparent)]
    Rule(#[from] RuleError),
    #[error("cannot start the checkpointer: {0}")]
    Checkpointer(io::Error),
    #[error(transparent)]
    Serve(#[from] ingest::ServeError),
}

fn report_checkpoint(path: &Path, error: &StorageError) {
    warn!(path = %path.display(), %error, "checkpoint failed");
}

/// Returns what records a checkpoint's duration into `metrics`.
fn record_checkpoint(
    metrics: &Arc<dyn MetricsWrite + Send + Sync>,
) -> impl FnMut(Duration) + Send + 'static {
    let metrics = Arc::clone(metrics);
    move |took| metrics.time(table::STORAGE_CHECKPOINT_DURATION, took)
}

/// Runs the ingest worker on the logs under `config.data`, following the
/// topic registry in its control database, with a checkpointer beside it,
/// serving `channels` as [`ingest::Worker::serve`] does until a peer closes
/// its channel, and reports which. It checks the front's requests with
/// `keys` and measures time with `clock`, and the checkpointer with
/// `checkpoints_clock`. Both record into `metrics`, and the worker also
/// records per-topic metrics into `topic_metrics`.
///
/// # Errors
///
/// Returns [`RunError`] if a redaction rule is refused, the checkpointer
/// does not start, or a channel fails.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the worker"
)]
pub fn ingest(
    config: IngestConfig,
    channels: ingest::Channels<'_>,
    keys: &WorkerKeys,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
    checkpoints_clock: Arc<dyn Clock + Send + Sync>,
    metrics: &Arc<dyn MetricsWrite + Send + Sync>,
    topic_metrics: &dyn TopicMetricsWrite,
    heartbeat: &Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> Result<(), RunError> {
    let mut registry = SqliteRegistryReader::new(&config.data).beating(heartbeat.clone());
    let mut logs = SqliteLogs::new(config.data).beating(heartbeat.clone());
    let _checkpointer = logs
        .checkpointer(
            config.checkpoints.every,
            config.checkpoints.wal_limit,
            checkpoints_clock,
            record_checkpoint(metrics),
            |path, error| report_checkpoint(path, &error),
        )
        .map_err(RunError::Checkpointer)?;
    let closed = ingest::Worker::new(&mut logs, &mut registry, config.ingest)?.serve(
        channels,
        keys,
        config.line_ceiling,
        incarnation,
        max_frame,
        clock,
        &**metrics,
        topic_metrics,
        &**heartbeat,
        every,
    )?;
    info!(peer = closed.name(), "the peer closed its channel");
    Ok(())
}

/// Runs the ingest worker of restore mode on the logs under `config.data`,
/// serving the backup server on `backup` until it closes it, and syncing
/// with the registry every `config.ingest.sync`, measuring time with
/// `clock`, and the checkpointer with `checkpoints_clock`, recording its
/// checkpoints into `metrics`. Finishing the restore removes the marker the
/// starter made.
///
/// # Errors
///
/// Returns [`RunError`] if a redaction rule is refused, the checkpointer
/// does not start, or the channel fails.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the worker"
)]
pub fn ingest_restoring(
    config: IngestConfig,
    backup: &mut UnixStream,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
    checkpoints_clock: Arc<dyn Clock + Send + Sync>,
    metrics: &Arc<dyn MetricsWrite + Send + Sync>,
    heartbeat: &Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> Result<(), RunError> {
    let mut registry = SqliteRegistryReader::new(&config.data).beating(heartbeat.clone());
    let mut marker = RestoringMarker {
        data: config.data.clone(),
    };
    let mut logs = SqliteLogs::new(config.data).beating(heartbeat.clone());
    let _checkpointer = logs
        .checkpointer(
            config.checkpoints.every,
            config.checkpoints.wal_limit,
            checkpoints_clock,
            record_checkpoint(metrics),
            |path, error| report_checkpoint(path, &error),
        )
        .map_err(RunError::Checkpointer)?;
    let mut worker = ingest::Worker::new(&mut logs, &mut registry, config.ingest)?.restoring();
    let on_backup = |error| ingest::ServeError::new(Some(ingest::Peer::Backup), error);
    let mut server = Server::new(clock);
    server
        .channel::<Backup>(backup, incarnation, Share::WHOLE, None, max_frame)
        .map_err(on_backup)?;
    server
        .serve(
            &mut worker
                .serving_restore(&mut marker, clock)
                .beating(&**heartbeat, every),
        )
        .map_err(|failed| {
            ingest::ServeError::new(failed.channel.map(|_| ingest::Peer::Backup), *failed.error)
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

/// Runs the query worker on the logs and indexes under `config.data`, a
/// thread for each of `channels` with readers of its own, until the query
/// front closes them all, stopping the requests it marks in each channel's
/// cancels table. It checks the front's requests with `keys`, seals and
/// opens cursors with `seal`, tells searches' deadlines by `clock`, and
/// records into `metrics` and `topic_metrics`.
///
/// # Errors
///
/// Returns the first channel's error, once every thread has ended.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the query worker"
)]
pub fn query(
    config: &QueryConfig,
    channels: Vec<(UnixStream, Cancels)>,
    keys: &WorkerKeys,
    seal: &dyn CursorSeal,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &Arc<dyn Clock + Send + Sync>,
    metrics: &Arc<dyn MetricsWrite + Send + Sync>,
    topic_metrics: &Arc<dyn TopicMetricsWrite + Send + Sync>,
    heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> Result<(), taipe_ipc::Error> {
    let lanes = Lanes::of(heartbeat, channels.len());
    thread::scope(|scope| {
        let threads: Vec<_> = channels
            .into_iter()
            .zip(lanes)
            .enumerate()
            .map(|(at, ((mut stream, cancels), lane))| {
                let clock = Arc::clone(clock);
                scope.spawn(move || {
                    let _span = info_span!("query", lane = at).entered();
                    let mut readers = SqliteReaders::new(&config.data, config.line_ceiling)
                        .beating(Arc::new(lane.clone()));
                    query::Worker::new(
                        &mut readers,
                        seal,
                        clock,
                        Arc::clone(metrics),
                        Arc::clone(topic_metrics),
                    )
                    .serve(
                        &mut stream,
                        Some(&cancels),
                        keys,
                        incarnation,
                        max_frame,
                        &lane,
                        every,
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
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the ACL server"
)]
pub fn acl(
    config: AclConfig,
    ticket_key: TicketKey,
    voucher_key: VoucherKey,
    primary: [u8; KEY_LEN],
    stream: &mut dyn Stream,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
    heartbeat: &Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> Result<(), taipe_ipc::Error> {
    let mut registry = SqliteRegistryReader::new(&config.data).beating(heartbeat.clone());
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
        clock.wall(),
        clock,
    )
    .serve(stream, incarnation, max_frame, &**heartbeat, every)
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
    #[error(transparent)]
    Mux(#[from] query::front::MuxDriverError),
    #[error("web-bridge channel failed: {0}")]
    MuxFailed(String),
    #[error("a channel's driver stopped before the channel closed")]
    Driver,
}

/// Runs the ingest front: accepts collectors on `listener`, reading hellos to
/// the server's keys whose public keys are `keys`, and passes their requests
/// over `channels` to the ingest worker once the ACL server allows them,
/// until `stop` resolves. Then it ends
/// every connection as the server shuts down, and returns once they have
/// drained, or the drain timeout dropped them, and every channel has
/// closed. Records what it reads and answers into `metrics`.
///
/// # Errors
///
/// Returns [`FrontError`] if the configuration is refused or a channel fails.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the front"
)]
pub async fn ingest_front(
    config: FrontConfig<front::Config>,
    keys: Vec<[u8; KEY_LEN]>,
    listener: impl Listener,
    channels: IngestFrontChannels,
    incarnation: IncarnationId,
    max_frame: usize,
    stop: impl Future<Output = ()>,
    random: Rc<dyn Random>,
    clock: Rc<dyn Clock>,
    metrics: Rc<dyn MetricsWrite>,
    heartbeat: Rc<dyn ProcessHeartbeat>,
    every: Duration,
) -> Result<(), FrontError> {
    let (worker, worker_driver) =
        Client::<Ingest>::connect(channels.worker, incarnation, max_frame).await?;
    let worker_driver = compio::runtime::spawn(worker_driver);
    let (acl, acl_driver) = Client::<Acl>::connect(channels.acl, incarnation, max_frame).await?;
    let acl_driver = compio::runtime::spawn(acl_driver);
    let (key_holder, key_holder_driver) =
        Client::<KeyHolder>::connect(channels.key_holder, incarnation, max_frame).await?;
    let key_holder_driver = compio::runtime::spawn(key_holder_driver);
    let beat = compio::runtime::spawn(heartbeat::beat_on(heartbeat, every, Rc::clone(&clock)));
    let front = Rc::new(Front::new(
        config.front,
        config.connection_ttl,
        keys,
        key_holder,
        acl,
        worker,
        random,
        clock,
        metrics,
    )?);
    front.run(listener, stop).await;
    drop(beat);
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
/// Records what it reads, queues and answers into `metrics`.
///
/// # Errors
///
/// Returns [`FrontError`] if the configuration is refused or a channel fails.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the front"
)]
pub async fn query_front(
    config: FrontConfig<query::front::Config>,
    keys: Vec<[u8; KEY_LEN]>,
    listener: impl Listener,
    channels: QueryFrontChannels,
    incarnation: IncarnationId,
    max_frame: usize,
    stop: impl Future<Output = ()>,
    random: Rc<dyn Random>,
    clock: Rc<dyn Clock>,
    metrics: Rc<dyn MetricsWrite>,
    heartbeat: Rc<dyn ProcessHeartbeat>,
    every: Duration,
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
    let beat = compio::runtime::spawn(heartbeat::beat_on(heartbeat, every, Rc::clone(&clock)));
    let front = Rc::new(query::front::Front::new(
        config.front,
        config.connection_ttl,
        keys,
        key_holder,
        acl,
        workers,
        random,
        clock,
        metrics,
    )?);
    front.run(listener, stop).await;
    drop(beat);
    drop(front);
    for driver in drivers {
        driver.await.map_err(|_| FrontError::Driver)??;
    }
    acl_driver.await.map_err(|_| FrontError::Driver)??;
    key_holder_driver.await.map_err(|_| FrontError::Driver)??;
    Ok(())
}

/// Listeners handed to the query front process: TCP `query`, `web-bridge`
/// mux socketpair, or both.
pub enum QueryFrontListeners {
    Tcp(compio::net::TcpListener),
    Web {
        stream: compio::net::UnixStream,
        max_connections: usize,
    },
    Both {
        tcp: compio::net::TcpListener,
        stream: compio::net::UnixStream,
        max_connections: usize,
    },
}

/// Runs the query front with TCP `query`, `web-bridge` mux, or both under one
/// unified listener, completing all channel hellos (including `web-bridge`)
/// before announcing serving, and running the post-drain mux half-close
/// shutdown after connection draining completes.
#[expect(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the front"
)]
pub async fn query_front_with_web(
    config: FrontConfig<query::front::Config>,
    keys: Vec<[u8; KEY_LEN]>,
    listeners: QueryFrontListeners,
    channels: QueryFrontChannels,
    incarnation: IncarnationId,
    max_frame: usize,
    stop: impl Future<Output = ()>,
    random: Rc<dyn Random>,
    clock: Rc<dyn Clock>,
    metrics: Rc<dyn MetricsWrite>,
    heartbeat: Rc<dyn ProcessHeartbeat>,
    every: Duration,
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
    let (listener, mux_shutdown, mux_only) = match listeners {
        QueryFrontListeners::Tcp(tcp) => (query::front::QueryListener::tcp(tcp), None, false),
        QueryFrontListeners::Web {
            stream,
            max_connections,
        } => {
            let mux_config = taipe_web::MuxConfig::for_max_streams(max_connections)
                .map_err(query::front::MuxDriverError::Config)?;
            let (mux, shutdown) = query::front::MuxDriver::connect(
                stream,
                incarnation,
                mux_config,
                config.front.accepting.write_timeout,
            )
            .await?;
            (query::front::QueryListener::mux(mux), Some(shutdown), true)
        }
        QueryFrontListeners::Both {
            tcp,
            stream,
            max_connections,
        } => {
            let mux_config = taipe_web::MuxConfig::for_max_streams(max_connections)
                .map_err(query::front::MuxDriverError::Config)?;
            let (mux, shutdown) = query::front::MuxDriver::connect(
                stream,
                incarnation,
                mux_config,
                config.front.accepting.write_timeout,
            )
            .await?;
            (
                query::front::QueryListener::both(tcp, mux),
                Some(shutdown),
                false,
            )
        }
    };
    let beat = compio::runtime::spawn(heartbeat::beat_on(heartbeat, every, Rc::clone(&clock)));
    let front = Rc::new(query::front::Front::new(
        config.front,
        config.connection_ttl,
        keys,
        key_holder,
        acl,
        workers,
        random,
        clock,
        metrics,
    )?);
    front.run(listener, stop).await;
    let mux_result = match mux_shutdown {
        Some(shutdown) => {
            shutdown
                .shutdown(query::front::MuxDriver::POST_DRAIN_SHUTDOWN_TIMEOUT)
                .await
        }
        None => Ok(()),
    };
    drop(beat);
    drop(front);
    for driver in drivers {
        driver.await.map_err(|_| FrontError::Driver)??;
    }
    acl_driver.await.map_err(|_| FrontError::Driver)??;
    key_holder_driver.await.map_err(|_| FrontError::Driver)??;
    if mux_only && let Err(error) = mux_result {
        return Err(FrontError::MuxFailed(error));
    }
    Ok(())
}

/// Runs the indexer on the logs and indexes under `config.data`, with the
/// agents' parsers and a checkpointer beside it, telling the time by
/// `clock` and recording into `metrics` and `topic_metrics`, until `stop`
/// returns true.
///
/// # Errors
///
/// Returns the error of starting the checkpointer.
pub fn indexer(
    config: &IndexerConfig,
    watchdog: &dyn Watchdog,
    stop: &dyn Fn() -> bool,
    clock: Arc<dyn Clock + Send + Sync>,
    metrics: &Arc<dyn MetricsWrite + Send + Sync>,
    topic_metrics: &dyn TopicMetricsWrite,
) -> io::Result<()> {
    let mut topics = SqliteIndexes::new(&config.data, config.line_ceiling);
    let _checkpointer = topics.checkpointer(
        config.checkpoints.every,
        config.checkpoints.wal_limit,
        Arc::clone(&clock),
        record_checkpoint(metrics),
        |path, error| report_checkpoint(path, &error),
    )?;
    indexer::run(
        &config.indexer,
        &mut topics,
        taipe_parsers::parsers(config.line_ceiling),
        watchdog,
        stop,
        Box::new(clock),
        &**metrics,
        topic_metrics,
    );
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the verifier"
)]
pub fn verifier(
    config: &VerifierConfig,
    progress: &dyn Watchdog,
    place: &dyn verifier::Place,
    crashed: Option<(TopicId, Lsn)>,
    stop: &dyn Fn() -> bool,
    clock: &dyn Clock,
    beat: &Arc<dyn Beat + Send + Sync>,
    every: Duration,
) {
    let mut topics =
        SqliteReaders::new(&config.data, config.line_ceiling).beating(Arc::clone(beat));
    verifier::run(
        &config.verifier,
        config.batch,
        &mut topics,
        taipe_parsers::parsers(config.line_ceiling),
        progress,
        place,
        crashed,
        stop,
        clock,
        &**beat,
        every,
    );
}
