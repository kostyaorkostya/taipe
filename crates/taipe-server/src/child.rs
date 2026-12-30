//! A process the starter runs: it adopts what the starter handed it, waits
//! for its start, and runs its role until its channels close or the starter
//! stops it.

use std::env;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use taipe_core::clock::Clock;

use futures_channel::oneshot;
use hex::FromHex;
use rustix::fs::{SealFlags, fcntl_get_seals};
use rustix::process::{Signal, getppid, set_parent_process_death_signal};
use taipe_core::clock::SystemClock;
use taipe_core::log::StorageError;
use taipe_core::{Beat, VERSION};
use taipe_ipc::{CANCEL_SLOTS, Cancels, IncarnationId, PollClient, Stream};
use taipe_log::report_failure;
use taipe_metrics::table::TABLE;
use taipe_metrics::topic::TOPIC_TABLE;
use taipe_metrics::{
    BuildInfo, ManifestError, MetricsPage, MetricsRead, MetricsWrite, NoopTopicMetrics,
    ReadOnlyPage, ReadOnlyTopicPage, TopicManifest, TopicMetricsPage, TopicMetricsRead,
    TopicMetricsWrite,
};
use taipe_redact::{Rule, RulesFile};
use taipe_roles::Mode;
use taipe_roles::heartbeat::ProcessHeartbeat;
use taipe_roles::indexer::Suspect;
use taipe_roles::ingest::{self, backup::Backup};
use taipe_roles::key_holder;
use taipe_roles::query::WorkerSeal;
use taipe_sys::{InheritError, Inherited, SandboxError, SharedTable};
use taipe_wire::auth::{ConnectionKeyRoot, TicketKey, VoucherKey, WorkerKeys};
use taipe_wire::noise::{KEY_LEN, ServerKey, ServerKeys};
use taipe_wire::query::CursorKey;
use taipe_wire::{OsRandom, Random, RandomError};
use zeroize::Zeroizing;

use crate::control::Control;
use crate::temp::TempDirs;
use crate::watchdog::{Beats, Page, Watched};
use crate::{
    FrontError, IngestFrontChannels, Process, QueryFrontChannels, QueryFrontListeners, RunError,
    ServerConfig, WebConfig, WebError,
};

/// Names the starter's pid, which a process checks is its parent's.
pub(crate) const STARTER_VAR: &str = "TAIPE_STARTER";
/// Holds the incarnation id the starter drew, in hex.
pub(crate) const INCARNATION_VAR: &str = "TAIPE_INCARNATION";
/// Holds the server's static public key, in hex, for the admin server to
/// put in the credentials it issues.
pub(crate) const SERVER_KEY_VAR: &str = "TAIPE_SERVER_KEY";
/// Set when the server runs in restore mode.
pub(crate) const RESTORE_VAR: &str = "TAIPE_RESTORE";
/// Holds the SHA-256 of the server's executable, in hex, for the metrics
/// server.
pub(crate) const BUILD_VAR: &str = "TAIPE_BUILD_SHA256";

/// Names of the descriptors the starter hands its processes.
pub(crate) mod fds {
    pub const CONTROL: &str = "control";
    pub const CONFIG: &str = "config";
    pub const KEY: &str = "key";
    pub const PREVIOUS_KEY: &str = "previous-key";
    pub const PUBLIC_KEYS: &str = "public-keys";
    pub const TICKET_KEY: &str = "ticket-key";
    pub const VOUCHER_KEY: &str = "voucher-key";
    pub const CONNECTION_KEY_ROOT: &str = "connection-key-root";
    pub const LISTENER: &str = "listener";
    pub const WORKER: &str = "worker";
    pub const ACL: &str = "acl";
    pub const KEY_HOLDER: &str = "key-holder";
    pub const FRONT: &str = "front";
    pub const CANCELS: &str = "cancels";
    pub const HEARTBEAT: &str = "heartbeat";
    pub const METRICS: &str = "metrics";
    pub const TOPIC_MANIFEST: &str = "topic-manifest";
    pub const TOPIC_METRICS: &str = "topic-metrics";
    pub const BACKUP: &str = "backup";
    pub const RULES: &str = "rules";
    pub const WEB: &str = "web";

    /// Names one of a query channel's lanes, such as `worker-0`, or one of
    /// the previous keys, such as `previous-key-0`.
    pub fn lane(name: &str, lane: usize) -> String {
        format!("{name}-{lane}")
    }

    /// Names the page of `process` handed to the metrics server read-only,
    /// such as `metrics-indexer`.
    pub fn page(process: &str) -> String {
        format!("{METRICS}-{process}")
    }

    /// Returns the process whose page a descriptor named `name` holds, if
    /// [`page`] named it.
    pub fn page_of(name: &str) -> Option<&str> {
        name.strip_prefix(METRICS)?.strip_prefix('-')
    }

    /// Names the per-topic metrics page of `process` handed to the metrics
    /// server read-only, such as `topic-metrics-starter`.
    pub fn topic_page(process: &str) -> String {
        format!("{TOPIC_METRICS}-{process}")
    }

    /// Returns the process whose per-topic metrics page a descriptor named
    /// `name` holds, if [`topic_page`] named it.
    pub fn topic_page_of(name: &str) -> Option<&str> {
        name.strip_prefix(TOPIC_METRICS)?.strip_prefix('-')
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ChildError {
    #[error("the process's parent is not the starter that named itself")]
    Orphaned,
    #[error("{0} is not set as the starter sets it")]
    Environment(&'static str),
    #[error(transparent)]
    Inherit(#[from] InheritError),
    #[error("cannot sandbox the process: {0}")]
    Sandbox(#[from] SandboxError),
    #[error("cannot read the configuration: {0}")]
    Config(String),
    #[error("cannot read the rules: {0}")]
    Rules(String),
    #[error("cannot configure SQLite: {0}")]
    Sqlite(StorageError),
    #[error("the server's key is not 32 bytes")]
    Key,
    #[error("the descriptor `{0}` is not of a size the starter makes it")]
    Size(&'static str),
    #[error("the descriptor `{0}` is not sealed as the starter seals it")]
    Unsealed(&'static str),
    #[error("cannot read the topic manifest: {0}")]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Run(#[from] RunError),
    #[error(transparent)]
    Front(#[from] FrontError),
    #[error(transparent)]
    Web(#[from] WebError),
    #[error(transparent)]
    Channel(#[from] taipe_ipc::Error),
    #[error(transparent)]
    Random(#[from] RandomError),
}

/// Runs this process as `process`, as the starter started it, and returns
/// how it ended.
pub fn run(process: Process, inherited: Result<Inherited, InheritError>) -> ExitCode {
    let child = match inherited
        .map_err(ChildError::from)
        .and_then(|fds| Child::start(process, fds))
    {
        Ok(child) => child,
        Err(error) => {
            report_failure(process.name(), "the process did not start", &error);
            return ExitCode::FAILURE;
        }
    };
    match child.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report_failure(process.name(), "the process failed", &error);
            ExitCode::FAILURE
        }
    }
}

/// A process the starter started, adopted and configured, not yet running.
struct Child {
    process: Process,
    fds: Inherited,
    metrics: MetricsPage,
    heartbeat: Page,
    /// The metrics server's other pages, each with the process it was made
    /// for.
    pages: Vec<(String, ReadOnlyPage)>,
    topic_manifest: Option<TopicManifest>,
    topic_pages: Vec<(String, ReadOnlyTopicPage)>,
    topic_metrics: Option<TopicMetricsPage>,
    config: ServerConfig,
    incarnation: IncarnationId,
    control: UnixStream,
    mode: Mode,
}

impl Child {
    /// Ties this process to the starter, reads the configuration from
    /// `fds`, what it handed over, starts reporting, takes its metrics page,
    /// zeroing its gauges, and maps its heartbeat page.
    fn start(process: Process, mut fds: Inherited) -> Result<Self, ChildError> {
        set_parent_process_death_signal(Some(Signal::KILL)).map_err(io::Error::from)?;
        let starter = env::var(STARTER_VAR)
            .ok()
            .and_then(|pid| pid.parse::<i32>().ok())
            .ok_or(ChildError::Environment(STARTER_VAR))?;
        if getppid().map(|pid| pid.as_raw_nonzero().get()) != Some(starter) {
            return Err(ChildError::Orphaned);
        }
        let incarnation = env::var(INCARNATION_VAR)
            .ok()
            .and_then(|hex| IncarnationId::from_hex(hex).ok())
            .ok_or(ChildError::Environment(INCARNATION_VAR))?;
        let config = read_all(&fds.take_file(fds::CONFIG)?)?;
        let config: ServerConfig = toml::from_str(&String::from_utf8_lossy(&config))
            .map_err(|error| ChildError::Config(error.to_string()))?;
        let sink = config
            .log
            .init(process.name())
            .map_err(|error| ChildError::Config(error.to_string()))?;
        if process.opens_files() {
            taipe_sqlite::spill_statement_journals_past(config.temp.spill)
                .map_err(ChildError::Sqlite)?;
        }
        let metrics = MetricsPage::start(fds.take_file(fds::METRICS)?, &TABLE)?;
        let heartbeat = Page::map(fds.take_file(fds::HEARTBEAT)?)?;
        let pages = Self::map_pages(&mut fds)?;
        let (topic_manifest, topic_pages, topic_metrics) =
            Self::map_topic_metrics(process, &mut fds, config.starter.metrics_max_topics)?;
        let temp = TempDirs::of(config.temp(), incarnation).of_process(process);
        let landlock = process.sandbox(&config.data, &temp, sink).apply()?;
        tracing::info!(landlock = landlock.name(), "sandboxed");
        let control = fds.take_stream(fds::CONTROL)?;
        Ok(Self {
            process,
            fds,
            metrics,
            heartbeat,
            pages,
            topic_manifest,
            topic_pages,
            topic_metrics,
            config,
            incarnation,
            control,
            mode: if env::var_os(RESTORE_VAR).is_some() {
                Mode::Restore
            } else {
                Mode::Serving
            },
        })
    }

    /// Maps read-only every page `fds` holds beside the process's own, and
    /// closes each descriptor: only the metrics server is handed any, and it
    /// must hold none once it narrows.
    fn map_pages(fds: &mut Inherited) -> Result<Vec<(String, ReadOnlyPage)>, ChildError> {
        let names: Vec<String> = fds
            .names()
            .filter_map(fds::page_of)
            .map(str::to_owned)
            .collect();
        names
            .into_iter()
            .map(|process| {
                let page = ReadOnlyPage::map(fds.take_file(&fds::page(&process))?, &TABLE)?;
                Ok((process, page))
            })
            .collect()
    }

    /// Reads and validates the sealed `topic-manifest` and maps any
    /// per-topic metrics pages before narrowing, closing all topic
    /// descriptors immediately.
    #[allow(clippy::type_complexity)]
    fn map_topic_metrics(
        process: Process,
        fds: &mut Inherited,
        max_topics: usize,
    ) -> Result<
        (
            Option<TopicManifest>,
            Vec<(String, ReadOnlyTopicPage)>,
            Option<TopicMetricsPage>,
        ),
        ChildError,
    > {
        if max_topics == 0 {
            return Ok((None, Vec::new(), None));
        }
        if process == Process::Metrics {
            let manifest = Self::take_topic_manifest(fds, max_topics)?;
            let names: Vec<String> = fds
                .names()
                .filter_map(fds::topic_page_of)
                .map(str::to_owned)
                .collect();
            let mut pages = Vec::with_capacity(names.len());
            for owner in names {
                let Some(owner_static) = TOPIC_TABLE
                    .metrics()
                    .iter()
                    .find(|metric| metric.owner == owner)
                    .map(|metric| metric.owner)
                else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unknown per-topic metrics owner `{owner}`"),
                    )
                    .into());
                };
                let fd = fds.take_file(&fds::topic_page(&owner))?;
                let page = ReadOnlyTopicPage::map(fd, &TOPIC_TABLE, owner_static, manifest.len())?;
                pages.push((owner, page));
            }
            return Ok((Some(manifest), pages, None));
        }
        if TOPIC_TABLE.has_owner(process.name()) {
            let manifest = Self::take_topic_manifest(fds, max_topics)?;
            let fd = fds.take_file(fds::TOPIC_METRICS)?;
            let page = TopicMetricsPage::start(fd, &TOPIC_TABLE, process.name(), &manifest)?;
            return Ok((None, Vec::new(), Some(page)));
        }
        Ok((None, Vec::new(), None))
    }

    fn take_topic_manifest(
        fds: &mut Inherited,
        max_topics: usize,
    ) -> Result<TopicManifest, ChildError> {
        let file = Self::take_sealed_fd(fds, fds::TOPIC_MANIFEST)?;
        let len = file.metadata()?.len();
        if len > TopicManifest::MAX_BYTES as u64 {
            return Err(ChildError::Size(fds::TOPIC_MANIFEST));
        }
        let len = usize::try_from(len).map_err(|_| ChildError::Size(fds::TOPIC_MANIFEST))?;
        let mut bytes = vec![0u8; len];
        file.read_exact_at(&mut bytes, 0)?;
        drop(file);
        let manifest = TopicManifest::decode(&bytes)?;
        if manifest.len() > max_topics {
            return Err(ChildError::Size(fds::TOPIC_MANIFEST));
        }
        Ok(manifest)
    }

    /// Waits for the starter's start, then runs the role.
    fn run(mut self) -> Result<(), ChildError> {
        match Control::receive(&self.control)? {
            Some(Control::Start) => {}
            Some(Control::Stop) | None => return Ok(()),
        }
        match self.process {
            Process::IngestWorker => self.run_ingest_worker(),
            Process::IngestAcl | Process::QueryAcl => self.run_acl(),
            Process::IngestKeyHolder | Process::QueryKeyHolder => self.run_key_holder(),
            Process::QueryWorker => {
                let keys = self.take_worker_keys()?;
                let lanes = (0..self.config.query.worker.lanes.get())
                    .map(|lane| {
                        let front = self.fds.take_stream(&fds::lane(fds::FRONT, lane))?;
                        Ok((front, self.take_cancels(lane)?))
                    })
                    .collect::<Result<Vec<_>, ChildError>>()?;
                let mut key = Zeroizing::new([0; CursorKey::LEN]);
                OsRandom.fill(&mut *key)?;
                let seal = WorkerSeal::new(CursorKey::new(key), Box::new(OsRandom));
                let every = self.config.starter.beat_every();
                let topic_metrics = self.topic_metrics();
                crate::query(
                    &self.config.into_query_worker(),
                    lanes,
                    &keys,
                    &seal,
                    self.incarnation,
                    ServerConfig::CHANNEL_FRAME,
                    &(Arc::new(SystemClock) as Arc<dyn Clock + Send + Sync>),
                    &(Arc::new(self.metrics) as Arc<dyn MetricsWrite + Send + Sync>),
                    &topic_metrics,
                    Arc::new(Beats(self.heartbeat)),
                    every,
                )?;
                Ok(())
            }
            Process::Indexer => {
                let stopped = self.watch_stop(|| {})?;
                let topic_metrics = self.topic_metrics();
                let page = self.heartbeat;
                let metrics: Arc<dyn MetricsWrite + Send + Sync> = Arc::new(self.metrics);
                crate::indexer(
                    &self.config.into_indexer(),
                    &Watched::new(page),
                    &|| stopped.load(Ordering::Relaxed),
                    Arc::new(SystemClock),
                    &metrics,
                    &*topic_metrics,
                )?;
                Ok(())
            }
            Process::Verifier => {
                let stopped = self.watch_stop(|| {})?;
                let page = self.heartbeat;
                let crashed = page.suspect().and_then(|(topic, suspect)| match suspect {
                    Suspect::Entry(lsn) => Some((topic, lsn)),
                    Suspect::Training { .. } => None,
                });
                page.clear();
                let watched = Watched::new(page);
                let unnamed: Arc<dyn Beat + Send + Sync> = Arc::new(watched.unnamed());
                let every = self.config.starter.beat_every();
                crate::verifier(
                    &self.config.into_verifier(),
                    &watched,
                    &watched,
                    crashed,
                    &|| stopped.load(Ordering::Relaxed),
                    &SystemClock,
                    &unnamed,
                    every,
                );
                Ok(())
            }
            Process::IngestFront | Process::QueryFront => self.run_front(),
            Process::Admin => {
                let listener = self.fds.take_unix_listener(fds::LISTENER)?;
                let server_key = env::var(SERVER_KEY_VAR)
                    .ok()
                    .and_then(|hex| <[u8; 32]>::from_hex(hex).ok())
                    .ok_or(ChildError::Environment(SERVER_KEY_VAR))?;
                crate::admin(
                    &self.config.data,
                    &listener,
                    server_key,
                    &self.control,
                    self.mode,
                    &OsRandom,
                    &SystemClock,
                    &(Arc::new(Beats(self.heartbeat)) as Arc<dyn ProcessHeartbeat + Send + Sync>),
                    self.config.starter.beat_every(),
                )?;
                Ok(())
            }
            Process::Backup => self.run_backup(),
            Process::Metrics => self.run_metrics(),
            Process::Web => self.run_web(),
        }
    }

    fn run_web(mut self) -> Result<(), ChildError> {
        let listener = self.fds.take_unix_listener(fds::LISTENER)?;
        let front = self.fds.take_stream(fds::FRONT)?;
        let origins = self.config.web.parsed_origins().map_err(|(index, error)| {
            ChildError::Config(format!("web.allowed_origins[{index}]: {error}"))
        })?;
        let web_config = WebConfig::new(self.config.web.max_connections, origins);
        let assets = taipe_web_assets::bundle();
        crate::serve_web(
            &listener,
            front,
            &assets,
            self.incarnation,
            web_config,
            &self.control,
            &SystemClock,
            &self.metrics,
            &Beats(self.heartbeat),
            self.config.starter.beat_every(),
        )?;
        Ok(())
    }

    fn run_metrics(mut self) -> Result<(), ChildError> {
        let listener = self.fds.take_unix_listener(fds::LISTENER)?;
        let sha256 = env::var(BUILD_VAR)
            .ok()
            .and_then(|hex| <[u8; 32]>::from_hex(hex).ok())
            .ok_or(ChildError::Environment(BUILD_VAR))?;
        let mut pages: Vec<(&str, &dyn MetricsRead)> =
            vec![(self.process.name(), &self.metrics as &dyn MetricsRead)];
        pages.extend(
            self.pages
                .iter()
                .map(|(process, page)| (process.as_str(), page as &dyn MetricsRead)),
        );
        let topics = self
            .topic_manifest
            .as_ref()
            .map(|manifest| crate::ServedTopics {
                manifest,
                pages: self
                    .topic_pages
                    .iter()
                    .map(|(process, page)| (process.as_str(), page as &dyn TopicMetricsRead))
                    .collect(),
            });
        let served = crate::Served {
            pages,
            topics,
            build: BuildInfo {
                sha256,
                version: VERSION,
                label: &self.config.starter.build_label,
            },
        };
        crate::serve_metrics(
            &listener,
            &served,
            &self.control,
            &SystemClock,
            &Beats(self.heartbeat),
            self.config.starter.beat_every(),
        )?;
        Ok(())
    }

    fn run_ingest_worker(mut self) -> Result<(), ChildError> {
        let rules = self.take_rules()?;
        let frame = self.config.ingest_frame();
        let every = self.config.starter.beat_every();
        if self.mode == Mode::Restore {
            let mut backup = self.fds.take_stream(fds::BACKUP)?;
            let backup_frame = self.config.backup_frame();
            let metrics: Arc<dyn MetricsWrite + Send + Sync> = Arc::new(self.metrics);
            let heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync> =
                Arc::new(Beats(self.heartbeat));
            crate::ingest_restoring(
                self.config.into_ingest_worker(rules),
                &mut backup,
                self.incarnation,
                backup_frame,
                &SystemClock,
                Arc::new(SystemClock),
                &metrics,
                &heartbeat,
                every,
            )?;
            return Ok(());
        }
        let keys = self.take_worker_keys()?;
        let mut front = self.fds.take_stream(fds::FRONT)?;
        let mut backup = if self.fds.has(fds::BACKUP) {
            Some(self.fds.take_stream(fds::BACKUP)?)
        } else {
            None
        };
        let channels = ingest::Channels {
            front: &mut front,
            backup: backup
                .as_mut()
                .map(|backup| (backup as &mut dyn Stream, self.config.backup_frame())),
        };
        let topic_metrics = self.topic_metrics();
        let metrics: Arc<dyn MetricsWrite + Send + Sync> = Arc::new(self.metrics);
        let heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync> = Arc::new(Beats(self.heartbeat));
        crate::ingest(
            self.config.into_ingest_worker(rules),
            channels,
            &keys,
            self.incarnation,
            frame,
            &SystemClock,
            Arc::new(SystemClock),
            &metrics,
            &*topic_metrics,
            &heartbeat,
            every,
        )?;
        Ok(())
    }

    fn topic_metrics(&mut self) -> Arc<dyn TopicMetricsWrite + Send + Sync> {
        match self.topic_metrics.take() {
            Some(page) => Arc::new(page),
            None => Arc::new(NoopTopicMetrics),
        }
    }

    fn run_backup(mut self) -> Result<(), ChildError> {
        let listener = self.fds.take_unix_listener(fds::LISTENER)?;
        let worker = self.fds.take_stream(fds::WORKER)?;
        let worker =
            PollClient::<Backup>::new(worker, None, self.incarnation, self.config.backup_frame())?;
        let ceiling = self.config.ingest.front.line_ceiling.get();
        crate::backup(
            &self.config.data,
            &listener,
            worker,
            ceiling,
            self.config.backup,
            &self.control,
            &SystemClock,
            &(Arc::new(Beats(self.heartbeat)) as Arc<dyn ProcessHeartbeat + Send + Sync>),
            self.config.starter.beat_every(),
        )?;
        Ok(())
    }

    fn run_acl(mut self) -> Result<(), ChildError> {
        let ticket_key = TicketKey::new(self.take_group_key(fds::TICKET_KEY)?);
        let voucher_key = VoucherKey::new(self.take_group_key(fds::VOUCHER_KEY)?);
        let primary = env::var(SERVER_KEY_VAR)
            .ok()
            .and_then(|hex| <[u8; KEY_LEN]>::from_hex(hex).ok())
            .ok_or(ChildError::Environment(SERVER_KEY_VAR))?;
        let mut front = self.fds.take_stream(fds::FRONT)?;
        let every = self.config.starter.beat_every();
        let config = if self.process == Process::IngestAcl {
            self.config.into_ingest_acl()
        } else {
            self.config.into_query_acl()
        };
        crate::acl(
            config,
            ticket_key,
            voucher_key,
            primary,
            &mut front,
            self.incarnation,
            ServerConfig::CHANNEL_FRAME,
            &SystemClock,
            &(Arc::new(Beats(self.heartbeat)) as Arc<dyn ProcessHeartbeat + Send + Sync>),
            every,
        )?;
        Ok(())
    }

    fn run_key_holder(mut self) -> Result<(), ChildError> {
        let keys = self.take_keys()?;
        let ticket_key = TicketKey::new(self.take_group_key(fds::TICKET_KEY)?);
        let root = ConnectionKeyRoot::new(self.take_group_key(fds::CONNECTION_KEY_ROOT)?);
        let mut front = self.fds.take_stream(fds::FRONT)?;
        let incarnation = self.incarnation;
        let every = self.config.starter.beat_every();
        let heartbeat = Beats(self.heartbeat);
        if self.process == Process::IngestKeyHolder {
            let config = self.config.into_ingest_key_holder();
            let server = key_holder::Server::new(
                keys,
                ticket_key,
                root,
                config.limits,
                config.connection_ttl,
                Arc::new(OsRandom),
            )?;
            server.serve(
                &mut front,
                incarnation,
                ServerConfig::CHANNEL_FRAME,
                &SystemClock,
                &heartbeat,
                every,
            )?;
        } else {
            let config = self.config.into_query_key_holder();
            let server = key_holder::Server::new(
                keys,
                ticket_key,
                root,
                config.limits,
                config.connection_ttl,
                Arc::new(OsRandom),
            )?;
            server.serve(
                &mut front,
                incarnation,
                ServerConfig::CHANNEL_FRAME,
                &SystemClock,
                &heartbeat,
                every,
            )?;
        }
        Ok(())
    }

    fn run_front(mut self) -> Result<(), ChildError> {
        let keys = self.take_public_keys()?;
        let previous: Vec<_> = keys[1..].iter().map(hex::encode).collect();
        tracing::info!(
            public_key = hex::encode(keys[0]),
            previous_keys = ?previous,
            "serving"
        );
        let acl = self.fds.take_stream(fds::ACL)?;
        let key_holder = self.fds.take_stream(fds::KEY_HOLDER)?;
        let (stop, stopped) = oneshot::channel::<()>();
        let mut stop = Some(stop);
        self.watch_stop(move || {
            if let Some(stop) = stop.take() {
                let _ = stop.send(());
            }
        })?;
        let stopped = async {
            let _ = stopped.await;
        };
        let mut proactor = compio::driver::ProactorBuilder::new();
        proactor.thread_pool_limit(Process::RUNTIME_POOL);
        let runtime = compio::runtime::RuntimeBuilder::new()
            .with_proactor(proactor)
            .build()?;
        let every = self.config.starter.beat_every();
        if self.process == Process::IngestFront {
            self.run_ingest_front(keys, acl, key_holder, &runtime, stopped, every)
        } else {
            self.run_query_front(keys, acl, key_holder, &runtime, stopped, every)
        }
    }

    fn run_ingest_front(
        mut self,
        keys: Vec<[u8; KEY_LEN]>,
        acl: UnixStream,
        key_holder: UnixStream,
        runtime: &compio::runtime::Runtime,
        stopped: impl std::future::Future<Output = ()>,
        every: std::time::Duration,
    ) -> Result<(), ChildError> {
        let listener = self.fds.take_listener(fds::LISTENER)?;
        let worker = self.fds.take_stream(fds::WORKER)?;
        let frame = self.config.ingest_frame();
        let metrics: Rc<dyn MetricsWrite> = Rc::new(self.metrics);
        let heartbeat: Rc<dyn ProcessHeartbeat> = Rc::new(Beats(self.heartbeat));
        runtime.block_on(async {
            let channels = IngestFrontChannels {
                worker: compio::net::UnixStream::from_std(worker)?,
                acl: compio::net::UnixStream::from_std(acl)?,
                key_holder: compio::net::UnixStream::from_std(key_holder)?,
            };
            let listener = compio::net::TcpListener::from_std(listener)?;
            crate::ingest_front(
                self.config.into_ingest_front(),
                keys,
                listener,
                channels,
                self.incarnation,
                frame,
                stopped,
                Rc::new(OsRandom),
                Rc::new(SystemClock),
                metrics,
                heartbeat,
                every,
            )
            .await?;
            Ok(())
        })
    }

    fn run_query_front(
        mut self,
        keys: Vec<[u8; KEY_LEN]>,
        acl: UnixStream,
        key_holder: UnixStream,
        runtime: &compio::runtime::Runtime,
        stopped: impl std::future::Future<Output = ()>,
        every: std::time::Duration,
    ) -> Result<(), ChildError> {
        let tcp = if self.fds.has(fds::LISTENER) {
            Some(self.fds.take_listener(fds::LISTENER)?)
        } else {
            None
        };
        let web = if self.fds.has(fds::WEB) {
            Some(self.fds.take_stream(fds::WEB)?)
        } else {
            None
        };
        let max_web_connections = self.config.web.max_connections.get();
        let workers = (0..self.config.query.worker.lanes.get())
            .map(|lane| {
                let worker = self.fds.take_stream(&fds::lane(fds::WORKER, lane))?;
                Ok((worker, self.take_cancels(lane)?))
            })
            .collect::<Result<Vec<_>, ChildError>>()?;
        let metrics: Rc<dyn MetricsWrite> = Rc::new(self.metrics);
        let heartbeat: Rc<dyn ProcessHeartbeat> = Rc::new(Beats(self.heartbeat));
        runtime.block_on(async {
            let channels = QueryFrontChannels {
                workers: workers
                    .into_iter()
                    .map(|(worker, cancels)| {
                        Ok((compio::net::UnixStream::from_std(worker)?, cancels))
                    })
                    .collect::<io::Result<_>>()?,
                acl: compio::net::UnixStream::from_std(acl)?,
                key_holder: compio::net::UnixStream::from_std(key_holder)?,
            };
            let listeners = match (tcp, web) {
                (Some(tcp), Some(stream)) => QueryFrontListeners::Both {
                    tcp: compio::net::TcpListener::from_std(tcp)?,
                    stream: compio::net::UnixStream::from_std(stream)?,
                    max_connections: max_web_connections,
                },
                (Some(tcp), None) => {
                    QueryFrontListeners::Tcp(compio::net::TcpListener::from_std(tcp)?)
                }
                (None, Some(stream)) => QueryFrontListeners::Web {
                    stream: compio::net::UnixStream::from_std(stream)?,
                    max_connections: max_web_connections,
                },
                (None, None) => {
                    return Err(InheritError::Missing(fds::LISTENER.to_owned()).into());
                }
            };
            crate::query_front_with_web(
                self.config.into_query_front(),
                keys,
                listeners,
                channels,
                self.incarnation,
                ServerConfig::CHANNEL_FRAME,
                stopped,
                Rc::new(OsRandom),
                Rc::new(SystemClock),
                metrics,
                heartbeat,
                every,
            )
            .await?;
            Ok(())
        })
    }

    /// Reads the control channel on a thread of its own, calling `stop` once
    /// the starter says to stop or goes away. Returns a flag set as `stop`
    /// is called.
    fn watch_stop(&self, mut stop: impl FnMut() + Send + 'static) -> io::Result<Arc<AtomicBool>> {
        let stopped = Arc::new(AtomicBool::new(false));
        let control = self.control.try_clone()?;
        let flag = Arc::clone(&stopped);
        thread::spawn(move || {
            while let Ok(Some(Control::Start)) = Control::receive(&control) {}
            flag.store(true, Ordering::Relaxed);
            stop();
        });
        Ok(stopped)
    }

    fn take_keys(&mut self) -> Result<ServerKeys, ChildError> {
        let previous = self.config.previous_keys.len();
        // Sized up front: a Vec that grows frees its old buffer with the keys
        // still in it.
        let mut keys = Vec::with_capacity(1 + previous);
        keys.push(self.take_key(fds::KEY)?);
        for at in 0..previous {
            keys.push(self.take_key(&fds::lane(fds::PREVIOUS_KEY, at))?);
        }
        Ok(ServerKeys::new(keys))
    }

    fn take_key(&mut self, name: &str) -> Result<ServerKey, ChildError> {
        let file = self.fds.take_file(name)?;
        if file.metadata()?.len() != KEY_LEN as u64 {
            return Err(ChildError::Key);
        }
        let mut key = Zeroizing::new([0; KEY_LEN]);
        file.read_exact_at(key.as_mut_slice(), 0)?;
        Ok(ServerKey::new(key))
    }

    /// Takes the public keys of the server's keys, the primary key first.
    fn take_public_keys(&mut self) -> Result<Vec<[u8; KEY_LEN]>, ChildError> {
        let bytes = read_all(&self.take_sealed(fds::PUBLIC_KEYS)?)?;
        let (keys, rest) = bytes.as_chunks::<KEY_LEN>();
        if keys.is_empty() || !rest.is_empty() {
            return Err(ChildError::Size(fds::PUBLIC_KEYS));
        }
        Ok(keys.to_vec())
    }

    /// Takes the rules of the file `ingest.worker.rules_file` names, which
    /// the starter hands over when the configuration names one.
    fn take_rules(&mut self) -> Result<Vec<Rule>, ChildError> {
        if self.config.ingest.worker.rules_file.is_none() {
            return Ok(Vec::new());
        }
        let text = read_all(&self.fds.take_file(fds::RULES)?)?;
        let file: RulesFile = toml::from_str(&String::from_utf8_lossy(&text))
            .map_err(|error| ChildError::Rules(error.to_string()))?;
        Ok(file.rules)
    }

    /// Takes the memfd named `name`, failing unless it is sealed against
    /// every change, as the starter seals the memfds it hands over. A file
    /// that cannot be sealed, for which `F_GET_SEALS` fails, is not sealed.
    fn take_sealed(&mut self, name: &'static str) -> Result<File, ChildError> {
        Self::take_sealed_fd(&mut self.fds, name)
    }

    fn take_sealed_fd(fds: &mut Inherited, name: &'static str) -> Result<File, ChildError> {
        let file = fds.take_file(name)?;
        let all = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
        if !fcntl_get_seals(&file).is_ok_and(|seals| seals.contains(all)) {
            return Err(ChildError::Unsealed(name));
        }
        Ok(file)
    }

    /// Takes the key of `LEN` bytes drawn for this start of the group, in
    /// the memfd named `name`.
    fn take_group_key<const LEN: usize>(
        &mut self,
        name: &'static str,
    ) -> Result<Zeroizing<[u8; LEN]>, ChildError> {
        let file = self.take_sealed(name)?;
        if file.metadata()?.len() != LEN as u64 {
            return Err(ChildError::Size(name));
        }
        let mut key = Zeroizing::new([0; LEN]);
        file.read_exact_at(key.as_mut_slice(), 0)?;
        Ok(key)
    }

    /// Takes the keys a worker checks its front's requests with.
    fn take_worker_keys(&mut self) -> Result<WorkerKeys, ChildError> {
        let voucher = VoucherKey::new(self.take_group_key(fds::VOUCHER_KEY)?);
        let root = ConnectionKeyRoot::new(self.take_group_key(fds::CONNECTION_KEY_ROOT)?);
        Ok(WorkerKeys::new(voucher, root))
    }

    fn take_cancels(&mut self, lane: usize) -> Result<Cancels, ChildError> {
        let table = self.fds.take_file(&fds::lane(fds::CANCELS, lane))?;
        Ok(Cancels::new(SharedTable::map(&table, CANCEL_SLOTS)?))
    }
}

/// Reads all of `file` from its start, without moving the offset it shares
/// with the starter.
fn read_all(file: &File) -> io::Result<Zeroizing<Vec<u8>>> {
    let len = usize::try_from(file.metadata()?.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "file too large"))?;
    let mut bytes = Zeroizing::new(vec![0; len]);
    file.read_exact_at(&mut bytes, 0)?;
    Ok(bytes)
}
