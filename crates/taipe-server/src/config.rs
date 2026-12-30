use std::ffi::OsString;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::ReadLimit;
use taipe_core::registry::Capability;
use taipe_redact::{RedactionRules, Rule, RuleError, RulesFile};
use taipe_roles::backup::Batching;
use taipe_roles::{acl, indexer, ingest, query, verifier};
use taipe_web::{Mux, MuxConfig, MuxConfigError, Origin, OriginError};
use taipe_wire::auth::Listener;

use crate::Process;
use crate::chaos::{ChaosConfig, ChaosError, ChaosMode};
use crate::resources::{Resources, ResourcesError};
use crate::{
    AclConfig, Checkpoints, FrontConfig, IndexerConfig, IngestConfig, KeyHolderConfig, LogConfig,
    QueryConfig, VerifierConfig,
};

/// The server's configuration file, which every process reads whole and
/// takes its part of.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`, and
    /// the control database under `control/`. An absolute path.
    pub data: PathBuf,
    /// The file holding the server's static private key, 32 bytes. A
    /// relative path is looked up in `$CREDENTIALS_DIRECTORY` when systemd
    /// sets it.
    pub key: PathBuf,
    /// Files of keys the server held before `key`, looked up as `key` is.
    /// The server still answers clients that pin one, and issues
    /// credentials that pin `key`.
    #[serde(default)]
    pub previous_keys: Vec<PathBuf>,
    #[serde(default)]
    pub temp: TempSection,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub listen: Listen,
    /// How the ingest worker and the indexer checkpoint their databases.
    #[serde(default)]
    pub checkpoints: Checkpoints,
    pub ingest: IngestSection,
    #[serde(default)]
    pub query: QuerySection,
    #[serde(default)]
    pub web: WebSection,
    #[serde(default)]
    pub indexer: indexer::Config,
    #[serde(default)]
    pub starter: StarterSection,
    #[serde(default)]
    pub resources: Resources,
    #[serde(default)]
    pub chaos: ChaosConfig,
    #[serde(default)]
    pub verifier: verifier::Config,
    /// How the backup server hands a restore or an unarchiving to the
    /// ingest worker.
    #[serde(default)]
    pub backup: Batching,
}

/// Where the processes that open files keep SQLite's temporary files, and
/// how much of a statement journal each keeps in memory first.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TempSection {
    /// An absolute path; `tmp/` under `data` unless given.
    pub path: Option<PathBuf>,
    /// Bytes of a statement journal kept in memory before it goes to a
    /// file; 0 sends every one to a file. At most `i32::MAX`.
    #[serde(default = "TempSection::default_spill")]
    pub spill: u32,
}

impl TempSection {
    fn default_spill() -> u32 {
        1 << 20
    }
}

impl Default for TempSection {
    fn default() -> Self {
        Self {
            path: None,
            spill: Self::default_spill(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StarterSection {
    /// How long the indexer may work on what its heartbeat names, parsing
    /// one entry or running one training, before it is killed and that
    /// suspect blamed, such as `30s`.
    #[serde(
        default = "StarterSection::default_suspect_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub suspect_timeout: Duration,
    /// How long the indexer may go without a heartbeat while its heartbeat
    /// names nothing, as it waits for the logs to grow, recovers an index or
    /// applies a batch, before the starter takes it as hung and kills it,
    /// such as `10m`.
    #[serde(
        default = "StarterSection::default_heartbeat_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub heartbeat_timeout: Duration,
    #[serde(default)]
    pub cgroups: CgroupMode,
    /// What the operator names the running build by, such as a revision; the
    /// server gives it no meaning.
    #[serde(default)]
    pub build_label: String,
    /// Live topics tracked individually for per-topic metrics in `/metrics`,
    /// frozen at startup; 0 disables per-topic metrics.
    #[serde(default = "StarterSection::default_metrics_max_topics")]
    pub metrics_max_topics: usize,
}

/// Whether the starter runs its processes in cgroups.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CgroupMode {
    /// Uses the starter's cgroup if delegated and the controllers it has,
    /// and warns of what it lacks.
    #[default]
    Auto,
    /// Refuses to start without a delegated cgroup with the cpu and memory
    /// controllers.
    Require,
    Off,
}

impl StarterSection {
    /// The longest `build_label`, in bytes: the longest label value
    /// `VictoriaMetrics` keeps by default (`maxLabelValueLen` in its
    /// `lib/timeserieslimits`), so that every scraper in mind reads
    /// `taipe_build_info` alike.
    pub const MAX_BUILD_LABEL: usize = 4096;
    pub const DEFAULT_METRICS_MAX_TOPICS: usize = 64;
    pub const MAX_METRICS_TOPICS: usize = 128;

    /// How often a process beats while it waits for work: a quarter of
    /// `heartbeat_timeout`, which leaves three quarters for the longest step
    /// between two beats.
    pub fn beat_every(&self) -> Duration {
        self.heartbeat_timeout / 4
    }

    fn default_suspect_timeout() -> Duration {
        Duration::from_secs(30)
    }

    fn default_heartbeat_timeout() -> Duration {
        Duration::from_mins(10)
    }

    fn default_metrics_max_topics() -> usize {
        Self::DEFAULT_METRICS_MAX_TOPICS
    }
}

impl Default for StarterSection {
    fn default() -> Self {
        Self {
            suspect_timeout: Self::default_suspect_timeout(),
            heartbeat_timeout: Self::default_heartbeat_timeout(),
            cgroups: CgroupMode::default(),
            build_label: String::new(),
            metrics_max_topics: Self::default_metrics_max_topics(),
        }
    }
}

/// Where the server listens when it is not handed its sockets.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listen {
    pub ingest: Option<SocketAddr>,
    pub query: Option<SocketAddr>,
    /// The path of the admin socket, which the starter makes readable and
    /// writable by its own user alone; unset for no admin server.
    pub admin: Option<PathBuf>,
    /// The path of the backup socket, made as the admin socket is; unset
    /// for no backup server.
    pub backup: Option<PathBuf>,
    /// The path of the metrics socket, made as the admin socket is; unset
    /// for no metrics server.
    pub metrics: Option<PathBuf>,
    /// The path of the web socket, made as the admin socket is; unset for no
    /// web server.
    pub web: Option<PathBuf>,
}

impl Listen {
    /// Returns the Unix sockets' keys, each with its path.
    fn paths(&self) -> [(&'static str, &Option<PathBuf>); 4] {
        [
            ("admin", &self.admin),
            ("backup", &self.backup),
            ("metrics", &self.metrics),
            ("web", &self.web),
        ]
    }

    /// Returns the keys of the first two sockets set to the same path.
    fn shared_path(&self) -> Option<(&'static str, &'static str)> {
        let paths = self.paths();
        paths.iter().enumerate().find_map(|(at, &(first, path))| {
            let path = path.as_ref()?;
            paths[at + 1..]
                .iter()
                .find(|&&(_, other)| other.as_ref() == Some(path))
                .map(|&(second, _)| (first, second))
        })
    }
}

/// Where a path leads once the directories it names are made: the deepest
/// directory it names that exists, found as the kernel resolves the path,
/// and the names below that directory, each `..` among them taken back off
/// the name before it.
struct Location {
    dir: PathBuf,
    below: Vec<OsString>,
}

impl Location {
    /// Returns where the absolute `path` leads.
    fn of(path: &Path) -> Self {
        let mut location = Self {
            dir: PathBuf::from("/"),
            below: Vec::new(),
        };
        for component in path.components() {
            match component {
                Component::Normal(name)
                    if location.below.is_empty()
                        && fs::metadata(location.dir.join(name))
                            .is_ok_and(|found| found.is_dir()) =>
                {
                    location.dir.push(name);
                }
                Component::Normal(name) => location.below.push(name.to_owned()),
                Component::ParentDir if location.below.is_empty() => location.dir.push(".."),
                Component::ParentDir => {
                    location.below.pop();
                }
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
            }
        }
        location
    }

    /// Whether `inner` leads to what `self` leads to or below it, telling
    /// directories apart by their device and inode, so that `inner` reaching
    /// `self` through a symbolic link, a `..`, or a bind mount of `self` or
    /// of a directory above it is seen. A bind mount of a directory inside
    /// `self` is not: `..` at its root leaves the mount.
    fn holds(&self, inner: &Self) -> bool {
        let at = Self::identity(&self.dir);
        if !self.below.is_empty() {
            return Self::identity(&inner.dir) == at && inner.below.starts_with(&self.below);
        }
        let mut dir = inner.dir.clone();
        let mut found = Self::identity(&dir);
        while let Some(here) = found {
            if Some(here) == at {
                return true;
            }
            dir.push("..");
            found = Self::identity(&dir).filter(|&up| up != here);
        }
        false
    }

    /// Returns the device and inode of the directory at `dir`.
    fn identity(dir: &Path) -> Option<(u64, u64)> {
        fs::metadata(dir)
            .ok()
            .map(|found| (found.dev(), found.ino()))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestSection {
    pub worker: IngestWorkerSection,
    #[serde(default)]
    pub front: ingest::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
    /// The longest a connection lasts, such as `30m`: each lasts a time
    /// drawn between half this and this. At least
    /// [`ServerConfig::MIN_CONNECTION_TTL`].
    #[serde(
        default = "default_connection_ttl",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub connection_ttl: Duration,
}

/// The ingest worker's section, of which the server makes its
/// [`ingest::Config`].
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestWorkerSection {
    /// Redaction rules, after those of `rules_file`.
    pub rules: Option<Vec<Rule>>,
    /// A file of redaction rules, which the starter reads.
    pub rules_file: Option<PathBuf>,
    /// Time between checks of the topic registry for topics created or
    /// deleted, such as `1s`.
    #[serde(
        default = "IngestWorkerSection::default_sync",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub sync: Duration,
    #[serde(default)]
    pub backup_share: ingest::BackupShare,
}

impl IngestWorkerSection {
    fn default_sync() -> Duration {
        Duration::from_secs(1)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySection {
    #[serde(default)]
    pub worker: QueryWorkerSection,
    #[serde(default)]
    pub front: query::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
    /// As `ingest.connection_ttl`, for query connections.
    #[serde(
        default = "default_connection_ttl",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub connection_ttl: Duration,
}

impl Default for QuerySection {
    fn default() -> Self {
        Self {
            worker: QueryWorkerSection::default(),
            front: query::front::Config::default(),
            acl: acl::Config::default(),
            connection_ttl: default_connection_ttl(),
        }
    }
}

fn default_connection_ttl() -> Duration {
    Duration::from_mins(30)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebSection {
    /// Concurrent HTTP and WebSocket connections served by `web` and logical
    /// streams tracked on the `web-bridge` mux channel.
    #[serde(default = "WebSection::default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Optional closed-world allowlist of `http` or `https` origins permitted
    /// on `GET /ws`.
    #[serde(default)]
    pub allowed_origins: Vec<String>,
}

impl WebSection {
    fn default_max_connections() -> NonZeroUsize {
        const { NonZeroUsize::new(Mux::DEFAULT_MAX_STREAMS).unwrap() }
    }

    pub fn parsed_origins(&self) -> Result<Vec<Origin>, (usize, OriginError)> {
        self.allowed_origins
            .iter()
            .enumerate()
            .map(|(index, raw)| Origin::parse(raw.as_bytes()).map_err(|error| (index, error)))
            .collect()
    }

    fn validate(&self) -> Result<(), ConfigError> {
        MuxConfig::for_max_streams(self.max_connections.get())?;
        if let Err((index, error)) = self.parsed_origins() {
            return Err(ConfigError::WebOrigin { index, error });
        }
        Ok(())
    }
}

impl Default for WebSection {
    fn default() -> Self {
        Self {
            max_connections: Self::default_max_connections(),
            allowed_origins: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryWorkerSection {
    /// Threads of the query worker, each with a channel of its own, so
    /// requests that run at once.
    #[serde(default = "QueryWorkerSection::default_lanes")]
    pub lanes: NonZeroUsize,
}

impl QueryWorkerSection {
    fn default_lanes() -> NonZeroUsize {
        const { NonZeroUsize::new(2).unwrap() }
    }
}

impl Default for QueryWorkerSection {
    fn default() -> Self {
        Self {
            lanes: Self::default_lanes(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    IngestFront(#[from] ingest::front::ConfigError),
    #[error(transparent)]
    QueryFront(#[from] query::front::ConfigError),
    #[error("ingest.worker.rules: {0}")]
    Rule(#[from] RuleError),
    #[error(
        "ingest.worker.rules or ingest.worker.rules_file must be given, as no rules are built in"
    )]
    NoRules,
    #[error(
        "data must be an absolute path: each process resolves it alone, and a sandboxed one \
         cannot look up its working directory"
    )]
    RelativeData,
    #[error("temp.path must be an absolute path, as data must")]
    RelativeTemp,
    #[error("listen.{0} must be an absolute path, as data must")]
    RelativeSocket(&'static str),
    #[error("temp.spill must be at most {}", i32::MAX)]
    SpillPastInt,
    #[error("listen.{1} must be a path other than listen.{0}, as each is a socket of its own")]
    SharedSocketPath(&'static str, &'static str),
    #[error(
        "listen.{key} must be a path outside data, and {} is in it",
        .path.display()
    )]
    SocketInData { key: &'static str, path: PathBuf },
    #[error("ingest.worker.sync must be longer than zero")]
    ZeroSync,
    #[error(
        "starter.heartbeat_timeout must be at least twice indexer.poll, as an idle indexer beats \
         once a poll"
    )]
    HeartbeatShorterThanPoll,
    #[error(
        "starter.suspect_timeout must be longer than zero and at most starter.heartbeat_timeout"
    )]
    SuspectTimeout,
    #[error(
        "starter.build_label must be at most {} bytes, the longest label value VictoriaMetrics \
         keeps by default",
        StarterSection::MAX_BUILD_LABEL
    )]
    LongBuildLabel,
    #[error(
        "starter.metrics_max_topics must be at most {}",
        StarterSection::MAX_METRICS_TOPICS
    )]
    MetricsMaxTopics,
    #[error(transparent)]
    Resources(#[from] ResourcesError),
    #[error(transparent)]
    Chaos(#[from] ChaosError),
    #[error("verifier.every must be longer than zero")]
    VerifierEvery,
    #[error("chaos weighs the verifier, which verifier.enabled = false leaves off")]
    ChaosWithoutVerifier,
    #[error("backup.batch_bytes must be more than zero")]
    ZeroBatch,
    #[error(
        "backup.batch_bytes must be at most {}, the longest frame of the backup server's channel",
        u32::MAX
    )]
    BatchPastFrame,
    #[error(
        "ingest.front.line_ceiling must leave an entry room in a backup's record, of {} bytes",
        taipe_backup::Writer::MAX_RECORD
    )]
    LineCeilingPastBackups,
    #[error(
        "backup.in_flight_bytes must be at least twice backup.batch_bytes, so that one call waits \
         while the ingest worker runs another"
    )]
    InFlightBelowTwoBatches,
    #[error(
        "ingest.front.max_connections_per_identity, or max_connections if lower, must be at most \
         {0}, so that an answer naming each connection a hello fences fits a frame of the ingest \
         front's ACL channel"
    )]
    FencesPastFrame(usize),
    #[error("web.max_connections: {0}")]
    WebMaxConnections(#[from] MuxConfigError),
    #[error("web.allowed_origins[{index}]: {error}")]
    WebOrigin { index: usize, error: OriginError },
    #[error(
        "{0}.connection_ttl must be at least {least:#}, so that each connection lasts at least \
         half that",
        least = jiff::SignedDuration::try_from(ServerConfig::MIN_CONNECTION_TTL)
            .expect("the least TTL fits a signed duration")
    )]
    ConnectionTtl(&'static str),
}

impl ServerConfig {
    /// Refuses a socket path that leads into `data` as the file system holds
    /// them now, in a configuration [`Self::validate`] passed.
    ///
    /// # Errors
    ///
    /// Returns the first socket path refused, as configured.
    pub fn validate_socket_paths(&self) -> Result<(), ConfigError> {
        let data = Location::of(&self.data);
        for (key, path) in self.listen.paths() {
            if let Some(path) = path
                && data.holds(&Location::of(path))
            {
                return Err(ConfigError::SocketInData {
                    key,
                    path: path.clone(),
                });
            }
        }
        Ok(())
    }

    /// Checks what each process would refuse once started, and the
    /// resources, so that the starter refuses them before starting any.
    ///
    /// # Errors
    ///
    /// Returns the first setting refused.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_for(self.listen.web.is_some())
    }

    pub(crate) fn validate_for(&self, web_runs: bool) -> Result<(), ConfigError> {
        if self.data.is_relative() {
            return Err(ConfigError::RelativeData);
        }
        if self
            .temp
            .path
            .as_ref()
            .is_some_and(|path| path.is_relative())
        {
            return Err(ConfigError::RelativeTemp);
        }
        if let Some((key, _)) = self
            .listen
            .paths()
            .into_iter()
            .find(|(_, path)| path.as_ref().is_some_and(|path| path.is_relative()))
        {
            return Err(ConfigError::RelativeSocket(key));
        }
        if i32::try_from(self.temp.spill).is_err() {
            return Err(ConfigError::SpillPastInt);
        }
        if let Some((first, second)) = self.listen.shared_path() {
            return Err(ConfigError::SharedSocketPath(first, second));
        }
        for (service, ttl) in [
            ("ingest", self.ingest.connection_ttl),
            ("query", self.query.connection_ttl),
        ] {
            if ttl < Self::MIN_CONNECTION_TTL {
                return Err(ConfigError::ConnectionTtl(service));
            }
        }
        if crate::backup::max_record(self.ingest.front.line_ceiling.get())
            > taipe_backup::Writer::MAX_RECORD
        {
            return Err(ConfigError::LineCeilingPastBackups);
        }
        self.ingest.front.validate()?;
        self.query.front.validate()?;
        self.web.validate()?;
        if self.ingest.worker.sync.is_zero() {
            return Err(ConfigError::ZeroSync);
        }
        let starter = &self.starter;
        if starter.heartbeat_timeout.is_zero()
            || starter.heartbeat_timeout < self.indexer.poll.saturating_mul(2)
        {
            return Err(ConfigError::HeartbeatShorterThanPoll);
        }
        if starter.suspect_timeout.is_zero() || starter.suspect_timeout > starter.heartbeat_timeout
        {
            return Err(ConfigError::SuspectTimeout);
        }
        if starter.build_label.len() > StarterSection::MAX_BUILD_LABEL {
            return Err(ConfigError::LongBuildLabel);
        }
        if starter.metrics_max_topics > StarterSection::MAX_METRICS_TOPICS {
            return Err(ConfigError::MetricsMaxTopics);
        }
        let worker = &self.ingest.worker;
        if worker.rules.is_none() && worker.rules_file.is_none() {
            return Err(ConfigError::NoRules);
        }
        RedactionRules::new(worker.rules.iter().flatten().cloned())?;
        self.validate_resources_for(web_runs)?;
        self.chaos.validate()?;
        if self.verifier.every.is_zero() {
            return Err(ConfigError::VerifierEvery);
        }
        if self.chaos.mode != ChaosMode::Off
            && !self.verifier.enabled
            && self.chaos.weighs(Process::Verifier)
        {
            return Err(ConfigError::ChaosWithoutVerifier);
        }
        if self.backup.batch_bytes == 0 {
            return Err(ConfigError::ZeroBatch);
        }
        let entry = crate::backup::max_record(self.ingest.front.line_ceiling.get());
        if self.backup.longest_call(entry) > u64::from(u32::MAX) {
            return Err(ConfigError::BatchPastFrame);
        }
        if self.backup.in_flight_bytes < self.backup.batch_bytes.saturating_mul(2) {
            return Err(ConfigError::InFlightBelowTwoBatches);
        }
        let front = &self.ingest.front;
        let most = acl::Admitted::most_fenced(self.ingest_frame().min(Self::CHANNEL_FRAME));
        if front
            .max_connections_per_identity
            .min(front.max_connections)
            .get()
            > most
        {
            return Err(ConfigError::FencesPastFrame(most));
        }
        Ok(())
    }

    /// Reads the file of rules `ingest.worker.rules_file` names, beside the
    /// configuration file at `config` if relative, and checks its rules and
    /// those of `ingest.worker.rules` as the ingest worker will take them.
    /// Returns the file's text, or `None` if the key is unset.
    ///
    /// # Errors
    ///
    /// Returns [`RulesFileError`], naming the file, if it cannot be read or
    /// parsed or a rule is refused.
    pub fn read_rules_file(&self, config: &Path) -> Result<Option<String>, RulesFileError> {
        let Some(name) = &self.ingest.worker.rules_file else {
            return Ok(None);
        };
        let path = config.parent().unwrap_or(Path::new(".")).join(name);
        let text = std::fs::read_to_string(&path).map_err(|error| RulesFileError::Read {
            path: path.clone(),
            error,
        })?;
        let file: RulesFile = toml::from_str(&text).map_err(|error| RulesFileError::Parse {
            path: path.clone(),
            error: Box::new(error),
        })?;
        RedactionRules::new(self.worker_rules(file.rules))
            .map_err(|error| RulesFileError::Rule { path, error })?;
        Ok(Some(text))
    }

    /// Returns the rules the ingest worker redacts with: `file`, those of the
    /// file `ingest.worker.rules_file` names, then `ingest.worker.rules`.
    fn worker_rules(&self, file: Vec<Rule>) -> Vec<Rule> {
        file.into_iter()
            .chain(self.ingest.worker.rules.iter().flatten().cloned())
            .collect()
    }

    /// Returns the directory holding each incarnation's temporary
    /// directories: `temp.path`, else `tmp/` under `data`.
    pub fn temp(&self) -> PathBuf {
        self.temp
            .path
            .clone()
            .unwrap_or_else(|| self.data.join("tmp"))
    }

    /// Longest frame on a query or ACL channel, well past a response of the
    /// most one wire message holds.
    pub const CHANNEL_FRAME: usize = 1 << 20;

    /// The shortest connection TTL: its connections last at least half of
    /// it, and a client starts no request on one in the
    /// [`Lifetime::MARGIN`](taipe_wire::noise::Lifetime::MARGIN) before the
    /// end of its lifetime.
    pub const MIN_CONNECTION_TTL: Duration = Duration::from_mins(2);

    /// Returns the longest frame on the ingest worker's channel: a forwarded
    /// append is its request message, whose lines' headers cost less than
    /// the 256 bytes each line counts against the ceiling, its lines' bytes,
    /// at most the ceiling, in `AppendData` messages, and its voucher and
    /// MAC.
    pub fn ingest_frame(&self) -> usize {
        let ceiling = usize::try_from(self.ingest.front.line_ceiling.get()).unwrap_or(usize::MAX);
        ceiling.saturating_mul(2).saturating_add(64 << 10)
    }

    /// Returns the longest frame on the backup server's channel: that of
    /// the longest store call, whose entry is at most a record.
    pub fn backup_frame(&self) -> usize {
        let entry = crate::backup::max_record(self.ingest.front.line_ceiling.get());
        usize::try_from(self.backup.longest_call(entry)).unwrap_or(usize::MAX)
    }

    /// Returns the ingest worker's part, `file` being the rules of the file
    /// `ingest.worker.rules_file` names, which go before those of
    /// `ingest.worker.rules`.
    pub fn into_ingest_worker(self, file: Vec<Rule>) -> IngestConfig {
        let rules = self.worker_rules(file);
        IngestConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            ingest: ingest::Config {
                rules,
                sync: self.ingest.worker.sync,
                backup_share: self.ingest.worker.backup_share,
            },
            line_ceiling: self.ingest.front.line_ceiling.get(),
        }
    }

    pub fn into_ingest_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                capabilities: vec![Capability::Write],
                ..self.ingest.acl
            },
            listener: Listener::Ingest,
            handshake_timeout: self.ingest.front.accepting.handshake_timeout_max,
            caps: acl::Caps {
                connections: self.ingest.front.max_connections,
                per_identity: self.ingest.front.max_connections_per_identity,
            },
            search: self.query.front.search_budget,
            show: self.query.front.show_budget,
            drain: self.ingest.front.accepting.drain_timeout,
        }
    }

    pub fn into_ingest_front(self) -> FrontConfig<ingest::front::Config> {
        FrontConfig {
            front: self.ingest.front,
            connection_ttl: self.ingest.connection_ttl,
        }
    }

    pub fn into_ingest_key_holder(self) -> KeyHolderConfig<taipe_wire::ingest::Limits> {
        KeyHolderConfig {
            limits: self.ingest.front.limits(),
            connection_ttl: self.ingest.connection_ttl,
        }
    }

    pub fn into_query_worker(self) -> QueryConfig {
        QueryConfig {
            data: self.data,
            line_ceiling: self.ingest.front.line_ceiling.get(),
        }
    }

    pub fn into_query_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                capabilities: vec![Capability::Read, Capability::Search, Capability::List],
                ..self.query.acl
            },
            listener: Listener::Query,
            handshake_timeout: self.query.front.accepting.handshake_timeout_max,
            caps: acl::Caps {
                connections: self.query.front.max_connections,
                per_identity: self.query.front.max_connections_per_identity,
            },
            search: self.query.front.search_budget,
            show: self.query.front.show_budget,
            drain: self.query.front.accepting.drain_timeout,
        }
    }

    pub fn into_query_front(self) -> FrontConfig<query::front::Config> {
        FrontConfig {
            front: self.query.front,
            connection_ttl: self.query.connection_ttl,
        }
    }

    pub fn into_query_key_holder(self) -> KeyHolderConfig<taipe_wire::query::Limits> {
        KeyHolderConfig {
            limits: self.query.front.limits(),
            connection_ttl: self.query.connection_ttl,
        }
    }

    pub fn into_verifier(self) -> VerifierConfig {
        VerifierConfig {
            data: self.data,
            verifier: self.verifier,
            batch: ReadLimit {
                entries: self.indexer.batch_entries,
                bytes: self.indexer.batch_bytes,
            },
            line_ceiling: self.ingest.front.line_ceiling.get(),
        }
    }

    pub fn into_indexer(self) -> IndexerConfig {
        IndexerConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            indexer: self.indexer,
            line_ceiling: self.ingest.front.line_ceiling.get(),
        }
    }
}

/// Why the file of rules `ingest.worker.rules_file` names is refused.
#[derive(Debug, thiserror::Error)]
pub enum RulesFileError {
    #[error("cannot read {}: {error}", .path.display())]
    Read { path: PathBuf, error: io::Error },
    #[error("{}: {error}", .path.display())]
    Parse {
        path: PathBuf,
        error: Box<toml::de::Error>,
    },
    #[error("{}, then ingest.worker.rules: {error}", .path.display())]
    Rule { path: PathBuf, error: RuleError },
}

#[cfg(test)]
impl ServerConfig {
    pub(crate) fn for_test(extra: &str) -> Self {
        toml::from_str(&format!(
            "data = \"/data\"\nkey = \"key\"\n[ingest.worker]\nrules = []\n{extra}"
        ))
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use bytes::Bytes;
    use taipe_core::log::stub::Stub;
    use taipe_core::log::{self, Harness, IdentityId, Line, TopicId};
    use taipe_ipc::Share;
    use taipe_roles::ingest::{Append, Request};
    use taipe_wire::auth::{Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, VoucherKey};
    use taipe_wire::ingest::{
        Budget, IngestClient, IngestServer, LINE_COST, Limits, MAX_HARNESS, MAX_PATH,
        MIN_LINE_CEILING,
    };
    use taipe_wire::message::MAX_MESSAGE;
    use zeroize::Zeroizing;

    use super::*;

    use taipe_core::clock::{Clock as _, SystemClock};

    /// Returns the bytes the front's call to the ingest worker takes in a
    /// frame for an append of `lines` with the longest path and harness name,
    /// under a ceiling of `ceiling`, taking its id at its longest.
    fn forwarded_append(ceiling: u64, lines: Vec<Line>) -> usize {
        let limits = Limits {
            line_ceiling: ceiling,
            max_in_flight: 1,
        };
        let connection = ConnectionId([1; ConnectionId::LEN]);
        let root = ConnectionKeyRoot::new(Zeroizing::new([2; ConnectionKeyRoot::LEN]));
        let mut client = IngestClient::new(limits, root.keys(connection));
        let append = log::Append::continuing(
            log::Head::empty(u32::MAX),
            Harness("h".repeat(MAX_HARNESS)),
            lines,
        );
        let path = "p".repeat(MAX_PATH);
        client.append(path.as_bytes(), &append).unwrap();
        let mut bytes = Vec::new();
        client.drain_output(&mut bytes);
        let mut server = IngestServer::new(
            limits,
            Budget::new(
                u64::MAX,
                Duration::from_secs(1),
                std::rc::Rc::new(taipe_wire::OsRandom),
            ),
        );
        server.push(&bytes);
        let request = server.next_request(SystemClock.now()).unwrap().unwrap();
        let sent = request.sent();
        let voucher = VoucherKey::new(Zeroizing::new([3; VoucherKey::LEN])).issue(Authorized {
            connection,
            identity: IdentityId([4; 16]),
            topic: TopicId([5; 16]),
            named: false,
            method: sent.method,
            id: u64::MAX,
            hash: sent.hash,
            expiry: u64::MAX,
        });
        let call = (
            u64::MAX,
            None::<u64>,
            Request::Append(Append {
                forwarded: Forwarded::new(voucher, sent.clone()),
            }),
        );
        let mut frame = Vec::new();
        taipe_ipc::frame::write_message(&mut frame, usize::MAX, &call).unwrap();
        frame.len()
    }

    /// Returns the bytes `message` takes in a channel frame.
    fn framed(message: &impl serde::Serialize) -> usize {
        let mut frame = Vec::new();
        taipe_ipc::frame::write_message(&mut frame, usize::MAX, message).unwrap();
        frame.len()
    }

    #[test]
    fn the_largest_list_voucher_and_list_calls_each_fit_a_channel_frame() {
        use taipe_core::registry::{Capabilities, ListedTopic, MAX_NAME_BYTES, TopicPage};
        use taipe_roles::{acl, query};

        let page = TopicPage {
            topics: (0..TopicPage::MOST)
                .map(|n| ListedTopic {
                    id: TopicId([u8::try_from(n).unwrap(); 16]),
                    name: "n".repeat(MAX_NAME_BYTES),
                    capabilities: Capabilities::ALL,
                })
                .collect(),
            more: true,
        };
        let connection = ConnectionId([1; ConnectionId::LEN]);
        let voucher = VoucherKey::new(Zeroizing::new([3; VoucherKey::LEN])).list(
            connection,
            u64::MAX,
            [4; 32],
            u64::MAX,
            page,
        );
        let request = Bytes::from(vec![5; MAX_MESSAGE + 3]);
        let answer: Result<_, acl::Unauthorized> = Ok(voucher.clone());
        let answered = framed(&answer) + taipe_ipc::ANSWER_FRAMING;
        let asked = framed(&(
            u64::MAX,
            None::<u64>,
            acl::Request::AuthorizeList(acl::AuthorizeList {
                connection,
                request: request.clone(),
            }),
        ));
        let forwarded = framed(&(
            u64::MAX,
            None::<u64>,
            query::Request::List(query::List {
                listed: Forwarded {
                    voucher,
                    bytes: request,
                    mac: [6; 32],
                },
            }),
        ));
        for len in [answered, asked, forwarded] {
            assert!(
                len <= ServerConfig::CHANNEL_FRAME,
                "{len} > {}",
                ServerConfig::CHANNEL_FRAME
            );
        }
    }

    /// Returns the appends that take most of a frame under `ceiling`: one
    /// whole line as long as the ceiling allows, and as many stubs of a line
    /// one byte past the chunk boundary above the longest whole line,
    /// keeping a chunk and a byte, as the ceiling and one message hold.
    fn largest_appends(ceiling: u64) -> [Vec<Line>; 2] {
        let len = usize::try_from(ceiling - LINE_COST).unwrap();
        let whole = Line::Whole(Bytes::from(vec![b'x'; len]));
        let stub = Stub::of(&vec![b'x'; len + 1024 - len % 1024 + 1], 1024, 1).unwrap();
        let stubs = usize::try_from(ceiling / (stub.cuts().data_len() + LINE_COST))
            .unwrap()
            .min((MAX_MESSAGE - (8 << 10)) / 80);
        [vec![whole], vec![Line::Stub(stub); stubs]]
    }

    /// Returns the longest entry a section holds when lines take at most
    /// `ceiling` bytes.
    fn longest_entry(ceiling: u64) -> taipe_core::log::section::Entry {
        let line = Bytes::from(vec![b'x'; usize::try_from(ceiling - LINE_COST).unwrap()]);
        taipe_core::log::section::Entry {
            stream: log::StreamId::new(IdentityId([u8::MAX; 16]), "p".repeat(MAX_PATH)),
            harness: Harness("h".repeat(MAX_HARNESS)),
            generation: u32::MAX,
            len: u64::MAX,
            digest: log::Digest::of(&line),
            kept: log::Kept::Whole(line),
            redacted: true,
            stored: taipe_core::index::Timestamp(i64::MIN),
        }
    }

    #[test]
    fn a_store_call_of_the_longest_entry_fits_the_backup_channels_frame() {
        use taipe_roles::backup::InFlight;
        use taipe_roles::ingest::backup::{Backup, Request, Store};

        let largest = taipe_backup::Writer::MAX_RECORD - crate::backup::max_record(0);
        for ceiling in [MIN_LINE_CEILING, 1 << 20, largest] {
            let mut config = ServerConfig::for_test("");
            config.ingest.front.line_ceiling = std::num::NonZeroU64::new(ceiling).unwrap();
            let topic = TopicId([u8::MAX; 16]);
            let store = |entries| Store {
                operation: taipe_core::registry::OperationId([u8::MAX; 16]),
                opens: Some(taipe_core::log::section::Section {
                    topic,
                    end: log::End {
                        lsn: log::Lsn(u64::MAX),
                        ..log::End::start(topic)
                    },
                }),
                entries,
                ends: true,
            };
            let entry = longest_entry(ceiling);
            let alone = InFlight::encoded_len(&Request::Store(store(vec![entry.clone()])));
            let empty = InFlight::encoded_len(&Request::Store(store(Vec::new())));
            assert!(
                alone - empty <= crate::backup::max_record(ceiling),
                "{ceiling}"
            );
            let frame = config.backup_frame();
            assert!(alone <= frame as u64, "{ceiling}: {alone} > {frame}");
            let (ours, _theirs) = std::os::unix::net::UnixStream::pair().unwrap();
            let mut client = taipe_ipc::PollClient::<Backup>::new(
                ours,
                None,
                taipe_ipc::IncarnationId([0; 32]),
                frame,
            )
            .unwrap();
            assert!(client.call(store(vec![entry])).is_ok(), "{ceiling}");
        }
    }

    #[test]
    fn temporary_files_go_under_the_data_directory_unless_configured_elsewhere() {
        let config = ServerConfig::for_test("");
        assert_eq!(config.temp(), Path::new("/data/tmp"));
        assert_eq!(config.temp.spill, 1 << 20);
        let config = ServerConfig::for_test("[temp]\npath = \"/fast/taipe\"\nspill = 0\n");
        assert_eq!(config.temp(), Path::new("/fast/taipe"));
        assert_eq!(config.temp.spill, 0);
        config.validate().unwrap();
    }

    #[test]
    fn a_relative_temporary_directory_or_a_spill_past_an_int_is_refused() {
        let config = ServerConfig::for_test("[temp]\npath = \"tmp\"\n");
        assert!(matches!(config.validate(), Err(ConfigError::RelativeTemp)));
        let most = i32::MAX;
        assert!(
            ServerConfig::for_test(&format!("[temp]\nspill = {most}\n"))
                .validate()
                .is_ok()
        );
        let past = most.cast_unsigned() + 1;
        let config = ServerConfig::for_test(&format!("[temp]\nspill = {past}\n"));
        assert!(matches!(config.validate(), Err(ConfigError::SpillPastInt)));
    }

    #[test]
    fn a_relative_socket_path_is_refused_naming_its_key() {
        for key in ["admin", "backup", "metrics"] {
            let config = ServerConfig::for_test(&format!("[listen]\n{key} = \"{key}.sock\"\n"));
            let refused = config.validate().unwrap_err();
            assert!(
                matches!(refused, ConfigError::RelativeSocket(named) if named == key),
                "{refused}"
            );
            assert_eq!(
                refused.to_string(),
                format!("listen.{key} must be an absolute path, as data must")
            );
            let config =
                ServerConfig::for_test(&format!("[listen]\n{key} = \"/run/{key}.sock\"\n"));
            config.validate().unwrap();
        }
    }

    #[test]
    fn two_sockets_listening_at_one_path_are_refused() {
        let validated = |admin: &str, backup: &str, metrics: &str| {
            ServerConfig::for_test(&format!(
                "[listen]\nadmin = \"{admin}\"\nbackup = \"{backup}\"\nmetrics = \"{metrics}\"\n"
            ))
            .validate()
        };
        assert!(validated("/run/a", "/run/b", "/run/c").is_ok());
        for (admin, backup, metrics, first, second) in [
            ("/run/a", "/run/a", "/run/c", "admin", "backup"),
            ("/run/a", "/run/b", "/run/a", "admin", "metrics"),
            ("/run/a", "/run/b", "/run//b", "backup", "metrics"),
            ("/run/a", "/run/a", "/run/a", "admin", "backup"),
        ] {
            let refused = validated(admin, backup, metrics).unwrap_err();
            assert!(
                matches!(refused, ConfigError::SharedSocketPath(a, b) if (a, b) == (first, second)),
                "{refused}"
            );
        }
        assert_eq!(
            validated("/run/a", "/run/a", "/run/c")
                .unwrap_err()
                .to_string(),
            "listen.backup must be a path other than listen.admin, as each is a socket of its own"
        );
        assert!(
            ServerConfig::for_test("[listen]\nadmin = \"/run/a\"\n")
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn a_socket_path_in_data_is_refused_naming_its_key_however_either_is_spelled() {
        let dir = tempfile::TempDir::new().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let dangling = dir.path().join("dangling");
        std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
        let stale = real.join("stale.sock");
        std::fs::write(&stale, b"").unwrap();
        let deep = real.join("a/b");
        std::fs::create_dir_all(&deep).unwrap();
        let validated = |data: &Path, key: &str, socket: &Path| {
            let mut config =
                ServerConfig::for_test(&format!("[listen]\n{key} = \"{}\"\n", socket.display()));
            config.data = data.to_owned();
            config.validate_socket_paths()
        };
        for (data, key, socket) in [
            (
                real.join("missing"),
                "admin",
                real.join("missing/admin.sock"),
            ),
            (link.clone(), "backup", real.join("backup.sock")),
            (real.clone(), "metrics", link.join("metrics.sock")),
            (real.clone(), "admin", real.clone()),
            (dangling.clone(), "backup", dangling.join("backup.sock")),
            (real.clone(), "admin", real.join("missing/..")),
            (
                dir.path().join("missing/../real"),
                "backup",
                real.join("backup.sock"),
            ),
            (
                real.clone(),
                "metrics",
                dir.path().join("missing/../link/metrics.sock"),
            ),
            (real.clone(), "admin", stale.clone()),
            (real.clone(), "backup", deep.join("backup.sock")),
        ] {
            let refused = validated(&data, key, &socket).unwrap_err();
            assert!(
                matches!(&refused, ConfigError::SocketInData { key: k, path } if *k == key && *path == socket),
                "{refused}"
            );
        }
        for (data, socket) in [
            (real.clone(), dir.path().join("admin.sock")),
            (dir.path().join("re"), real.join("admin.sock")),
            (real.clone(), real.join("missing/../../admin.sock")),
            (dangling.clone(), dir.path().join("nowhere/admin.sock")),
        ] {
            assert!(
                validated(&data, "admin", &socket).is_ok(),
                "{}",
                socket.display()
            );
        }
        let socket = real.join("admin.sock");
        assert_eq!(
            validated(&real, "admin", &socket).unwrap_err().to_string(),
            format!(
                "listen.admin must be a path outside data, and {} is in it",
                socket.display()
            )
        );
    }

    #[test]
    fn a_build_label_past_4096_bytes_is_refused() {
        let validated = |label: String| {
            ServerConfig::for_test(&format!("[starter]\nbuild_label = \"{label}\"\n")).validate()
        };
        assert!(validated("r".repeat(4096)).is_ok());
        assert!(matches!(
            validated("r".repeat(4097)),
            Err(ConfigError::LongBuildLabel)
        ));
        assert!(validated("é".repeat(2048)).is_ok());
        assert!(matches!(
            validated("é".repeat(2049)),
            Err(ConfigError::LongBuildLabel)
        ));
    }

    #[test]
    fn a_batch_whose_store_call_passes_a_frames_length_is_refused() {
        let config = |batch: u64| {
            ServerConfig::for_test(&format!(
                "[backup]\nbatch_bytes = {batch}\nin_flight_bytes = {}\n",
                batch * 2
            ))
            .validate()
        };
        let most = u64::from(u32::MAX);
        assert!(config(most).is_ok());
        assert!(matches!(config(most + 1), Err(ConfigError::BatchPastFrame)));
    }

    #[test]
    fn the_backup_share_defaults_to_half_and_is_refused_unless_between_0_and_1() {
        let shares = |extra: &str| {
            ServerConfig::for_test(extra)
                .ingest
                .worker
                .backup_share
                .shares()
        };
        assert_eq!(shares(""), Share::split(0.5).unwrap());
        assert_eq!(shares("backup_share = 0.25\n"), Share::split(0.25).unwrap());
        for refused in ["0.0", "1.0", "-0.5", "1.5", "nan"] {
            let text = format!(
                "data = \"/data\"\nkey = \"key\"\n[ingest.worker]\nrules = []\n\
                 backup_share = {refused}\n"
            );
            let error = toml::from_str::<ServerConfig>(&text).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("ingest.worker.backup_share must be above 0 and below 1"),
                "{refused}: {error}"
            );
        }
    }

    #[test]
    fn the_largest_append_a_front_forwards_fits_the_ingest_workers_frame() {
        let largest = taipe_backup::Writer::MAX_RECORD - crate::backup::max_record(0);
        for ceiling in [MIN_LINE_CEILING, 1 << 20, largest] {
            let mut config = ServerConfig::for_test("");
            config.ingest.front.line_ceiling = std::num::NonZeroU64::new(ceiling).unwrap();
            let frame = config.ingest_frame();
            for lines in largest_appends(ceiling) {
                let taken = forwarded_append(ceiling, lines);
                assert!(taken <= frame, "{ceiling}: {taken} > {frame}");
            }
        }
    }

    #[test]
    fn starter_metrics_max_topics_bounds_and_constants_match() {
        assert_eq!(
            StarterSection::MAX_METRICS_TOPICS,
            taipe_metrics::TopicManifest::MAX_TOPICS
        );
        assert_eq!(
            taipe_core::registry::MAX_NAME_BYTES,
            taipe_metrics::TopicManifest::MAX_NAME_BYTES
        );
        let default = ServerConfig::for_test("");
        assert_eq!(
            default.starter.metrics_max_topics,
            StarterSection::DEFAULT_METRICS_MAX_TOPICS
        );
        assert!(default.validate().is_ok());

        for allowed in [0, 1, 64, 128] {
            let cfg =
                ServerConfig::for_test(&format!("[starter]\nmetrics_max_topics = {allowed}\n"));
            assert_eq!(cfg.starter.metrics_max_topics, allowed);
            assert!(cfg.validate().is_ok(), "{allowed}");
        }

        let too_high = ServerConfig::for_test("[starter]\nmetrics_max_topics = 129\n");
        assert!(matches!(
            too_high.validate(),
            Err(ConfigError::MetricsMaxTopics)
        ));

        let negative = "data = \"/data\"\nkey = \"key\"\n[ingest.worker]\nrules = []\n\
                        [starter]\nmetrics_max_topics = -1\n";
        assert!(toml::from_str::<ServerConfig>(negative).is_err());
    }

    #[test]
    fn web_listen_and_section_validation_checks_paths_bounds_and_origins() {
        let default = ServerConfig::for_test("");
        assert_eq!(default.web.max_connections.get(), 64);
        assert_eq!(default.web.allowed_origins, Vec::<String>::new());

        let relative = ServerConfig::for_test("[listen]\nweb = \"relative.sock\"\n");
        assert!(matches!(
            relative.validate(),
            Err(ConfigError::RelativeSocket("web"))
        ));

        for other in ["admin", "backup", "metrics"] {
            let shared = ServerConfig::for_test(&format!(
                "[listen]\n{other} = \"/run/taipe/shared.sock\"\nweb = \"/run/taipe/shared.sock\"\n"
            ));
            assert!(
                matches!(
                    shared.validate(),
                    Err(ConfigError::SharedSocketPath(first, "web")) if first == other
                ),
                "{other}"
            );
        }

        let dir = tempfile::TempDir::new().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let inside = toml::from_str::<ServerConfig>(&format!(
            "data = {:?}\nkey = \"key\"\n[ingest.worker]\nrules = []\n[listen]\nweb = {:?}\n",
            data,
            data.join("web.sock")
        ))
        .unwrap();
        inside.validate().unwrap();
        assert!(matches!(
            inside.validate_socket_paths(),
            Err(ConfigError::SocketInData { key: "web", .. })
        ));

        let zero_conn = "data = \"/data\"\nkey = \"key\"\n[ingest.worker]\nrules = []\n\
                         [web]\nmax_connections = 0\n";
        assert!(toml::from_str::<ServerConfig>(zero_conn).is_err());

        let mut overflow_conn = ServerConfig::for_test("");
        overflow_conn.web.max_connections = NonZeroUsize::new(usize::MAX).unwrap();
        assert!(matches!(
            overflow_conn.validate(),
            Err(ConfigError::WebMaxConnections(_))
        ));

        let valid_origins = ServerConfig::for_test(
            "[web]\nmax_connections = 16\n\
             allowed_origins = [\"https://TAIPE.Example:443\", \"http://127.0.0.1:8080\"]\n",
        );
        valid_origins.validate().unwrap();
        let parsed = valid_origins.web.parsed_origins().unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].to_string(), "https://taipe.example");
        assert_eq!(parsed[1].to_string(), "http://127.0.0.1:8080");

        for bad in [
            "null",
            "ftp://example.com",
            "https://example.com/path",
            "https://user@example.com",
            "example.com",
            "https://example.com:0",
        ] {
            let cfg = ServerConfig::for_test(&format!("[web]\nallowed_origins = [{bad:?}]\n"));
            assert!(
                matches!(cfg.validate(), Err(ConfigError::WebOrigin { index: 0, .. })),
                "{bad}"
            );
        }
    }
}
