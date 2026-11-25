use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::ReadLimit;
use taipe_core::registry::Access;
use taipe_redact::{RedactionRules, RuleError};
use taipe_roles::backup::Batching;
use taipe_roles::{acl, indexer, ingest, query, verifier};
use taipe_wire::auth::Listener;

use crate::Process;
use crate::chaos::{ChaosConfig, ChaosError, ChaosMode};
use crate::resources::{Resources, ResourcesError};
use crate::{
    AclConfig, Checkpoints, IndexerConfig, IngestConfig, LogConfig, QueryConfig, VerifierConfig,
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

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StarterSection {
    /// How long the indexer may parse one entry before the starter takes it
    /// as hung, kills it and blames the entry, such as `30s`.
    #[serde(
        default = "StarterSection::default_parse_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub parse_timeout: Duration,
    /// How long the indexer may go without a heartbeat while it parses no
    /// entry, as it waits for the logs to grow, recovers an index or applies
    /// a batch, before the starter takes it as hung and kills it, such as
    /// `10m`.
    #[serde(
        default = "StarterSection::default_heartbeat_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub heartbeat_timeout: Duration,
    #[serde(default)]
    pub cgroups: CgroupMode,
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
    fn default_parse_timeout() -> Duration {
        Duration::from_secs(30)
    }

    fn default_heartbeat_timeout() -> Duration {
        Duration::from_mins(10)
    }
}

impl Default for StarterSection {
    fn default() -> Self {
        Self {
            parse_timeout: Self::default_parse_timeout(),
            heartbeat_timeout: Self::default_heartbeat_timeout(),
            cgroups: CgroupMode::default(),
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
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestSection {
    pub worker: ingest::Config,
    #[serde(default)]
    pub front: ingest::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySection {
    #[serde(default)]
    pub worker: QueryWorkerSection,
    #[serde(default)]
    pub front: query::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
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
        "data must be an absolute path: each process resolves it alone, and a sandboxed one \
         cannot look up its working directory"
    )]
    RelativeData,
    #[error("ingest.worker.sync must be longer than zero")]
    ZeroSync,
    #[error(
        "starter.heartbeat_timeout must be at least twice indexer.poll, as an idle indexer beats \
         once a poll"
    )]
    HeartbeatShorterThanPoll,
    #[error("starter.parse_timeout must be longer than zero and at most starter.heartbeat_timeout")]
    ParseTimeout,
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
        "ingest.front.line_ceiling must leave an entry room in a backup's record, of {} bytes",
        taipe_backup::Writer::MAX_RECORD
    )]
    LineCeilingPastBackups,
    #[error(
        "backup.incoming_bytes must be at least backup.batch_bytes, as a batch must fit what waits"
    )]
    IncomingBelowBatch,
    #[error(
        "ingest.front.max_connections_per_identity, or max_connections if lower, must be at most \
         {0}, so that an answer naming each connection a hello fences fits a frame of the ingest \
         front's ACL channel"
    )]
    FencesPastFrame(usize),
}

impl ServerConfig {
    /// Checks what each process would refuse once started, and the
    /// resources, so that the starter refuses them before starting any.
    ///
    /// # Errors
    ///
    /// Returns the first setting refused.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.data.is_relative() {
            return Err(ConfigError::RelativeData);
        }
        if crate::backup::max_record(self.ingest.front.line_ceiling.get())
            > taipe_backup::Writer::MAX_RECORD
        {
            return Err(ConfigError::LineCeilingPastBackups);
        }
        self.ingest.front.validate()?;
        self.query.front.validate()?;
        if self.ingest.worker.sync.is_zero() {
            return Err(ConfigError::ZeroSync);
        }
        let starter = self.starter;
        if starter.heartbeat_timeout.is_zero()
            || starter.heartbeat_timeout < self.indexer.poll.saturating_mul(2)
        {
            return Err(ConfigError::HeartbeatShorterThanPoll);
        }
        if starter.parse_timeout.is_zero() || starter.parse_timeout > starter.heartbeat_timeout {
            return Err(ConfigError::ParseTimeout);
        }
        RedactionRules::new(self.ingest.worker.rules.iter().cloned())?;
        self.validate_resources()?;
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
        if self.backup.incoming_bytes < self.backup.batch_bytes {
            return Err(ConfigError::IncomingBelowBatch);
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

    /// Longest frame on a query or ACL channel, well past a response of the
    /// most one wire message holds.
    pub const CHANNEL_FRAME: usize = 1 << 20;

    /// Returns the longest frame on the ingest worker's channel: an append
    /// is at most the line ceiling, its lines counted at more than they cost
    /// encoded, with room for its stream and head.
    pub fn ingest_frame(&self) -> usize {
        let ceiling = usize::try_from(self.ingest.front.line_ceiling.get()).unwrap_or(usize::MAX);
        ceiling.saturating_mul(2).saturating_add(64 << 10)
    }

    pub fn into_ingest_worker(self) -> IngestConfig {
        IngestConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            ingest: self.ingest.worker,
        }
    }

    pub fn into_ingest_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                accesses: vec![Access::Write],
                ..self.ingest.acl
            },
            listener: Listener::Ingest,
            handshake_timeout: self.ingest.front.accepting.handshake_timeout_max,
            caps: acl::Caps {
                connections: self.ingest.front.max_connections,
                per_identity: self.ingest.front.max_connections_per_identity,
            },
        }
    }

    pub fn into_ingest_key_holder(self) -> taipe_wire::ingest::Limits {
        self.ingest.front.limits()
    }

    pub fn into_query_worker(self) -> QueryConfig {
        QueryConfig { data: self.data }
    }

    pub fn into_query_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                accesses: vec![Access::Read, Access::Search],
                ..self.query.acl
            },
            listener: Listener::Query,
            handshake_timeout: self.query.front.accepting.handshake_timeout_max,
            caps: acl::Caps {
                connections: self.query.front.max_connections,
                per_identity: self.query.front.max_connections_per_identity,
            },
        }
    }

    pub fn into_query_key_holder(self) -> taipe_wire::query::Limits {
        self.query.front.limits()
    }

    pub fn into_verifier(self) -> VerifierConfig {
        VerifierConfig {
            data: self.data,
            verifier: self.verifier,
            batch: ReadLimit {
                entries: self.indexer.batch_entries,
                bytes: self.indexer.batch_bytes,
            },
        }
    }

    pub fn into_indexer(self) -> IndexerConfig {
        IndexerConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            indexer: self.indexer,
        }
    }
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
