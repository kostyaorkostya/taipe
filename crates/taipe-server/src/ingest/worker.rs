use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::{self, Appended, Logs, StorageError};
use taipe_ipc::{BuildId, serve};
use taipe_redact::{RedactionRules, Rule, RuleError};
use taipe_sqlite::SqliteLogs;

use super::{Append, AppendError, Head, Ingest, LogError, Service, dispatch};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Holds each topic's log at `topics/<topic id in hex>/log.db`.
    pub data: PathBuf,
    /// Redacts every line before it is stored.
    pub rules: Vec<Rule>,
    /// Size in bytes past which a log's WAL is truncated.
    #[serde(default = "default_wal_limit")]
    pub wal_limit: u64,
    /// Time between checkpoints of every log, such as `1s`.
    #[serde(
        default = "default_checkpoint_every",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub checkpoint_every: Duration,
}

fn default_wal_limit() -> u64 {
    64 << 20
}

fn default_checkpoint_every() -> Duration {
    Duration::from_secs(1)
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error(transparent)]
    Rule(#[from] RuleError),
    #[error("cannot start the checkpointer: {0}")]
    Checkpointer(std::io::Error),
    #[error(transparent)]
    Channel(#[from] taipe_ipc::Error),
}

/// Runs the ingest worker on the logs under `config.data`, with a
/// checkpointer beside it, until the ingest front closes `stream`.
///
/// # Errors
///
/// Returns [`RunError`] if a redaction rule is refused, the checkpointer
/// does not start, or the channel fails.
pub fn run(
    config: Config,
    stream: &mut (impl Read + Write),
    build: BuildId,
    max_frame: usize,
) -> Result<(), RunError> {
    let mut logs = SqliteLogs::new(config.data);
    let _checkpointer = logs
        .checkpointer(config.checkpoint_every, config.wal_limit, |path, error| {
            eprintln!("checkpoint of {} failed: {error}", path.display());
        })
        .map_err(RunError::Checkpointer)?;
    Worker::new(&mut logs, config.rules)?.serve(stream, build, max_frame)?;
    Ok(())
}

/// Appends to every topic's log in `logs`, one request at a time, redacting
/// each line with its rules.
pub struct Worker<'a> {
    logs: &'a mut dyn Logs,
    rules: RedactionRules,
}

impl<'a> Worker<'a> {
    /// # Errors
    ///
    /// Returns [`RuleError`] if a redaction rule is refused.
    pub fn new(logs: &'a mut dyn Logs, rules: Vec<Rule>) -> Result<Self, RuleError> {
        Ok(Self {
            logs,
            rules: RedactionRules::new(rules)?,
        })
    }

    /// Answers the ingest front's requests on `stream` until it closes.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        build: BuildId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Ingest>(stream, build, max_frame, |request, reply| {
            dispatch(self, request, reply)
        })
    }
}

impl Service for Worker<'_> {
    fn head(&mut self, Head { topic, stream }: Head) -> Result<Option<log::Head>, LogError> {
        let log = self.logs.log(topic)?.ok_or(LogError::UnknownTopic)?;
        Ok(log.head(&stream)?)
    }

    fn append(
        &mut self,
        Append {
            topic,
            stream,
            append,
        }: Append,
    ) -> Result<Appended, AppendError> {
        let log = self.logs.log(topic)?.ok_or(LogError::UnknownTopic)?;
        Ok(log.append(&stream, append, &self.rules)?)
    }
}

impl From<StorageError> for LogError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error.to_string())
    }
}

impl From<StorageError> for AppendError {
    fn from(error: StorageError) -> Self {
        Self::Log(error.into())
    }
}

impl From<log::AppendError> for AppendError {
    fn from(error: log::AppendError) -> Self {
        match error {
            log::AppendError::Corrupt(corrupt) => Self::Corrupt(corrupt),
            log::AppendError::InvalidStub { kept, len } => Self::InvalidStub { kept, len },
            log::AppendError::Storage(error) => error.into(),
        }
    }
}
