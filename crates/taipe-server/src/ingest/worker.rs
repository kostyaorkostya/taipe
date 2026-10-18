use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_core::log::{self, Appended, LogWrite, StorageError, TopicId};
use taipe_ipc::{BuildId, serve};
use taipe_redact::{RedactionRules, Rule, RuleError};
use taipe_sqlite::{CheckpointMode, SqliteLog};

use super::{Append, AppendError, Head, Ingest, LogError, Service, dispatch};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Holds each topic's log at `topics/<topic id in hex>/log.db`.
    pub data: PathBuf,
    /// Redacts every line before it is stored.
    pub rules: Vec<Rule>,
    /// Size in bytes past which a log's WAL is truncated after a commit.
    #[serde(default = "default_wal_limit")]
    pub wal_limit: u64,
}

fn default_wal_limit() -> u64 {
    64 << 20
}

/// Appends to every topic's log, one request at a time. Opens a topic's log
/// on its first request and keeps it open; never creates one.
pub struct Worker {
    data: PathBuf,
    rules: RedactionRules,
    wal_limit: u64,
    logs: HashMap<TopicId, SqliteLog>,
}

impl Worker {
    /// # Errors
    ///
    /// Returns [`RuleError`] if a redaction rule is refused.
    pub fn new(config: Config) -> Result<Self, RuleError> {
        Ok(Self {
            data: config.data,
            rules: RedactionRules::new(config.rules)?,
            wal_limit: config.wal_limit,
            logs: HashMap::new(),
        })
    }

    /// Answers the ingest front's requests on `stream` until it closes.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        mut self,
        stream: &mut (impl Read + Write),
        build: BuildId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Ingest>(stream, build, max_frame, |request, reply| {
            dispatch(&mut self, request, reply)
        })
    }
}

impl Service for Worker {
    fn head(&mut self, Head { topic, stream }: Head) -> Result<Option<log::Head>, LogError> {
        Ok(open(&mut self.logs, &self.data, topic)?.head(&stream)?)
    }

    fn append(
        &mut self,
        Append {
            topic,
            stream,
            append,
        }: Append,
    ) -> Result<Appended, AppendError> {
        let log = open(&mut self.logs, &self.data, topic)?;
        let appended = log.append(&stream, append, &self.rules)?;
        if matches!(appended, Appended::Committed(_)) {
            truncate_wal(log, &log_path(&self.data, topic), self.wal_limit);
        }
        Ok(appended)
    }
}

fn open<'a>(
    logs: &'a mut HashMap<TopicId, SqliteLog>,
    data: &Path,
    topic: TopicId,
) -> Result<&'a mut SqliteLog, LogError> {
    match logs.entry(topic) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => {
            let path = log_path(data, topic);
            if !path.is_file() {
                return Err(LogError::UnknownTopic);
            }
            let log = SqliteLog::open(&path)?;
            if log.topic() != topic {
                return Err(LogError::Storage(format!(
                    "{} holds the log of another topic",
                    path.display()
                )));
            }
            Ok(entry.insert(log))
        }
    }
}

/// Returns where the log of `topic` lives under `data`.
pub fn log_path(data: &Path, topic: TopicId) -> PathBuf {
    let hex = topic.0.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    data.join("topics").join(hex).join("log.db")
}

fn truncate_wal(log: &SqliteLog, path: &Path, limit: u64) {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    if fs::metadata(wal).is_ok_and(|wal| wal.len() > limit) {
        // The append is committed whatever happens to the WAL; a truncation
        // that fails is tried again after the next commit.
        let _ = log.checkpoint(CheckpointMode::Truncate);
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
