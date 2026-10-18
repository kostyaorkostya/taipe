use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_core::log::{AppendError, Appended, LogWrite, StorageError, TopicId};
use taipe_ipc::{BuildId, serve};
use taipe_redact::{RedactionRules, Rule, RuleError};
use taipe_sqlite::{CheckpointMode, SqliteLog};

use super::{Failure, Ingest, Request, Response};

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
        serve::<Ingest>(stream, build, max_frame, |request| self.handle(request))
    }

    pub fn handle(&mut self, request: Request) -> Response {
        self.try_handle(request).unwrap_or_else(Response::Failed)
    }

    fn try_handle(&mut self, request: Request) -> Result<Response, Failure> {
        match request {
            Request::Head { topic, stream } => {
                let log = open(&mut self.logs, &self.data, topic)?;
                Ok(Response::Head(log.head(&stream)?))
            }
            Request::Append {
                topic,
                stream,
                append,
            } => {
                let log = open(&mut self.logs, &self.data, topic)?;
                let appended = log.append(&stream, append, &self.rules)?;
                if matches!(appended, Appended::Committed(_)) {
                    truncate_wal(log, &log_path(&self.data, topic), self.wal_limit);
                }
                Ok(Response::Appended(appended))
            }
        }
    }
}

fn open<'a>(
    logs: &'a mut HashMap<TopicId, SqliteLog>,
    data: &Path,
    topic: TopicId,
) -> Result<&'a mut SqliteLog, Failure> {
    match logs.entry(topic) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => {
            let path = log_path(data, topic);
            if !path.is_file() {
                return Err(Failure::UnknownTopic);
            }
            let log = SqliteLog::open(&path)?;
            if log.topic() != topic {
                return Err(Failure::Storage(format!(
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

impl From<StorageError> for Failure {
    fn from(error: StorageError) -> Self {
        Self::Storage(error.to_string())
    }
}

impl From<AppendError> for Failure {
    fn from(error: AppendError) -> Self {
        match error {
            AppendError::Corrupt(corrupt) => Self::Corrupt(corrupt),
            AppendError::InvalidStub { kept, len } => Self::InvalidStub { kept, len },
            AppendError::Storage(error) => error.into(),
        }
    }
}
