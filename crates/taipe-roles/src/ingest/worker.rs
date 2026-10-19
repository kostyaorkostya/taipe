use std::io::{Read, Write};

use serde::Deserialize;
use taipe_core::log::{self, Appended, Logs, StorageError};
use taipe_ipc::{BuildId, serve};
use taipe_redact::{RedactionRules, Rule, RuleError};

use super::{Append, AppendError, Head, Ingest, LogError, Service, dispatch};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Redacts every line before it is stored.
    pub rules: Vec<Rule>,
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
