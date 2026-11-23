use std::io::{Read, Write};
use std::time::{Duration, Instant};

use serde::Deserialize;
use taipe_core::log::{self, Appended, LogWrite, Logs, StorageError, TopicId, Trained, section};
use taipe_core::registry::{Operation, OperationId, Registry, RegistryRead, Topic, TopicState};
use taipe_ipc::{BuildId, Handler, Reply, Sent, serve_with};
use taipe_redact::{RedactionRules, Rule, RuleError};
use tracing::{debug, error, info, warn};

use super::{
    Append, AppendError, Head, Ingest, LogError, Request, Service, Stored, Train, TrainError,
    dispatch,
};
use crate::handover::{Batch, Batches, Handed, Outcome};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Redacts every line before it is stored.
    pub rules: Vec<Rule>,
    /// Time between checks of the topic registry for topics created or
    /// deleted, such as `1s`.
    #[serde(
        default = "default_sync",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub sync: Duration,
}

fn default_sync() -> Duration {
    Duration::from_secs(1)
}

/// Appends to every topic's log in `logs`, one request at a time, redacting
/// each line with its rules, keeps the logs in line with the topic
/// registry, and stores the batches handed over in `batches`.
pub struct Worker<'a> {
    topics: Topics<'a>,
    batches: &'a mut dyn Batches,
    outcomes: Outcomes,
    rules: RedactionRules,
    every: Duration,
    synced: Option<Instant>,
}

/// The logs, with the registry they follow.
struct Topics<'a> {
    logs: &'a mut dyn Logs,
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    unsynced: bool,
}

/// What a [`Worker::sync`] did to the logs.
#[derive(Debug, Default)]
pub struct Synced {
    pub created: Vec<TopicId>,
    /// Topics whose writer stopped for an archiving.
    pub stopped: Vec<TopicId>,
    /// Topics whose writer stopped for an archiving that ended without
    /// completing.
    pub resumed: Vec<TopicId>,
    /// Deleted topics whose log was removed.
    pub removed: Vec<TopicId>,
    /// Archived topics whose log was removed.
    pub removed_archived: Vec<TopicId>,
    /// Archived topics whose log ends elsewhere than the registry recorded,
    /// with where it ends, whose logs are kept.
    pub ended_elsewhere: Vec<(TopicId, log::End)>,
    /// Topics whose staged log was removed, as no unarchiving went on.
    pub removed_staged: Vec<TopicId>,
    /// Topics with a log that the registry has never held, whose logs are
    /// kept.
    pub orphans: Vec<TopicId>,
    pub failed: Vec<(Option<TopicId>, StorageError)>,
}

/// What a [`Worker::take`] did with the batches handed over.
#[derive(Debug, Default)]
pub struct Taken {
    /// Batches stored, by topic and number.
    pub stored: Vec<(TopicId, u64)>,
    /// Batches the log held already, as a worker restarted before it
    /// recorded their outcome finds them.
    pub held: Vec<(TopicId, u64)>,
    pub refused: Vec<(TopicId, u64, String)>,
    /// Topics whose staged log was moved into place.
    pub moved: Vec<TopicId>,
    pub failed: Vec<(Option<TopicId>, StorageError)>,
}

/// Whose outcomes the handover holds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcomes {
    Unknown,
    /// Those of this operation alone, or none.
    Of(Option<OperationId>),
}

/// How a batch was taken.
enum Took {
    Stored,
    Held,
}

/// Why a batch was not taken.
enum NotTaken {
    Refused(String),
    Storage(StorageError),
}

impl From<StorageError> for NotTaken {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl<'a> Worker<'a> {
    const MAX_SAMPLE: u64 = 8 << 20;

    /// # Errors
    ///
    /// Returns [`RuleError`] if a redaction rule is refused.
    pub fn new(
        logs: &'a mut dyn Logs,
        registry: &'a mut dyn RegistryRead,
        batches: &'a mut dyn Batches,
        config: Config,
    ) -> Result<Self, RuleError> {
        Ok(Self {
            topics: Topics {
                logs,
                registry,
                seen: Registry::default(),
                unsynced: true,
            },
            batches,
            outcomes: Outcomes::Unknown,
            rules: RedactionRules::new(config.rules)?,
            every: config.sync,
            synced: None,
        })
    }

    /// Answers the ingest front's requests on `stream` until it closes, and
    /// runs [`sync_at`](Self::sync_at) after each request and whenever
    /// reading `stream` times out: the caller sets a read timeout of about
    /// `config.sync` on it.
    ///
    /// # Errors
    ///
    /// Returns what [`serve_with`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        build: BuildId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve_with(stream, None, build, max_frame, self)
    }

    /// Reads the registry again and, if it changed or the last sync failed,
    /// creates the logs of the topics it lists and removes those of the
    /// topics it marks deleted. Removing is asked of every deleted topic,
    /// listed or not, so that a removal cut short is finished. A log is never
    /// removed for a topic the registry lacks: a missing or rolled-back
    /// registry would otherwise remove every log.
    pub fn sync(&mut self) -> Synced {
        self.topics.sync()
    }

    /// Syncs as [`sync`](Self::sync) does if `config.sync` has passed since
    /// the last sync it ran, or it has run none, taking `now` as the time.
    pub fn sync_at(&mut self, now: Instant) -> Option<Synced> {
        if self
            .synced
            .is_some_and(|synced| now.saturating_duration_since(synced) < self.every)
        {
            return None;
        }
        self.synced = Some(now);
        Some(self.sync())
    }

    /// Stores the batches handed over for the unarchiving in progress, each
    /// in order after the last one stored, and records the outcome. Removes
    /// the outcomes of every operation but the one in progress.
    pub fn take(&mut self) -> Taken {
        let mut taken = Taken::default();
        if let Err(error) = self.topics.refresh() {
            taken.failed.push((None, error));
            return taken;
        }
        let operation = self.topics.seen.operation();
        let keep = operation.map(Operation::id);
        if self.outcomes != Outcomes::Of(keep) {
            match self.batches.remove_outcomes(keep) {
                Ok(()) => self.outcomes = Outcomes::Of(keep),
                Err(error) => taken.failed.push((None, error)),
            }
        }
        if let Some(Operation::Unarchiving { id, topic }) = operation
            && let Err(error) = self.take_topic(id, topic, &mut taken)
        {
            taken.failed.push((Some(topic), error));
        }
        taken
    }

    /// Takes the batches of `topic` for `operation`.
    fn take_topic(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        taken: &mut Taken,
    ) -> Result<(), StorageError> {
        let mut next = match self.batches.outcome(operation, Some(topic))? {
            None => 0,
            Some(Outcome::Stored { number }) => number + 1,
            Some(_) => return Ok(()),
        };
        for handed in self.batches.list()? {
            let Handed::Batch {
                operation: of,
                topic: from,
                number,
            } = handed
            else {
                continue;
            };
            if of != operation || from != topic || number < next {
                continue;
            }
            if number > next {
                break;
            }
            let Some(batch) = self.batches.read(handed)? else {
                break;
            };
            let outcome =
                if batch.operation == operation && batch.topic == topic && batch.number == number {
                    self.topics.unarchive(batch)
                } else {
                    Err(NotTaken::Refused(
                        "the batch is not the one its name says".into(),
                    ))
                };
            match outcome {
                Ok((took, moved)) => {
                    if moved {
                        taken.moved.push(topic);
                    }
                    self.batches
                        .record(operation, Some(topic), &Outcome::Stored { number })?;
                    match took {
                        Took::Stored => taken.stored.push((topic, number)),
                        Took::Held => taken.held.push((topic, number)),
                    }
                    next = number + 1;
                }
                Err(NotTaken::Refused(reason)) => {
                    self.batches.record(
                        operation,
                        Some(topic),
                        &Outcome::Refused {
                            number,
                            reason: reason.clone(),
                        },
                    )?;
                    taken.refused.push((topic, number, reason));
                    break;
                }
                Err(NotTaken::Storage(error)) => return Err(error),
            }
        }
        Ok(())
    }
}

impl Topics<'_> {
    fn sync(&mut self) -> Synced {
        let mut synced = Synced::default();
        if let Err(error) = self.refresh() {
            synced.failed.push((None, error));
        }
        if !self.unsynced {
            return synced;
        }
        let existing = match self.logs.topics() {
            Ok(existing) => existing,
            Err(error) => {
                synced.failed.push((None, error));
                return synced;
            }
        };
        let operation = self.seen.operation();
        for topic in self.seen.topics() {
            let present = existing.binary_search(&topic.id).is_ok();
            if let Err(error) = Self::sync_topic(self.logs, topic, present, operation, &mut synced)
            {
                synced.failed.push((Some(topic.id), error));
            }
        }
        match self.logs.staged_topics() {
            Ok(staged) => {
                for topic in staged {
                    if Self::unarchiving(operation) == Some(topic) {
                        continue;
                    }
                    match self.logs.remove_staged(topic) {
                        Ok(()) => synced.removed_staged.push(topic),
                        Err(error) => synced.failed.push((Some(topic), error)),
                    }
                }
            }
            Err(error) => synced.failed.push((None, error)),
        }
        synced.orphans = existing
            .into_iter()
            .filter(|&topic| self.seen.topic(topic).is_none())
            .collect();
        self.unsynced = !synced.failed.is_empty();
        synced
    }

    /// Brings the log of `topic` in line with the registry and `operation`,
    /// the operation in progress.
    fn sync_topic(
        logs: &mut dyn Logs,
        topic: &Topic,
        present: bool,
        operation: Option<Operation>,
        synced: &mut Synced,
    ) -> Result<(), StorageError> {
        match topic.state {
            TopicState::Live => {
                if !present {
                    logs.create(topic.id)?;
                    synced.created.push(topic.id);
                }
                let Some(log) = logs.log(topic.id)? else {
                    return Ok(());
                };
                let stopped = log.stopped()?.map(|stopped| stopped.operation);
                match operation {
                    Some(Operation::Archiving {
                        id,
                        topic: archived,
                    }) if archived == topic.id => {
                        if stopped != Some(id) {
                            log.stop(id)?;
                            synced.stopped.push(topic.id);
                        }
                    }
                    _ if stopped.is_some() => {
                        log.resume()?;
                        synced.resumed.push(topic.id);
                    }
                    _ => {}
                }
                Ok(())
            }
            TopicState::Archived(end) => {
                if !present || Self::unarchiving(operation) == Some(topic.id) {
                    return Ok(());
                }
                let Some(log) = logs.log(topic.id)? else {
                    return Ok(());
                };
                let ended = log.end()?;
                if ended == end {
                    logs.remove(topic.id)?;
                    synced.removed_archived.push(topic.id);
                } else {
                    synced.ended_elsewhere.push((topic.id, ended));
                }
                Ok(())
            }
            TopicState::Deleted => {
                logs.remove(topic.id)?;
                if present {
                    synced.removed.push(topic.id);
                }
                Ok(())
            }
        }
    }

    /// Returns the topic that `operation` unarchives, if it is an unarchiving.
    fn unarchiving(operation: Option<Operation>) -> Option<TopicId> {
        match operation {
            Some(Operation::Unarchiving { topic, .. }) => Some(topic),
            _ => None,
        }
    }

    fn refresh(&mut self) -> Result<(), StorageError> {
        if let Some(seen) = self.registry.refresh()? {
            self.seen = seen;
            self.unsynced = true;
        }
        Ok(())
    }

    /// Stores `batch` of an unarchiving into its topic's staged log, and at
    /// the section's end moves that log into place if it ends where the
    /// registry recorded, or removes it. Returns how it took the batch, and
    /// whether it moved the log.
    fn unarchive(&mut self, batch: Batch) -> Result<(Took, bool), NotTaken> {
        let topic = batch.topic;
        let Some(TopicState::Archived(archived)) = self.seen.topic(topic).map(|topic| topic.state)
        else {
            return Err(NotTaken::Refused("the topic is not archived".into()));
        };
        if batch.end.is_some_and(|end| end == archived)
            && self.logs.staged_topics()?.binary_search(&topic).is_err()
            && let Some(log) = self.logs.log(topic)?
            && log.end()? == archived
        {
            return Ok((Took::Held, false));
        }
        let log = self.logs.staged(topic)?;
        let ended = log.end()?;
        let (took, ended) = if ended == batch.after {
            if let Some(dictionary) = batch.dictionary {
                log.store_dictionary(dictionary.trained, dictionary.bytes)?;
            }
            let ended = if batch.entries.is_empty() {
                ended
            } else {
                log.restore(batch.after, batch.entries)
                    .map_err(|error| match error {
                        section::RestoreError::Storage(error) => NotTaken::Storage(error),
                        refused => NotTaken::Refused(refused.to_string()),
                    })?
            };
            (Took::Stored, ended)
        } else if ended.lsn.0.checked_sub(batch.after.lsn.0) == Some(batch.entries.len() as u64) {
            (Took::Held, ended)
        } else {
            return Err(NotTaken::Refused(format!(
                "the staged log ends at LSN {}, not at LSN {} that the batch continues",
                ended.lsn.0, batch.after.lsn.0
            )));
        };
        let Some(end) = batch.end else {
            return Ok((took, false));
        };
        if ended == end && end == archived {
            self.logs.move_staged(topic)?;
            Ok((took, true))
        } else {
            self.logs.remove_staged(topic)?;
            Err(NotTaken::Refused(format!(
                "the section ends at LSN {}, not where the topic was archived, LSN {}",
                ended.lsn.0, archived.lsn.0
            )))
        }
    }

    fn not_live(&self, topic: TopicId) -> bool {
        self.seen.topic(topic).is_some_and(|topic| !topic.is_live())
    }

    /// Returns the log of `topic`, creating it if the registry lists the
    /// topic live and it has none yet. A topic the registry marks deleted or
    /// archived is refused, whether or not its log is still there.
    fn log(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, LogError> {
        if self.logs.log(topic)?.is_none() {
            self.refresh()?;
            if self.seen.topic(topic).is_none() || self.not_live(topic) {
                return Err(LogError::UnknownTopic);
            }
            self.logs.create(topic)?;
        }
        if self.not_live(topic) {
            return Err(LogError::UnknownTopic);
        }
        self.logs.log(topic)?.ok_or(LogError::UnknownTopic)
    }
}

impl Synced {
    fn report(&self) {
        for topic in &self.created {
            info!(?topic, "created the log");
        }
        for topic in &self.stopped {
            info!(?topic, "stopped the log for an archiving");
        }
        for topic in &self.resumed {
            info!(
                ?topic,
                "resumed the log of a topic no longer being archived"
            );
        }
        for topic in &self.removed {
            info!(?topic, "removed the log of a deleted topic");
        }
        for topic in &self.removed_archived {
            info!(?topic, "removed the log of an archived topic");
        }
        for (topic, end) in &self.ended_elsewhere {
            warn!(
                ?topic,
                lsn = end.lsn.0,
                "the log of an archived topic ends elsewhere than the registry recorded"
            );
        }
        for topic in &self.removed_staged {
            info!(?topic, "removed the staged log of no unarchiving");
        }
        for topic in &self.orphans {
            warn!(?topic, "the log belongs to no topic in the registry");
        }
        for (topic, error) in &self.failed {
            if let Some(topic) = topic {
                warn!(?topic, %error, "syncing the log failed");
            } else {
                warn!(%error, "syncing with the registry failed");
            }
        }
    }
}

impl Taken {
    fn report(&self) {
        for (topic, number) in &self.stored {
            debug!(?topic, number, "stored a batch");
        }
        for (topic, number) in &self.held {
            info!(?topic, number, "the log held a batch already");
        }
        for (topic, number, reason) in &self.refused {
            warn!(?topic, number, reason, "refused a batch");
        }
        for topic in &self.moved {
            info!(?topic, "moved the unarchived log into place");
        }
        for (topic, error) in &self.failed {
            if let Some(topic) = topic {
                warn!(?topic, %error, "storing a batch failed");
            } else {
                warn!(%error, "taking the batches failed");
            }
        }
    }
}

impl Handler<Ingest> for Worker<'_> {
    fn handle<'a>(
        &mut self,
        request: Request,
        reply: Reply<'a, Ingest>,
    ) -> Result<Sent<'a>, taipe_ipc::Error> {
        dispatch(self, request, reply)
    }

    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        if let Some(synced) = self.sync_at(now) {
            synced.report();
        }
        self.take().report();
        Ok(())
    }
}

impl Service for Worker<'_> {
    fn head(&mut self, Head { topic, stream }: Head) -> Result<Option<log::Head>, LogError> {
        let head = self
            .topics
            .log(topic)
            .and_then(|log| Ok(log.head(&stream)?));
        if let Err(error) = &head {
            report_refusal(topic, "head", error);
        }
        head
    }

    fn append(
        &mut self,
        Append {
            topic,
            stream,
            append,
        }: Append,
    ) -> Result<Stored, AppendError> {
        let stored = self
            .topics
            .log(topic)
            .map_err(AppendError::from)
            .and_then(|log| {
                let appended = log.append(&stream, append, &self.rules)?;
                let trainable = log
                    .trainable()
                    .inspect_err(
                        |error| warn!(?topic, %error, "reading the trainable bytes failed"),
                    )
                    .ok();
                Ok(Stored {
                    appended,
                    trainable,
                })
            });
        match &stored {
            Ok(Stored {
                appended: Appended::Conflict(head),
                ..
            }) => debug!(?topic, ?head, "append conflicts with the head"),
            Ok(_) => {}
            Err(AppendError::Log(error)) => report_refusal(topic, "append", error),
            Err(error) => debug!(?topic, %error, "append refused"),
        }
        stored
    }

    fn train(
        &mut self,
        Train {
            topic,
            trained,
            sample,
        }: Train,
    ) -> Result<Option<Trained>, TrainError> {
        let log = match self.topics.log(topic) {
            Ok(log) => log,
            Err(error) => {
                report_refusal(topic, "train", &error);
                return Err(error.into());
            }
        };
        let started = Instant::now();
        let outcome = log.train(trained, sample.min(Self::MAX_SAMPLE));
        match &outcome {
            Ok(Some(dictionary)) => info!(
                ?topic,
                trained = dictionary.trained,
                entries = dictionary.entries,
                sample = dictionary.sample,
                size = dictionary.size,
                took = ?started.elapsed(),
                "trained a dictionary"
            ),
            Ok(None) => debug!(?topic, trained, "training asked on stale numbers"),
            Err(error) => warn!(?topic, %error, "training a dictionary failed"),
        }
        outcome.map_err(Into::into)
    }
}

impl From<log::TrainError> for TrainError {
    fn from(error: log::TrainError) -> Self {
        match error {
            log::TrainError::Storage(error) => LogError::from(error).into(),
            refused @ (log::TrainError::TooSmall { .. } | log::TrainError::Failed(_)) => {
                Self::Refused(refused.to_string())
            }
        }
    }
}

fn report_refusal(topic: TopicId, method: &str, error: &LogError) {
    match error {
        LogError::Storage(_) => error!(?topic, method, %error, "request failed"),
        LogError::UnknownTopic | LogError::Stopped => {
            debug!(?topic, method, %error, "request refused");
        }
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
            log::AppendError::Stopped(_) => Self::Log(LogError::Stopped),
        }
    }
}
