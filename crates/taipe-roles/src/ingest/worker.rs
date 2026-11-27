use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde::Deserialize;
use taipe_core::log::{
    self, Appended, Corrupt, End, LogWrite, Logs, StorageError, StreamId, TopicId, Trainable,
    Trained,
    section::{self, Section},
};
use taipe_core::registry::{
    Operation, OperationId, Registry, RegistryRead, RestoreRecord, Topic, TopicState,
};
use taipe_ipc::{
    Clock, Handler, IncarnationId, Monotonic, Reply, Sent, Server, Share, Stream, Tick,
};
use taipe_redact::{RedactionRules, Rule, RuleError};
use taipe_wire::auth::{Authenticated, Authorized, Method, WorkerKeys};
use taipe_wire::ingest::{self as wire, Answer};
use tracing::{debug, error, info, warn};

use super::backup::{self, Backup, BackupError, Ended, Finish, Store};
use super::{
    Answered, Append, Deny, Fence, Head, Ingest, LogError, Request, Service, Stored, Train,
    TrainError, dispatch,
};
use crate::Unchecked;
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
    #[serde(default)]
    pub backup_share: BackupShare,
}

fn default_sync() -> Duration {
    Duration::from_secs(1)
}

/// The backup server's part of the worker's time while both its channel
/// and the front's have a request waiting, above 0 and below 1; the front
/// gets the rest.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Deserialize)]
#[serde(try_from = "f64")]
pub struct BackupShare {
    front: Share,
    backup: Share,
}

impl BackupShare {
    /// Returns the front's share and the backup server's.
    pub fn shares(self) -> (Share, Share) {
        (self.front, self.backup)
    }
}

impl TryFrom<f64> for BackupShare {
    type Error = BackupShareError;

    fn try_from(fraction: f64) -> Result<Self, BackupShareError> {
        let (front, backup) = Share::split(fraction).ok_or(BackupShareError(fraction))?;
        Ok(Self { front, backup })
    }
}

impl Default for BackupShare {
    fn default() -> Self {
        Self::try_from(0.5).expect("a half is above 0 and below 1")
    }
}

#[derive(Debug, thiserror::Error)]
#[error("ingest.worker.backup_share must be above 0 and below 1, not {0}")]
pub struct BackupShareError(f64);

/// Appends to every topic's log in `logs`, one request at a time, redacting
/// each line with its rules, keeps the logs in line with the topic
/// registry, and stores the batches handed over in `batches`.
pub struct Worker<'a> {
    topics: Topics<'a>,
    batches: &'a mut dyn Batches,
    outcomes: Outcomes,
    rules: RedactionRules,
    /// The trainable bytes at each topic's latest failed training, so that
    /// no front has it retried before it is due.
    failed_trainings: HashMap<TopicId, u64>,
    every: Duration,
    synced: Option<Instant>,
    /// Whether the last tick stored or found a batch, so that more may wait.
    busy: bool,
    /// When the last tick ran, if it read a registry with a restore or an
    /// unarchiving in progress, whose batches may come at any time.
    storing: Option<Instant>,
    /// The section the backup channel's calls store into.
    open: Option<Open>,
    /// Where each section of a restore that this worker stored to its end
    /// ended, which finishing the restore checks each live topic's log
    /// against.
    restored: HashMap<(OperationId, TopicId), End>,
    /// The section whose log the backup channel's calls last moved into
    /// place.
    moved: Option<Open>,
    backup_share: BackupShare,
}

/// The channels the ingest worker serves outside restore mode: its front's,
/// and the backup server's when one runs, with the longest frame it carries.
pub struct Channels<'s> {
    pub front: &'s mut dyn Stream,
    pub backup: Option<(&'s mut dyn Stream, usize)>,
}

/// The peer at the other end of one of the ingest worker's channels.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Peer {
    Front,
    Backup,
}

impl Peer {
    pub fn name(self) -> &'static str {
        match self {
            Self::Front => "front",
            Self::Backup => "backup server",
        }
    }
}

/// How serving failed, and on which peer's channel if not in a tick.
#[derive(Debug, thiserror::Error)]
#[error("{}{error}", peer.map_or(String::new(), |peer| format!("the {}'s channel: ", peer.name())))]
pub struct ServeError {
    pub peer: Option<Peer>,
    #[source]
    pub error: taipe_ipc::Error,
}

impl ServeError {
    pub fn new(peer: Option<Peer>, error: taipe_ipc::Error) -> Self {
        Self { peer, error }
    }
}

/// A section of an operation that the backup channel's calls store into.
#[derive(Clone, Copy)]
struct Open {
    operation: OperationId,
    section: Section,
}

/// The logs, with the registry they follow.
struct Topics<'a> {
    logs: &'a mut dyn Logs,
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    unsynced: bool,
    /// Whether the server runs in restore mode, where a log is created
    /// only with the first batch of its section.
    restoring: bool,
    stops: Stops,
}

/// Which live log the worker stopped for an archiving.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stops {
    /// Not known until a sync looks at every live log.
    Unchecked,
    Known(Option<(OperationId, TopicId)>),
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
    /// Live topics with an end they were unarchived at and no log, for
    /// which no log is created.
    pub stranded: Vec<TopicId>,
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
    /// Whether a restore was finished, now or before.
    pub finished: bool,
    /// Why finishing a restore was refused.
    pub finish_refused: Option<String>,
    pub failed: Vec<(Option<TopicId>, StorageError)>,
}

/// Whose outcomes the handover holds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcomes {
    Unknown,
    /// Those of this operation alone, or none.
    Of(Option<OperationId>),
}

/// How a batch was taken: stored, or found held already, and the end of
/// its section if the batch reached it.
struct Took {
    held: bool,
    ended: Option<log::End>,
    /// Whether a staged log was moved into place.
    moved: bool,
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
                restoring: false,
                stops: Stops::Unchecked,
            },
            batches,
            outcomes: Outcomes::Unknown,
            rules: RedactionRules::new(config.rules)?,
            failed_trainings: HashMap::new(),
            every: config.sync,
            backup_share: config.backup_share,
            synced: None,
            busy: false,
            storing: None,
            open: None,
            restored: HashMap::new(),
            moved: None,
        })
    }

    /// Does what the worker does between requests, at `now`: syncs if due,
    /// and takes what is handed over, reporting both. Returns what it took,
    /// for a worker that serves no front.
    pub fn tick_alone(&mut self, now: Instant) -> Taken {
        if let Some(synced) = self.sync_at(now) {
            synced.report();
        }
        let taken = self.take();
        taken.report();
        self.busy = !taken.stored.is_empty() || !taken.held.is_empty();
        self.storing = (taken.failed.is_empty()
            && matches!(
                self.topics.seen.operation(),
                Some(Operation::Unarchiving { .. } | Operation::Restore { .. })
            ))
        .then_some(now);
        taken
    }

    /// How often the worker looks for batches while a restore or an
    /// unarchiving is in progress.
    pub const STORING_TICK: Duration = Duration::from_millis(20);

    /// Returns how soon after `now` the worker ticks again: when its next
    /// sync is due, at once after a tick that stored or found a batch, and
    /// [`STORING_TICK`](Self::STORING_TICK) after its last tick while a
    /// restore or an unarchiving is in progress, unless the last tick failed.
    #[must_use]
    pub fn next_tick(&self, now: Instant) -> Duration {
        let sync = self.synced.map_or(Duration::ZERO, |synced| {
            (synced + self.every).saturating_duration_since(now)
        });
        if self.busy {
            Duration::ZERO
        } else if let Some(ticked) = self.storing {
            sync.min((ticked + Self::STORING_TICK).saturating_duration_since(now))
        } else {
            sync
        }
    }

    /// Runs the worker as the server's restore mode needs it: it creates no
    /// log of its own accord, and stores the sections of a restore.
    #[must_use]
    pub fn restoring(mut self) -> Self {
        self.topics.restoring = true;
        self
    }

    /// Answers the requests on `channels` as [`Self::serving`] with `keys`
    /// and `line_ceiling` does, sharing its time between them by its
    /// `backup_share`, and ticks after each request and whenever
    /// [`next_tick`](Self::next_tick) comes due, measuring with `clock`.
    /// Returns which channel's peer closed it, which ends serving.
    ///
    /// # Errors
    ///
    /// Returns, with the channel it failed on, the error [`Server::channel`]
    /// fails with if our channel hello exceeds `max_frame`, and the one
    /// [`Server::serve`] fails with.
    pub fn serve(
        &mut self,
        channels: Channels<'_>,
        keys: &WorkerKeys,
        line_ceiling: u64,
        incarnation: IncarnationId,
        max_frame: usize,
        clock: &dyn Clock,
    ) -> Result<Peer, ServeError> {
        let mut server = Server::new(clock);
        let on = |peer| move |error| ServeError::new(Some(peer), error);
        let (front_share, backup) = match channels.backup {
            Some((backup, frame)) => {
                let (front, part) = self.backup_share.shares();
                (front, Some((backup, part, frame)))
            }
            None => (Share::WHOLE, None),
        };
        server
            .channel::<Ingest>(channels.front, incarnation, front_share, None, max_frame)
            .map_err(on(Peer::Front))?;
        let backup = backup
            .map(|(backup, share, frame)| {
                server.channel::<Backup>(backup, incarnation, share, None, frame)
            })
            .transpose()
            .map_err(on(Peer::Backup))?;
        let peer = |channel| {
            if Some(channel) == backup {
                Peer::Backup
            } else {
                Peer::Front
            }
        };
        server
            .serve(&mut self.serving(keys, line_ceiling))
            .map(|ended| peer(ended.channel))
            .map_err(|failed| ServeError::new(failed.channel.map(peer), *failed.error))
    }

    /// Returns the worker as it serves its front: it runs a request the
    /// front forwards only once it checked it with `keys`, as a request its
    /// client sent and its ACL server vouched for, and its lines against
    /// `line_ceiling`.
    pub fn serving<'w>(&'w mut self, keys: &'w WorkerKeys, line_ceiling: u64) -> Serving<'w, 'a> {
        Serving {
            worker: self,
            keys,
            line_ceiling,
        }
    }

    /// Returns the worker as it serves the backup server in restore mode,
    /// into which it puts the worker as [`restoring`](Self::restoring)
    /// does, and where it finishes a restore by removing `marker`.
    pub fn serving_restore<'w>(
        &'w mut self,
        marker: &'w mut dyn RestoreMarker,
    ) -> Restoring<'w, 'a> {
        self.topics.restoring = true;
        Restoring {
            worker: self,
            marker,
        }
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

    /// Stores the batches handed over for the unarchiving or the restore in
    /// progress, each topic's in order after the last one stored, records
    /// each outcome, and finishes a restore once nothing else of it waits.
    /// Removes the outcomes of every operation but the one in progress.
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
        let Some(operation @ (Operation::Unarchiving { .. } | Operation::Restore { .. })) =
            operation
        else {
            return taken;
        };
        let handed = match self.batches.list() {
            Ok(handed) => handed,
            Err(error) => {
                taken.failed.push((None, error));
                return taken;
            }
        };
        let mut topics: Vec<TopicId> = handed
            .iter()
            .filter_map(|handed| match *handed {
                Handed::Batch {
                    operation: of,
                    topic,
                    ..
                } if of == operation.id() => Some(topic),
                _ => None,
            })
            .collect();
        topics.dedup();
        if let Operation::Unarchiving { topic, .. } = operation {
            topics.retain(|&of| of == topic);
        }
        for topic in topics {
            if let Err(error) = self.take_topic(operation, topic, &handed, &mut taken) {
                taken.failed.push((Some(topic), error));
            }
        }
        if let Operation::Restore { id } = operation
            && let Err(error) = self.finish(
                id,
                handed.contains(&Handed::Finish { operation: id }),
                &mut taken,
            )
        {
            taken.failed.push((None, error));
        }
        taken
    }

    /// Takes the batches of `topic` among `handed` for `operation`.
    fn take_topic(
        &mut self,
        operation: Operation,
        topic: TopicId,
        handed: &[Handed],
        taken: &mut Taken,
    ) -> Result<(), StorageError> {
        let id = operation.id();
        let mut next = match self.batches.outcome(id, Some(topic))? {
            None => 0,
            Some(Outcome::Stored { number, .. }) => number + 1,
            Some(_) => return Ok(()),
        };
        for &handed in handed {
            let Handed::Batch {
                operation: of,
                topic: from,
                number,
            } = handed
            else {
                continue;
            };
            if of != id || from != topic || number < next {
                continue;
            }
            if number > next {
                break;
            }
            let Some(batch) = self.batches.read(handed)? else {
                break;
            };
            let outcome = if batch.operation != id || batch.topic != topic || batch.number != number
            {
                Err(NotTaken::Refused(
                    "the batch is not the one its name says".into(),
                ))
            } else if let Operation::Unarchiving { end, .. } = operation {
                self.topics.unarchive(batch, end)
            } else {
                self.topics.restore(batch)
            };
            match outcome {
                Ok(took) => {
                    if took.moved {
                        taken.moved.push(topic);
                    }
                    let stored = Outcome::Stored {
                        number,
                        end: took.ended,
                    };
                    self.batches.record(id, Some(topic), &stored)?;
                    if took.held {
                        taken.held.push((topic, number));
                    } else {
                        taken.stored.push((topic, number));
                    }
                    next = number + 1;
                }
                Err(NotTaken::Refused(reason)) => {
                    self.batches.record(
                        id,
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

    /// Finishes the restore `operation` if `asked` and no batch of it
    /// waits: checks, in the registry read after the handover was listed,
    /// that it is in progress with its replay ended, then that every topic the registry marks live
    /// has a log that ends at the end its section named, and records the
    /// outcome.
    /// Reports a restore finished before as finished again.
    fn finish(
        &mut self,
        operation: OperationId,
        asked: bool,
        taken: &mut Taken,
    ) -> Result<(), StorageError> {
        match self.batches.outcome(operation, None)? {
            Some(Outcome::Finished) => {
                taken.finished = true;
                return Ok(());
            }
            Some(_) => return Ok(()),
            None if !asked => return Ok(()),
            None => {}
        }
        let waiting =
            self.batches.list()?.into_iter().any(
                |handed| matches!(handed, Handed::Batch { operation: of, .. } if of == operation),
            );
        if waiting {
            return Ok(());
        }
        self.topics.refresh()?;
        let refusal = if !self.topics.restoring {
            Some("the server is not in restore mode".to_owned())
        } else if self.topics.seen.operation() != Some(Operation::Restore { id: operation }) {
            Some("no restore is in progress".to_owned())
        } else if !self.topics.replay_ended(operation) {
            Some("the restore's replay has not ended".to_owned())
        } else {
            self.unfinished(operation)?
        };
        let outcome = match refusal {
            None => Outcome::Finished,
            Some(reason) => Outcome::FinishRefused { reason },
        };
        self.batches.record(operation, None, &outcome)?;
        match outcome {
            Outcome::FinishRefused { reason } => taken.finish_refused = Some(reason),
            _ => taken.finished = true,
        }
        Ok(())
    }

    /// Returns why the restore `operation` is not done, if it is not: a live
    /// topic without a section stored to its end. Makes the log of each live
    /// topic durable once it finds it done.
    fn unfinished(&mut self, operation: OperationId) -> Result<Option<String>, StorageError> {
        let live: Vec<TopicId> = self
            .topics
            .seen
            .topics()
            .filter(|topic| topic.is_live())
            .map(|topic| topic.id)
            .collect();
        for topic in live {
            let Some(Outcome::Stored { end: Some(end), .. }) =
                self.batches.outcome(operation, Some(topic))?
            else {
                return Ok(Some(format!(
                    "topic {} has no section stored to its end",
                    hex::encode(topic.0)
                )));
            };
            let done = match self.topics.logs.log(topic)? {
                Some(log) if log.end()? == end => log,
                _ => {
                    return Ok(Some(format!(
                        "the log of topic {} does not end where its section did",
                        hex::encode(topic.0)
                    )));
                }
            };
            done.sync()?;
        }
        Ok(None)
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
            if let Err(error) = Self::sync_topic(
                self.logs,
                topic,
                present,
                operation,
                self.restoring,
                &mut synced,
            ) {
                synced.failed.push((Some(topic.id), error));
            }
        }
        self.sync_stops(&mut synced);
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
        restoring: bool,
        synced: &mut Synced,
    ) -> Result<(), StorageError> {
        match topic.state {
            TopicState::Live { unarchived } => {
                if !present && !restoring {
                    if unarchived.is_some() {
                        synced.stranded.push(topic.id);
                    } else {
                        logs.create(topic.id)?;
                        synced.created.push(topic.id);
                    }
                }
                Ok(())
            }
            TopicState::Archived(end) => {
                if Self::unarchiving(operation) == Some(topic.id) {
                    return Ok(());
                }
                let Some(log) = logs.log(topic.id)? else {
                    return logs.remove(topic.id);
                };
                let ended = log.end()?;
                if ended == end {
                    logs.remove(topic.id)?;
                    synced.removed_archived.push(topic.id);
                } else {
                    logs.close(topic.id);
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

    /// Stops the log of the topic that the operation in progress archives,
    /// and resumes the one stopped before. Until a sync has done so, it
    /// looks at every live log, closing each after.
    fn sync_stops(&mut self, synced: &mut Synced) {
        let archiving = match self.seen.operation() {
            Some(Operation::Archiving { id, topic }) => Some((id, topic)),
            _ => None,
        };
        match self.stops {
            Stops::Known(known) if known == archiving => return,
            Stops::Known(known) => {
                let live = |topic| self.seen.topic(topic).is_some_and(Topic::is_live);
                if let Some((_, topic)) = known.filter(|&(_, topic)| live(topic))
                    && let Err(error) = Self::stop(self.logs, topic, None, synced)
                {
                    synced.failed.push((Some(topic), error));
                }
                if let Some((id, topic)) = archiving
                    && let Err(error) = Self::stop(self.logs, topic, Some(id), synced)
                {
                    synced.failed.push((Some(topic), error));
                }
            }
            Stops::Unchecked => {
                for topic in self.seen.topics() {
                    if !topic.is_live() {
                        continue;
                    }
                    let id = archiving
                        .filter(|&(_, archived)| archived == topic.id)
                        .map(|(id, _)| id);
                    if let Err(error) = Self::stop(self.logs, topic.id, id, synced) {
                        synced.failed.push((Some(topic.id), error));
                    }
                    self.logs.close(topic.id);
                }
            }
        }
        if synced.failed.is_empty() {
            self.stops = Stops::Known(archiving);
        }
    }

    /// Stops the log of `topic` for the archiving `id`, or resumes it if
    /// `id` is `None`, unless it is so already.
    fn stop(
        logs: &mut dyn Logs,
        topic: TopicId,
        id: Option<OperationId>,
        synced: &mut Synced,
    ) -> Result<(), StorageError> {
        let Some(log) = logs.log(topic)? else {
            return Ok(());
        };
        if log.stopped()?.map(|stopped| stopped.operation) == id {
            return Ok(());
        }
        if let Some(id) = id {
            log.stop(id)?;
            synced.stopped.push(topic);
        } else {
            log.resume()?;
            synced.resumed.push(topic);
        }
        Ok(())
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

    /// Returns whether the registry last read holds the restore `operation`
    /// with its replay ended.
    fn replay_ended(&self, operation: OperationId) -> bool {
        self.seen.restore()
            == Some(RestoreRecord {
                id: operation,
                replay_ended: true,
            })
    }

    /// Stores `batch` of an unarchiving into its topic's staged log, made
    /// anew for the section's first batch, and at the section's end moves
    /// that log into place if it ends at `archived`, or removes it. A last
    /// batch whose log is in place already, at that end and not stopped,
    /// was moved before its outcome was recorded; an archived log left in
    /// place is stopped, and is replaced.
    fn unarchive(&mut self, batch: Batch, archived: End) -> Result<Took, NotTaken> {
        let topic = batch.topic;
        if batch.end.is_some_and(|end| end == archived)
            && self.logs.staged_topics()?.binary_search(&topic).is_err()
            && let Some(log) = self.logs.log(topic)?
            && log.end()? == archived
            && log.stopped()?.is_none()
        {
            return Ok(Took {
                held: true,
                ended: Some(archived),
                moved: false,
            });
        }
        let end = batch.end;
        if batch.number == 0 {
            self.logs.remove_staged(topic)?;
        }
        let (held, ended) = Self::store(self.logs.staged(topic)?, batch)?;
        let Some(end) = end else {
            return Ok(Took {
                held,
                ended: None,
                moved: false,
            });
        };
        if ended == end && end == archived {
            self.logs.move_staged(topic)?;
            Ok(Took {
                held,
                ended: Some(end),
                moved: true,
            })
        } else {
            self.logs.remove_staged(topic)?;
            Err(NotTaken::Refused(format!(
                "the section ends at LSN {}, not at the LSN and topic chain the topic was \
                 archived at, LSN {}",
                ended.lsn.0, archived.lsn.0
            )))
        }
    }

    /// Stores `batch` of a restore into its topic's log, creating the log
    /// with the section's first batch.
    fn restore(&mut self, batch: Batch) -> Result<Took, NotTaken> {
        if !self.restoring {
            return Err(NotTaken::Refused(
                "the server is not in restore mode".into(),
            ));
        }
        let topic = batch.topic;
        if !self.seen.topic(topic).is_some_and(Topic::is_live) {
            return Err(NotTaken::Refused("the topic is not live".into()));
        }
        let end = batch.end;
        let (held, ended) = match self.logs.log(topic)? {
            Some(log) => Self::store(log, batch)?,
            None if batch.number == 0 => Self::store(self.logs.create(topic)?, batch)?,
            None => {
                return Err(NotTaken::Refused(
                    "the topic has no log for the batch to continue".into(),
                ));
            }
        };
        match end {
            Some(end) if end != ended => Err(NotTaken::Refused(format!(
                "the section ends at LSN {}, not at the LSN and topic chain it names, LSN {}",
                ended.lsn.0, end.lsn.0
            ))),
            end => Ok(Took {
                held,
                ended: end,
                moved: false,
            }),
        }
    }

    /// Stores `batch` in `log` if the log ends where the batch continues,
    /// takes it as held if the log ends its entries past that, and refuses
    /// it otherwise. Returns whether it was held, and where the log ends.
    fn store(log: &mut dyn LogWrite, batch: Batch) -> Result<(bool, log::End), NotTaken> {
        let ended = log.end()?;
        let (held, ended) = if ended == batch.after {
            let ended = if batch.entries.is_empty() {
                ended
            } else {
                log.restore(batch.after, batch.entries)
                    .map_err(|error| match error {
                        section::RestoreError::Storage(error) => NotTaken::Storage(error),
                        refused => NotTaken::Refused(refused.to_string()),
                    })?
            };
            (false, ended)
        } else if ended.lsn.0.checked_sub(batch.after.lsn.0) == Some(batch.entries.len() as u64) {
            (true, ended)
        } else {
            return Err(NotTaken::Refused(format!(
                "the log ends at LSN {}, not at LSN {} that the batch continues",
                ended.lsn.0, batch.after.lsn.0
            )));
        };
        Ok((held, ended))
    }

    fn not_live(&self, topic: TopicId) -> bool {
        self.seen.topic(topic).is_some_and(|topic| !topic.is_live())
    }

    /// Returns the log of `topic`, creating it if the registry lists the
    /// topic live with no end it was unarchived at, and it has none yet. A
    /// topic the registry marks deleted or archived is refused, whether or
    /// not its log is still there, and a live one with such an end and no
    /// log fails as stranded. The
    /// registry is read again before a refusal, as a topic may have been
    /// unarchived since it was last read.
    fn log(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, LogError> {
        let present = self.logs.log(topic)?.is_some();
        if !present || self.not_live(topic) {
            self.refresh()?;
        }
        if self.not_live(topic) || (!present && self.seen.topic(topic).is_none()) {
            return Err(LogError::UnknownTopic);
        }
        if !present {
            if self.seen.topic(topic).and_then(Topic::unarchived).is_some() {
                return Err(LogError::Stranded);
            }
            self.logs.create(topic)?;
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
        for topic in &self.stranded {
            error!(?topic, "the unarchived topic has no log");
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

/// A worker serving its front, and the backup server outside restore mode,
/// as [`Worker::serving`] returns it.
pub struct Serving<'w, 'a> {
    worker: &'w mut Worker<'a>,
    keys: &'w WorkerKeys,
    line_ceiling: u64,
}

impl Handler<Ingest> for Serving<'_, '_> {
    fn handle<'a>(
        &mut self,
        request: Request,
        reply: Reply<'a, Ingest>,
    ) -> Result<Sent<'a>, taipe_ipc::Error> {
        dispatch(self, request, reply)
    }
}

impl Handler<Backup> for Serving<'_, '_> {
    fn handle<'a>(
        &mut self,
        request: backup::Request,
        reply: Reply<'a, Backup>,
    ) -> Result<Sent<'a>, taipe_ipc::Error> {
        backup::dispatch(self, request, reply)
    }
}

impl backup::Service for Serving<'_, '_> {
    fn store(&mut self, request: Store) -> Result<backup::Stored, BackupError> {
        self.worker.store(request)
    }

    // Outside restore mode the starter has seen to it that no restore's
    // marker is there: the restore was finished.
    fn finish(&mut self, _: Finish) -> Result<(), BackupError> {
        Ok(())
    }

    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError> {
        self.worker.train_stored(request)
    }
}

impl Tick for Serving<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        self.worker.tick_alone(now);
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        Some(self.worker.next_tick(now))
    }
}

/// A worker serving the backup server in restore mode, as
/// [`Worker::serving_restore`] returns it.
pub struct Restoring<'w, 'a> {
    worker: &'w mut Worker<'a>,
    marker: &'w mut dyn RestoreMarker,
}

impl Handler<Backup> for Restoring<'_, '_> {
    fn handle<'a>(
        &mut self,
        request: backup::Request,
        reply: Reply<'a, Backup>,
    ) -> Result<Sent<'a>, taipe_ipc::Error> {
        backup::dispatch(self, request, reply)
    }
}

impl backup::Service for Restoring<'_, '_> {
    fn store(&mut self, request: Store) -> Result<backup::Stored, BackupError> {
        self.worker.store(request)
    }

    fn finish(&mut self, request: Finish) -> Result<(), BackupError> {
        self.worker.finish_restore(request, self.marker)
    }

    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError> {
        self.worker.train_stored(request)
    }
}

impl Tick for Restoring<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        if let Some(synced) = self.worker.sync_at(now) {
            synced.report();
        }
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        Some(self.worker.next_tick(now))
    }
}

impl Serving<'_, '_> {
    /// Returns how the worker answers the request `authorized` names with
    /// `answer`, or with what the log's `error` stands for.
    fn answered(&self, authorized: &Authorized, answer: &Result<Answer, LogError>) -> Answered {
        let key = self.keys.response_key(authorized.connection);
        let authenticate =
            |answer: Answer| answer.authenticate(&key, authorized.id, &authorized.hash);
        match answer {
            Ok(answer) => Answered::Authenticated(authenticate(*answer)),
            Err(LogError::UnknownTopic) => Answered::Denied(authenticate(Answer::Denied)),
            Err(LogError::Stopped | LogError::Stranded | LogError::Storage(_)) => {
                Answered::Unavailable
            }
        }
    }
}

impl Service for Serving<'_, '_> {
    fn head(&mut self, Head { forwarded }: Head) -> Result<Answered, Unchecked> {
        let path = wire::open_head(self.keys, &forwarded, Monotonic::now().0)
            .map_err(|error| Unchecked::of(&error, Method::Head))?;
        let authorized = forwarded.voucher.authorized;
        let stream = StreamId::new(authorized.identity, path);
        let head = self.worker.head(authorized.topic, &stream);
        Ok(self.answered(&authorized, &head.map(Answer::Head)))
    }

    fn append(&mut self, Append { forwarded }: Append) -> Result<Stored, Unchecked> {
        let (path, append) =
            wire::open_append(self.keys, &forwarded, Monotonic::now().0, self.line_ceiling)
                .map_err(|error| Unchecked::of(&error, Method::Append))?;
        let authorized = forwarded.voucher.authorized;
        let stream = StreamId::new(authorized.identity, path);
        let (answer, trainable) = match self.worker.append(authorized.topic, &stream, append) {
            Ok((appended, trainable)) => (Ok(Answer::Appended(appended)), trainable),
            Err(AppendError::Corrupt(corrupt)) => (Ok(Answer::Corrupt(corrupt)), None),
            Err(AppendError::Log(error)) => (Err(error), None),
        };
        Ok(Stored {
            answered: self.answered(&authorized, &answer),
            trainable,
        })
    }

    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError> {
        self.worker.train(request)
    }

    fn deny(&mut self, Deny { denied }: Deny) -> Option<Authenticated> {
        let voucher = denied.voucher;
        if let Err(rejection) = wire::open_denied(self.keys, &denied, self.line_ceiling) {
            Unchecked::report(&rejection.into(), voucher.method);
            return None;
        }
        let key = self.keys.response_key(voucher.connection);
        Some(Answer::Denied.authenticate(&key, voucher.id, &voucher.hash))
    }

    fn fence(&mut self, Fence { voucher }: Fence) -> Option<Authenticated> {
        match self.keys.open_fence(&voucher) {
            Ok(key) => Some(wire::fenced(&key, voucher.hello)),
            Err(error) => {
                error!(%error, "a fence voucher failed a check");
                None
            }
        }
    }
}

/// Why the log stored nothing of an append.
#[derive(Debug, thiserror::Error)]
enum AppendError {
    #[error(transparent)]
    Log(LogError),
    #[error(transparent)]
    Corrupt(Corrupt),
}

impl Worker<'_> {
    fn head(&mut self, topic: TopicId, stream: &StreamId) -> Result<Option<log::Head>, LogError> {
        let head = self.topics.log(topic).and_then(|log| Ok(log.head(stream)?));
        if let Err(error) = &head {
            report_refusal(topic, "head", error);
        }
        head
    }

    /// Appends `append` to `stream` in the log of `topic`, and returns its
    /// outcome with the log's trainable bytes after it, `None` if they
    /// cannot be read.
    fn append(
        &mut self,
        topic: TopicId,
        stream: &StreamId,
        append: log::Append,
    ) -> Result<(Appended, Option<Trainable>), AppendError> {
        let stored = self
            .topics
            .log(topic)
            .map_err(AppendError::Log)
            .and_then(|log| {
                let appended = log.append(stream, append, &self.rules)?;
                let trainable = log
                    .trainable()
                    .inspect_err(
                        |error| warn!(?topic, %error, "reading the trainable bytes failed"),
                    )
                    .ok();
                Ok((appended, trainable))
            });
        match &stored {
            Ok((Appended::Conflict(head), _)) => {
                debug!(?topic, ?head, "append conflicts with the head");
            }
            Ok(_) => {}
            Err(AppendError::Log(error)) => report_refusal(topic, "append", error),
            Err(error) => debug!(?topic, %error, "append refused"),
        }
        stored
    }

    fn train(&mut self, train: Train) -> Result<Option<Trained>, TrainError> {
        let log = self.topics.log(train.topic);
        Self::train_log(&mut self.failed_trainings, log, train)
    }

    /// Trains `log`, the log of `train`'s topic, as [`Train`] asks.
    fn train_log(
        failed_trainings: &mut HashMap<TopicId, u64>,
        log: Result<&mut dyn LogWrite, LogError>,
        Train {
            topic,
            trained,
            sample,
        }: Train,
    ) -> Result<Option<Trained>, TrainError> {
        let found = log.and_then(|log| Ok((log.trainable()?, log)));
        let (trainable, log) = match found {
            Ok(found) => found,
            Err(error) => {
                report_refusal(topic, "train", &error);
                return Err(error.into());
            }
        };
        if !trainable.is_due(failed_trainings.get(&topic).copied()) {
            debug!(?topic, ?trainable, "training asked before the log is due");
            return Err(TrainError::NotDue);
        }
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
            Err(error) => {
                warn!(?topic, %error, "training a dictionary failed");
                failed_trainings.insert(topic, trainable.bytes);
            }
        }
        outcome.map_err(Into::into)
    }
}

/// The marker of a restore in progress, `logs/.restoring`, whose removal
/// commits the restore.
pub trait RestoreMarker {
    /// Returns whether the marker is there.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if it cannot be told whether the marker is
    /// there.
    fn is_present(&self) -> Result<bool, StorageError>;

    /// Removes the marker durably, or makes its absence durable if it is
    /// gone already.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if it cannot be removed.
    fn remove(&mut self) -> Result<(), StorageError>;
}

impl Worker<'_> {
    /// Stores the entries of a backup channel's call in the log of the
    /// section it opens or continues: the topic's log in a restore, its staged
    /// log in an unarchiving.
    fn store(&mut self, store: Store) -> Result<backup::Stored, BackupError> {
        let operation = store.operation;
        let topic = store
            .opens
            .or(self.open.map(|open| open.section))
            .map(|section| section.topic);
        let stored = self.store_section(store);
        if let Err(error) = &stored {
            self.open = None;
            match error {
                BackupError::Refused(reason) => {
                    warn!(?topic, ?operation, reason, "refused a store");
                }
                BackupError::Storage(_) => error!(?topic, ?operation, %error, "storing failed"),
            }
        }
        stored
    }

    fn store_section(
        &mut self,
        Store {
            operation,
            opens,
            entries,
            ends,
        }: Store,
    ) -> Result<backup::Stored, BackupError> {
        self.topics.refresh()?;
        let Some(in_progress) = self
            .topics
            .seen
            .operation()
            .filter(|in_progress| in_progress.id() == operation)
        else {
            return Err(BackupError::Refused(
                "the call names no operation in progress".into(),
            ));
        };
        if let Some(section) = opens {
            self.open_section(in_progress, section)?;
        }
        let Some(open) = self.open.filter(|open| open.operation == operation) else {
            return Err(BackupError::Refused("the call continues no section".into()));
        };
        let topic = open.section.topic;
        let log = if let Operation::Unarchiving { .. } = in_progress {
            self.topics.logs.staged(topic)?
        } else {
            self.topics
                .logs
                .log(topic)?
                .ok_or_else(|| BackupError::Refused("the topic has no log".into()))?
        };
        if !entries.is_empty() {
            let after = log.end()?;
            log.restore(after, entries)?;
        }
        let trainable = log
            .trainable()
            .inspect_err(|error| warn!(?topic, %error, "reading the trainable bytes failed"))
            .ok();
        if !ends {
            return Ok(backup::Stored {
                trainable,
                ended: None,
            });
        }
        self.open = None;
        let end = log.end()?;
        let ended = match in_progress {
            Operation::Unarchiving { end: archived, .. }
                if end == open.section.end && end == archived =>
            {
                self.topics.logs.move_staged(topic)?;
                self.failed_trainings.remove(&topic);
                self.moved = Some(open);
                info!(?topic, "moved the unarchived log into place");
                Ended::InPlace
            }
            Operation::Unarchiving { end: archived, .. } => {
                self.topics.logs.remove_staged(topic)?;
                return Err(BackupError::Refused(format!(
                    "the section of topic {} ends at LSN {}, not at the end it names, LSN {}, \
                     and the topic was archived at, LSN {}",
                    hex::encode(topic.0),
                    end.lsn.0,
                    open.section.end.lsn.0,
                    archived.lsn.0
                )));
            }
            _ if end == open.section.end => {
                self.restored.insert((operation, topic), end);
                Ended::Restored
            }
            _ => {
                return Err(BackupError::Refused(format!(
                    "the section of topic {} ends at LSN {}, not at the end it names, LSN {}",
                    hex::encode(topic.0),
                    end.lsn.0,
                    open.section.end.lsn.0
                )));
            }
        };
        Ok(backup::Stored {
            trainable,
            ended: Some(ended),
        })
    }

    /// Opens `section` for `in_progress`, the operation in progress, with a
    /// log of its own: a staged log made anew for an unarchiving of its
    /// topic, or a new log for a restore of a live topic that has none.
    fn open_section(
        &mut self,
        in_progress: Operation,
        section: Section,
    ) -> Result<(), BackupError> {
        self.open = None;
        let topic = section.topic;
        match in_progress {
            Operation::Unarchiving { topic: of, .. } if of == topic => {
                self.topics.logs.remove_staged(topic)?;
                self.failed_trainings.remove(&topic);
            }
            Operation::Unarchiving { .. } => {
                return Err(BackupError::Refused(
                    "the unarchiving in progress is of another topic".into(),
                ));
            }
            Operation::Restore { .. } if !self.topics.restoring => {
                return Err(BackupError::Refused(
                    "the server is not in restore mode".into(),
                ));
            }
            Operation::Restore { .. } => {
                if !self.topics.seen.topic(topic).is_some_and(Topic::is_live) {
                    return Err(BackupError::Refused("the topic is not live".into()));
                }
                if self.topics.logs.log(topic)?.is_some() {
                    return Err(BackupError::Refused("the topic has a log already".into()));
                }
                self.topics.logs.create(topic)?;
            }
            Operation::Backup { .. } | Operation::Archiving { .. } => {
                return Err(BackupError::Refused(
                    "the operation in progress stores no section".into(),
                ));
            }
        }
        self.open = Some(Open {
            operation: in_progress.id(),
            section,
        });
        Ok(())
    }

    /// Finishes the restore `operation`, which must be in progress with its
    /// replay ended, unless `marker` is gone already, then only making its
    /// removal durable: checks that the log of every topic the registry marks
    /// live ends where a section this worker stored to its end ended, makes
    /// those logs durable and removes `marker`.
    fn finish_restore(
        &mut self,
        Finish { operation }: Finish,
        marker: &mut dyn RestoreMarker,
    ) -> Result<(), BackupError> {
        self.topics.refresh()?;
        if self.topics.seen.operation() != Some(Operation::Restore { id: operation }) {
            return Err(BackupError::Refused(
                "the call names no restore in progress".into(),
            ));
        }
        if !self.topics.replay_ended(operation) {
            return Err(BackupError::Refused(
                "the restore's replay has not ended".into(),
            ));
        }
        if !marker.is_present()? {
            marker.remove()?;
            return Ok(());
        }
        let live: Vec<TopicId> = self
            .topics
            .seen
            .topics()
            .filter(|topic| topic.is_live())
            .map(|topic| topic.id)
            .collect();
        for topic in live {
            let Some(&end) = self.restored.get(&(operation, topic)) else {
                return Err(BackupError::Refused(format!(
                    "topic {} has no section stored to its end",
                    hex::encode(topic.0)
                )));
            };
            let log = match self.topics.logs.log(topic)? {
                Some(log) if log.end()? == end => log,
                _ => {
                    return Err(BackupError::Refused(format!(
                        "the log of topic {} does not end where its section did",
                        hex::encode(topic.0)
                    )));
                }
            };
            log.sync()?;
        }
        self.open = None;
        marker.remove()?;
        info!("restored");
        Ok(())
    }

    /// Trains a log for the backup server, as [`Topics::log_to_train`]
    /// picks it.
    fn train_stored(&mut self, train: Train) -> Result<Option<Trained>, TrainError> {
        let log = self.topics.log_to_train(train.topic, self.open, self.moved);
        Self::train_log(&mut self.failed_trainings, log, train)
    }
}

impl Topics<'_> {
    /// Returns the log of `topic` the backup server may train, one that the
    /// backup channel's calls of the operation in progress stored into: in
    /// an unarchiving of `topic`, the staged log of `open`,
    /// its section open, or else the log of `moved`, the section it moved
    /// into place; in a restore, in restore mode, the log of a live topic.
    /// Any other is [`LogError::UnknownTopic`].
    fn log_to_train(
        &mut self,
        topic: TopicId,
        open: Option<Open>,
        moved: Option<Open>,
    ) -> Result<&mut dyn LogWrite, LogError> {
        self.refresh()?;
        let of = |section: Option<Open>, id| {
            section.is_some_and(|section| section.operation == id && section.section.topic == topic)
        };
        match self.seen.operation() {
            Some(Operation::Unarchiving { id, .. }) if of(open, id) => {
                Ok(self.logs.staged(topic)?)
            }
            Some(Operation::Unarchiving { id, .. }) if of(moved, id) => {
                self.logs.log(topic)?.ok_or(LogError::UnknownTopic)
            }
            Some(Operation::Restore { .. })
                if self.restoring && self.seen.topic(topic).is_some_and(Topic::is_live) =>
            {
                self.logs.log(topic)?.ok_or(LogError::UnknownTopic)
            }
            _ => Err(LogError::UnknownTopic),
        }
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
        LogError::Stranded => error!(?topic, method, "the unarchived topic has no log"),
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

impl From<log::AppendError> for AppendError {
    fn from(error: log::AppendError) -> Self {
        match error {
            log::AppendError::Corrupt(corrupt) => Self::Corrupt(corrupt),
            log::AppendError::Storage(error) => Self::Log(error.into()),
            log::AppendError::Stopped(_) => Self::Log(LogError::Stopped),
        }
    }
}
