use std::collections::HashMap;
use std::time::Duration;
use taipe_core::clock::Instant;

use serde::Deserialize;
use taipe_core::Beat;
use taipe_core::clock::Clock;
use taipe_core::index::Timestamp;
use taipe_core::log::{
    self, Appended, Corrupt, End, LogWrite, Logs, StorageError, StreamId, TopicId, Trainable,
    Trained, section::Section,
};
use taipe_core::registry::{
    Operation, OperationId, Registry, RegistryRead, RestoreRecord, Topic, TopicState,
};
use taipe_ipc::{Handler, IncarnationId, Reply, Sent, Server, Share, Stream, Tick};
use taipe_metrics::{MetricsWrite, TopicMetricsWrite, table, topic};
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
use crate::heartbeat::{Beating, ProcessHeartbeat};

#[derive(Debug)]
pub struct Config {
    /// Redacts every line before it is stored.
    pub rules: Vec<Rule>,
    /// Time between checks of the topic registry for topics created or
    /// deleted.
    pub sync: Duration,
    pub backup_share: BackupShare,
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
/// registry, and stores what the backup server's calls hand it.
pub struct Worker<'a> {
    topics: Topics<'a>,
    rules: RedactionRules,
    /// The trainable bytes at each topic's latest failed training, so that
    /// neither the front nor the backup server has it retried before it is
    /// due.
    failed_trainings: HashMap<TopicId, u64>,
    every: Duration,
    synced: Option<Instant>,
    /// The section the backup server's calls store into.
    open: Option<Open>,
    /// Where each section of a restore that this worker stored to its end
    /// ended, which finishing the restore checks each live topic's log
    /// against.
    restored: HashMap<(OperationId, TopicId), End>,
    /// The section whose log the backup server's calls last moved into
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

/// A section of an operation that the backup server's calls store into.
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
    /// only by the call that opens its section.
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
    /// Whether the sync read the registry.
    pub read: bool,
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

impl<'a> Worker<'a> {
    const MAX_SAMPLE: u64 = 8 << 20;

    /// # Errors
    ///
    /// Returns [`RuleError`] if a redaction rule is refused.
    pub fn new(
        logs: &'a mut dyn Logs,
        registry: &'a mut dyn RegistryRead,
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
            rules: RedactionRules::new(config.rules)?,
            failed_trainings: HashMap::new(),
            every: config.sync,
            backup_share: config.backup_share,
            synced: None,
            open: None,
            restored: HashMap::new(),
            moved: None,
        })
    }

    /// Does what the worker does between requests, at `now`: syncs if due,
    /// beating `beat` at each topic and reporting what the sync did. Returns
    /// whether a sync read the registry.
    pub fn tick(&mut self, now: Instant, beat: &dyn Beat) -> bool {
        self.sync_at(now, beat).is_some_and(|synced| {
            synced.report();
            synced.read
        })
    }

    /// Returns how soon after `now` the worker's next sync is due.
    #[must_use]
    pub fn next_tick(&self, now: Instant) -> Duration {
        self.synced.map_or(Duration::ZERO, |synced| {
            (synced + self.every).saturating_duration_since(now)
        })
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
    /// [`next_tick`](Self::next_tick) comes due, measuring with `clock` and
    /// recording into `metrics` and `topic_metrics`. Returns which channel's
    /// peer closed it, which ends serving.
    ///
    /// # Errors
    ///
    /// Returns, with the channel it failed on, the error [`Server::channel`]
    /// fails with if our channel hello exceeds `max_frame`, and the one
    /// [`Server::serve`] fails with.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part its process hands the worker"
    )]
    pub fn serve(
        &mut self,
        channels: Channels<'_>,
        keys: &WorkerKeys,
        line_ceiling: u64,
        incarnation: IncarnationId,
        max_frame: usize,
        clock: &dyn Clock,
        metrics: &dyn MetricsWrite,
        topic_metrics: &dyn TopicMetricsWrite,
        heartbeat: &dyn ProcessHeartbeat,
        every: Duration,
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
            .serve(
                &mut self
                    .serving(keys, line_ceiling, clock, metrics, topic_metrics)
                    .beating(heartbeat, every),
            )
            .map(|ended| peer(ended.channel))
            .map_err(|failed| ServeError::new(failed.channel.map(peer), *failed.error))
    }

    /// Returns the worker as it serves its front, and the backup server's
    /// calls outside restore mode: it runs a request the front forwards only
    /// once it checked it with `keys`, as a request its client sent and its
    /// ACL server vouched for, and its lines against `line_ceiling`, telling
    /// the time by `clock` and recording each append it commits into
    /// `metrics` and `topic_metrics`.
    pub fn serving<'w>(
        &'w mut self,
        keys: &'w WorkerKeys,
        line_ceiling: u64,
        clock: &'w dyn Clock,
        metrics: &'w dyn MetricsWrite,
        topic_metrics: &'w dyn TopicMetricsWrite,
    ) -> Serving<'w, 'a> {
        Serving {
            worker: self,
            keys,
            line_ceiling,
            clock,
            metrics,
            topic_metrics,
            beating: WorkerBeat::default(),
        }
    }

    /// Returns the worker as it serves the backup server in restore mode,
    /// into which it puts the worker as [`restoring`](Self::restoring)
    /// does, and where it finishes a restore by removing `marker`, telling
    /// the time by `clock`.
    pub fn serving_restore<'w>(
        &'w mut self,
        marker: &'w mut dyn RestoreMarker,
        clock: &'w dyn Clock,
    ) -> Restoring<'w, 'a> {
        self.topics.restoring = true;
        Restoring {
            worker: self,
            marker,
            clock,
            beating: WorkerBeat::default(),
        }
    }

    /// Reads the registry again and, if it changed or the last sync failed,
    /// creates the logs of the topics it lists and removes those of the
    /// topics it marks deleted. Removing is asked of every deleted topic,
    /// listed or not, so that a removal cut short is finished. A log is never
    /// removed for a topic the registry lacks: a missing or rolled-back
    /// registry would otherwise remove every log.
    /// Beats `beat` at each topic.
    pub fn sync(&mut self, beat: &dyn Beat) -> Synced {
        self.topics.sync(beat)
    }

    /// Syncs as [`sync`](Self::sync) does if `config.sync` has passed since
    /// the last sync it ran, or it has run none, taking `now` as the time.
    pub fn sync_at(&mut self, now: Instant, beat: &dyn Beat) -> Option<Synced> {
        if self
            .synced
            .is_some_and(|synced| now.saturating_duration_since(synced) < self.every)
        {
            return None;
        }
        self.synced = Some(now);
        Some(self.sync(beat))
    }
}

impl Topics<'_> {
    fn sync(&mut self, beat: &dyn Beat) -> Synced {
        let mut synced = Synced::default();
        match self.refresh() {
            Ok(()) => synced.read = true,
            Err(error) => synced.failed.push((None, error)),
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
            beat.beat();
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
        self.sync_stops(&mut synced, beat);
        match self.logs.staged_topics() {
            Ok(staged) => {
                for topic in staged {
                    beat.beat();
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
    fn sync_stops(&mut self, synced: &mut Synced, beat: &dyn Beat) {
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
                    beat.beat();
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
            info!(%topic, "created the log");
        }
        for topic in &self.stopped {
            info!(%topic, "stopped the log for an archiving");
        }
        for topic in &self.resumed {
            info!(
                %topic,
                "resumed the log of a topic no longer being archived"
            );
        }
        for topic in &self.removed {
            info!(%topic, "removed the log of a deleted topic");
        }
        for topic in &self.removed_archived {
            info!(%topic, "removed the log of an archived topic");
        }
        for (topic, end) in &self.ended_elsewhere {
            warn!(
                %topic,
                lsn = end.lsn.0,
                "the log of an archived topic ends elsewhere than the registry recorded"
            );
        }
        for topic in &self.removed_staged {
            info!(%topic, "removed the staged log of no unarchiving");
        }
        for topic in &self.orphans {
            warn!(%topic, "the log belongs to no topic in the registry");
        }
        for topic in &self.stranded {
            error!(%topic, "the unarchived topic has no log");
        }
        for (topic, error) in &self.failed {
            if let Some(topic) = topic {
                warn!(%topic, %error, "syncing the log failed");
            } else {
                warn!(%error, "syncing with the registry failed");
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
    clock: &'w dyn Clock,
    metrics: &'w dyn MetricsWrite,
    topic_metrics: &'w dyn TopicMetricsWrite,
    beating: WorkerBeat<'w>,
}

impl<'w> Serving<'w, '_> {
    /// Beats `heartbeat` at least `every` while the worker waits, and at
    /// each topic of a sync; it serves once a sync read the registry.
    #[must_use]
    pub fn beating(self, heartbeat: &'w dyn ProcessHeartbeat, every: Duration) -> Self {
        Self {
            beating: WorkerBeat {
                beating: Some(Beating::new(heartbeat, every)),
                served: false,
            },
            ..self
        }
    }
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
        self.worker
            .store(request, Timestamp(self.clock.wall().as_millisecond()))
    }

    // Outside restore mode the starter has seen to it that no restore's
    // marker is there: the restore was finished.
    fn finish(&mut self, _: Finish) -> Result<(), BackupError> {
        Ok(())
    }

    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError> {
        self.worker.train_stored(request, self.clock)
    }
}

impl Tick for Serving<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        self.beating.tick(self.worker, now)
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        Some(self.beating.next_tick(self.worker, now))
    }
}

/// How a serving worker beats its heartbeat, if it has one: at each tick,
/// within a sync and while it waits, serving once a sync read the registry.
#[derive(Default)]
struct WorkerBeat<'w> {
    beating: Option<Beating<'w>>,
    served: bool,
}

impl WorkerBeat<'_> {
    fn beat(&self) -> &dyn Beat {
        match &self.beating {
            Some(beating) => beating,
            None => &(),
        }
    }

    fn tick(&mut self, worker: &mut Worker<'_>, now: Instant) -> Result<(), taipe_ipc::Error> {
        let read = worker.tick(now, self.beat());
        let Some(beating) = &mut self.beating else {
            return Ok(());
        };
        if read && !self.served {
            self.served = true;
            beating.serve();
        }
        beating.tick(now)
    }

    fn next_tick(&self, worker: &Worker<'_>, now: Instant) -> Duration {
        let synced = worker.next_tick(now);
        self.beating
            .as_ref()
            .and_then(|beating| beating.next_tick(now))
            .map_or(synced, |beat| beat.min(synced))
    }
}

/// A worker serving the backup server in restore mode, as
/// [`Worker::serving_restore`] returns it.
pub struct Restoring<'w, 'a> {
    worker: &'w mut Worker<'a>,
    marker: &'w mut dyn RestoreMarker,
    clock: &'w dyn Clock,
    beating: WorkerBeat<'w>,
}

impl<'w> Restoring<'w, '_> {
    /// Beats `heartbeat` as [`Serving::beating`] does, and at each topic a
    /// restore's end checkpoints.
    #[must_use]
    pub fn beating(self, heartbeat: &'w dyn ProcessHeartbeat, every: Duration) -> Self {
        Self {
            beating: WorkerBeat {
                beating: Some(Beating::new(heartbeat, every)),
                served: false,
            },
            ..self
        }
    }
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
        self.worker
            .store(request, Timestamp(self.clock.wall().as_millisecond()))
    }

    fn finish(&mut self, request: Finish) -> Result<(), BackupError> {
        self.worker
            .finish_restore(request, self.marker, self.beating.beat())
    }

    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError> {
        self.worker.train_stored(request, self.clock)
    }
}

impl Tick for Restoring<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        self.beating.tick(self.worker, now)
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        Some(self.beating.next_tick(self.worker, now))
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
        let path = wire::open_head(self.keys, &forwarded, self.clock.now().as_nanos())
            .map_err(|error| Unchecked::of(&error, Method::Head))?;
        let authorized = forwarded.voucher.authorized;
        let stream = StreamId::new(authorized.identity, path);
        let head = self.worker.head(authorized.topic, &stream);
        Ok(self.answered(&authorized, &head.map(Answer::Head)))
    }

    fn append(&mut self, Append { forwarded }: Append) -> Result<Stored, Unchecked> {
        let (path, append) = wire::open_append(
            self.keys,
            &forwarded,
            self.clock.now().as_nanos(),
            self.line_ceiling,
        )
        .map_err(|error| Unchecked::of(&error, Method::Append))?;
        let authorized = forwarded.voucher.authorized;
        let stream = StreamId::new(authorized.identity, path);
        let at = Timestamp(self.clock.wall().as_millisecond());
        let appended = self.worker.append(
            authorized.topic,
            &stream,
            append,
            at,
            self.clock,
            self.metrics,
            self.topic_metrics,
        );
        let (answer, trainable) = match appended {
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
        self.worker.train(request, self.clock)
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

    /// Appends `append` to `stream` in the log of `topic` at `at`, and
    /// returns its outcome with the log's trainable bytes after it, `None` if
    /// they cannot be read. Records into `metrics` and `topic_metrics` an
    /// append the log commits, timed by `clock`.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is an input the append records or checks against"
    )]
    fn append(
        &mut self,
        topic: TopicId,
        stream: &StreamId,
        append: log::Append,
        at: Timestamp,
        clock: &dyn Clock,
        metrics: &dyn MetricsWrite,
        topic_metrics: &dyn TopicMetricsWrite,
    ) -> Result<(Appended, Option<Trainable>), AppendError> {
        let stored = self
            .topics
            .log(topic)
            .map_err(AppendError::Log)
            .and_then(|log| {
                let started = clock.now();
                let (appended, added) = log.append(stream, append, &self.rules, at)?;
                if let Appended::Committed(_) = appended {
                    let took = clock.now().saturating_duration_since(started);
                    metrics.time(table::INGEST_COMMIT_DURATION, took);
                    metrics.add(table::INGEST_APPENDS, 1);
                    metrics.add(table::INGEST_ENTRIES, added.entries);
                    metrics.add(table::INGEST_LINE_BYTES, added.line_bytes);
                    metrics.add(table::INGEST_STORED_BYTES, added.stored_bytes);
                    topic_metrics.time(topic.0, topic::INGEST_TOPIC_COMMIT_DURATION, took);
                    topic_metrics.add(topic.0, topic::INGEST_TOPIC_APPENDS, 1);
                    topic_metrics.add(topic.0, topic::INGEST_TOPIC_ENTRIES, added.entries);
                    topic_metrics.add(topic.0, topic::INGEST_TOPIC_LINE_BYTES, added.line_bytes);
                    topic_metrics.add(
                        topic.0,
                        topic::INGEST_TOPIC_STORED_BYTES,
                        added.stored_bytes,
                    );
                }
                let trainable = log
                    .trainable()
                    .inspect_err(
                        |error| warn!(%topic, %error, "reading the trainable bytes failed"),
                    )
                    .ok();
                Ok((appended, trainable))
            });
        match &stored {
            Ok((Appended::Conflict(head), _)) => {
                debug!(
                    %topic,
                    generation = head.generation,
                    end = head.end,
                    seq = head.seq,
                    "append conflicts with the head"
                );
            }
            Ok(_) => {}
            Err(AppendError::Log(error)) => report_refusal(topic, "append", error),
            Err(error) => debug!(%topic, %error, "append refused"),
        }
        stored
    }

    fn train(&mut self, train: Train, clock: &dyn Clock) -> Result<Option<Trained>, TrainError> {
        let log = self.topics.log(train.topic);
        Self::train_log(&mut self.failed_trainings, log, train, clock)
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
        clock: &dyn Clock,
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
            debug!(
                %topic,
                bytes = trainable.bytes,
                trained = trainable.trained,
                "training asked before the log is due"
            );
            return Err(TrainError::NotDue);
        }
        let started = clock.now();
        let outcome = log.train(trained, sample.min(Self::MAX_SAMPLE));
        match &outcome {
            Ok(Some(dictionary)) => info!(
                %topic,
                trained = dictionary.trained,
                entries = dictionary.items,
                sample = dictionary.sample,
                size = dictionary.size,
                took = ?clock.now().saturating_duration_since(started),
                "trained a dictionary"
            ),
            Ok(None) => debug!(%topic, trained, "training asked on stale numbers"),
            Err(error) => {
                warn!(%topic, %error, "training a dictionary failed");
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
    /// Stores the entries of the backup server's call at `at` in the log of
    /// the section it opens or continues: the topic's log in a restore, its
    /// staged log in an unarchiving.
    fn store(&mut self, store: Store, at: Timestamp) -> Result<backup::Stored, BackupError> {
        let operation = store.operation;
        let topic = store
            .opens
            .or(self.open.map(|open| open.section))
            .map(|section| section.topic);
        let stored = self.store_section(store, at);
        if let Err(error) = &stored {
            self.open = None;
            let topic = topic.map(tracing::field::display);
            match error {
                BackupError::Refused(reason) => {
                    warn!(topic, %operation, reason, "refused a store");
                }
                BackupError::Storage(_) => error!(topic, %operation, %error, "storing failed"),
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
        at: Timestamp,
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
            log.restore(after, entries, at)?;
        }
        let trainable = log
            .trainable()
            .inspect_err(|error| warn!(%topic, %error, "reading the trainable bytes failed"))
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
                info!(%topic, "moved the unarchived log into place");
                Ended::InPlace
            }
            Operation::Unarchiving { end: archived, .. } => {
                self.topics.logs.remove_staged(topic)?;
                return Err(BackupError::Refused(format!(
                    "the section of topic {topic} ends at LSN {}, not at the end it names, LSN {}, \
                     and the topic was archived at, LSN {}",
                    end.lsn.0, open.section.end.lsn.0, archived.lsn.0
                )));
            }
            _ if end == open.section.end => {
                self.restored.insert((operation, topic), end);
                Ended::Restored
            }
            _ => {
                return Err(BackupError::Refused(format!(
                    "the section of topic {topic} ends at LSN {}, not at the end it names, LSN {}",
                    end.lsn.0, open.section.end.lsn.0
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
        beat: &dyn Beat,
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
            beat.beat();
            let Some(&end) = self.restored.get(&(operation, topic)) else {
                return Err(BackupError::Refused(format!(
                    "topic {topic} has no section stored to its end"
                )));
            };
            let log = match self.topics.logs.log(topic)? {
                Some(log) if log.end()? == end => log,
                _ => {
                    return Err(BackupError::Refused(format!(
                        "the log of topic {topic} does not end where its section did"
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
    fn train_stored(
        &mut self,
        train: Train,
        clock: &dyn Clock,
    ) -> Result<Option<Trained>, TrainError> {
        let log = self.topics.log_to_train(train.topic, self.open, self.moved);
        Self::train_log(&mut self.failed_trainings, log, train, clock)
    }
}

impl Topics<'_> {
    /// Returns the log of `topic` the backup server may train, one that its
    /// calls of the operation in progress stored into: in an unarchiving of
    /// `topic`, the staged log of `open`, its section open, or else the log
    /// of `moved`, the section it moved into place; in a restore, in restore
    /// mode, the log of a live topic.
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
        LogError::Storage(_) => error!(%topic, method, %error, "request failed"),
        LogError::Stranded => error!(%topic, method, "the unarchived topic has no log"),
        LogError::UnknownTopic | LogError::Stopped => {
            debug!(%topic, method, %error, "request refused");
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
