//! The indexer: folds every topic's log into the topic's index, one batch at
//! a time per topic, and trains the index's dictionaries. It has no network
//! and no async runtime.

use std::collections::BTreeMap;
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::clock::{Clock, Instant};
use taipe_core::index::{
    Heartbeat, IndexError, IndexWrite, Indexer, Indexes, Indexing, Parsers, Recovery, Skips, Step,
    Watch,
};
use taipe_core::log::{Lsn, ReadLimit, Sampling, TopicId};
use taipe_metrics::{MetricsWrite, TopicMetricsWrite, table, topic};
use tracing::{debug, info, warn};

use crate::fair::{Fair, nanos};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Most entries in one batch.
    #[serde(default = "default_batch_entries")]
    pub batch_entries: usize,
    /// Bytes of stored entries past which a batch ends.
    #[serde(default = "default_batch_bytes")]
    pub batch_bytes: u64,
    /// Time to wait when no topic has work, before looking again, such as
    /// `250ms`.
    #[serde(
        default = "default_poll",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub poll: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            batch_entries: default_batch_entries(),
            batch_bytes: default_batch_bytes(),
            poll: default_poll(),
        }
    }
}

fn default_batch_entries() -> usize {
    1000
}

fn default_batch_bytes() -> u64 {
    8 << 20
}

fn default_poll() -> Duration {
    Duration::from_millis(250)
}

/// What a beat names in a topic: what the indexer is about to do, which a
/// failure before its next beat is blamed on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Suspect {
    /// Parsing the entry at this LSN.
    Entry(Lsn),
    /// Training the topic's index at these trainable bytes.
    Training { trained: u64 },
}

/// What the indexer tells its watchdog, and what the watchdog decided.
pub trait Watchdog {
    /// Records what the indexer is about to do, or `None` when nothing.
    fn beat(&self, suspect: Option<(TopicId, Suspect)>);
    /// Returns the entries of `topic` not to parse.
    fn skips(&self, topic: TopicId) -> &Skips;
    /// Returns the trainable bytes of the training of `topic` not to run,
    /// unless it was cleared.
    fn training_skip(&self, topic: TopicId) -> Option<u64>;
    /// Clears the training skip of `topic`, once its index records it.
    fn clear_training_skip(&self, topic: TopicId);
    /// Records that the process serves.
    fn serving(&self);
}

/// A watchdog that listens to nothing and skips nothing.
pub struct Unwatched;

impl Watchdog for Unwatched {
    fn beat(&self, _: Option<(TopicId, Suspect)>) {}

    fn skips(&self, _: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        &NONE
    }

    fn training_skip(&self, _: TopicId) -> Option<u64> {
        None
    }

    fn clear_training_skip(&self, _: TopicId) {}

    fn serving(&self) {}
}

pub(crate) struct TopicBeat<'a> {
    pub(crate) topic: TopicId,
    pub(crate) watchdog: &'a dyn Watchdog,
}

impl Heartbeat for TopicBeat<'_> {
    fn beat(&self, parsing: Option<Lsn>) {
        self.watchdog
            .beat(parsing.map(|lsn| (self.topic, Suspect::Entry(lsn))));
    }
}

/// Folds every topic's log in `topics` into its index with `parsers`, and
/// trains the index's dictionaries, until `stop` returns true. Looks for
/// new and removed topics before every round, so a deleted topic's backlog
/// is not indexed to its end, and waits `config.poll` whenever no topic
/// has work. Records what it does into `metrics` and `topic_metrics`.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the indexer"
)]
pub fn run(
    config: &Config,
    topics: &mut dyn Indexes,
    parsers: Parsers,
    watchdog: &dyn Watchdog,
    stop: &dyn Fn() -> bool,
    clock: Box<dyn Clock>,
    metrics: &dyn MetricsWrite,
    topic_metrics: &dyn TopicMetricsWrite,
) {
    let indexer = Indexer::new(
        parsers,
        ReadLimit {
            entries: config.batch_entries,
            bytes: config.batch_bytes,
        },
    );
    let mut scheduler = Scheduler::new(indexer, clock, config.poll, metrics, topic_metrics);
    watchdog.serving();
    while !stop() {
        scheduler.discover(topics).report();
        let round = scheduler.round(topics, watchdog);
        let idle = !round.worked;
        round.report();
        if idle {
            watchdog.beat(None);
            thread::sleep(config.poll);
        }
    }
}

/// Gives the topics with work their turns, as `docs/spec/processes.md`, "The
/// indexer", states.
pub struct Scheduler<'m> {
    indexer: Indexer,
    states: BTreeMap<TopicId, State>,
    fair: Fair<TopicId, ()>,
    clock: Box<dyn Clock>,
    metrics: &'m dyn MetricsWrite,
    topic_metrics: &'m dyn TopicMetricsWrite,
    /// The least time between two readings of every topic's log end.
    poll: Duration,
    /// When every topic's log end was last read.
    polled: Option<Instant>,
}

#[derive(Default)]
struct State {
    recovered: bool,
    caught_up: bool,
    due: bool,
    failed_at: Option<u64>,
    /// The topic's index position, as the indexer last learned it; `None`
    /// until it reads it, and again once a recovery of it fails.
    position: Option<Lsn>,
    /// The LSN the topic's log ends at, as the indexer last read it, raised
    /// by each batch indexed past it.
    end: Option<Lsn>,
    /// The LSN the last step diverged at, until the next recovery that
    /// succeeds, or until another log takes the place of the topic's.
    diverged: Option<Lsn>,
}

/// What one pass over the topics did.
#[derive(Debug, Default)]
pub struct Round {
    /// Whether any topic had work.
    pub worked: bool,
    /// The failures, by topic if they had one; each failed topic is
    /// recovered again on its next turn.
    pub failed: Vec<(Option<TopicId>, IndexError)>,
    /// The topics whose index was removed because their log is gone.
    pub removed: Vec<TopicId>,
}

impl Round {
    fn report(&self) {
        for topic in &self.removed {
            info!(%topic, "removed the index, whose log is gone");
        }
        for (topic, error) in &self.failed {
            if let Some(topic) = topic {
                warn!(%topic, %error, "indexing failed");
            } else {
                warn!(%error, "listing topics failed");
            }
        }
    }
}

impl<'m> Scheduler<'m> {
    const LAG: Duration = Duration::from_millis(250);

    /// Returns a scheduler that tells the time by `clock`, records what it
    /// does into `metrics` and `topic_metrics`, and reads every topic's log
    /// end at the start of a round once `poll` has passed since it last did.
    pub fn new(
        indexer: Indexer,
        clock: Box<dyn Clock>,
        poll: Duration,
        metrics: &'m dyn MetricsWrite,
        topic_metrics: &'m dyn TopicMetricsWrite,
    ) -> Self {
        Self {
            indexer,
            states: BTreeMap::new(),
            fair: Fair::new(nanos(Self::LAG)),
            clock,
            metrics,
            topic_metrics,
            poll,
            polled: None,
        }
    }

    /// Adds the topics whose log appeared since the last call, and drops
    /// those whose log is gone, removing their index: an index can always
    /// be rebuilt, so its log alone decides whether it stays. Opens each
    /// topic it adds, creating its index if it has none, to read its index
    /// position and log end.
    pub fn discover(&mut self, topics: &mut dyn Indexes) -> Round {
        let mut round = Round::default();
        let found = match topics.topics() {
            Ok(found) => found,
            Err(error) => {
                round.failed.push((None, error.into()));
                return round;
            }
        };
        let fair = &mut self.fair;
        self.states.retain(|&topic, _| {
            let kept = found.contains(&topic);
            if !kept && fair.is_queued(topic) {
                fair.leave(topic);
            }
            kept
        });
        for &topic in &found {
            self.states
                .entry(topic)
                .or_insert_with(|| State::found(topic, topics));
        }
        let indexed = match topics.indexed() {
            Ok(indexed) => indexed,
            Err(error) => {
                round.failed.push((None, error.into()));
                return round;
            }
        };
        for topic in indexed.into_iter().filter(|topic| !found.contains(topic)) {
            match topics.remove(topic) {
                Ok(()) => round.removed.push(topic),
                Err(error) => round.failed.push((Some(topic), error.into())),
            }
        }
        round
    }

    /// Reads every topic's log end if `poll` has passed since it last did,
    /// queues the topics that have work, then runs as many turns as they
    /// number, each a batch or a training, for the topic that has used the
    /// least indexer time.
    pub fn round(&mut self, topics: &mut dyn Indexes, watchdog: &dyn Watchdog) -> Round {
        let mut round = Round::default();
        self.poll(topics);
        for (&topic, state) in &mut self.states {
            if self.fair.is_queued(topic) {
                continue;
            }
            match state.has_work(topic, topics) {
                Ok(true) => {
                    self.fair.enter(topic, || ());
                }
                Ok(false) => {}
                Err(error) => {
                    state.recovered = false;
                    round.failed.push((Some(topic), error));
                }
            }
        }
        let began = self.clock.now();
        for _ in 0..self.fair.ready() {
            if self.clock.now().saturating_duration_since(began) >= Self::LAG {
                break;
            }
            let Some(topic) = self.fair.first() else {
                break;
            };
            let Some(state) = self.states.get_mut(&topic) else {
                self.fair.leave(topic);
                continue;
            };
            self.fair.start(topic, 0);
            let started = self.clock.now();
            let turned = turn(
                &self.indexer,
                topic,
                state,
                topics,
                watchdog,
                &*self.clock,
                self.metrics,
                self.topic_metrics,
            );
            let cost = self.clock.now().saturating_duration_since(started);
            self.fair.settle(topic, 0, nanos(cost));
            match turned {
                Ok(true) => {
                    round.worked = true;
                    self.fair.enter(topic, || ());
                }
                Ok(false) => {}
                Err(error) => {
                    state.recovered = false;
                    round.failed.push((Some(topic), error));
                }
            }
        }
        self.record_lag();
        round
    }

    /// Reads every topic's log end unless it did less than `poll` ago; then
    /// sets the lag gauges. A topic whose log cannot be read keeps the end
    /// it last read; its turns read the same log and report the failure.
    fn poll(&mut self, topics: &mut dyn Indexes) {
        let now = self.clock.now();
        if self
            .polled
            .is_some_and(|polled| now.saturating_duration_since(polled) < self.poll)
        {
            return;
        }
        self.polled = Some(now);
        for (&topic, state) in &mut self.states {
            if let Ok(end) = topics.end(topic) {
                state.end = Some(end);
            }
        }
        self.record_lag();
    }

    /// Sets the lag gauges from each topic's lag.
    fn record_lag(&self) {
        let behind = self.states.values().map(State::lag);
        let topics = behind.clone().filter(|&behind| behind > 0).count();
        self.metrics.set(table::INDEX_TOPICS_BEHIND, topics as u64);
        self.metrics
            .set(table::INDEX_ENTRIES_BEHIND, behind.clone().sum());
        self.metrics.set(
            table::INDEX_LARGEST_TOPIC_ENTRIES_BEHIND,
            behind.max().unwrap_or(0),
        );
        topic::INDEX_TOPIC_ENTRIES_BEHIND.set_snapshot(
            self.topic_metrics,
            self.states
                .iter()
                .map(|(&topic, state)| (topic.0, state.lag())),
        );
    }
}

impl State {
    /// Returns the state of `topic` as the indexer finds it: its index
    /// position and log end read through `topics.open`, or, if that fails,
    /// its log end alone. Opening it before its first turn is safe because
    /// that turn recovers it whatever the opening found.
    fn found(topic: TopicId, topics: &mut dyn Indexes) -> Self {
        match topics.open(topic) {
            Ok(Indexing { log, index, .. }) => Self {
                position: index.position().ok().map(|position| position.lsn),
                end: log.end().ok().map(|end| end.lsn),
                ..Self::default()
            },
            Err(_) => Self {
                end: topics.end(topic).ok(),
                ..Self::default()
            },
        }
    }

    /// Returns the entries of the topic's log past its index position, an
    /// unknown position counting as 0 and an unknown end as no entries.
    fn lag(&self) -> u64 {
        let position = self.position.map_or(0, |position| position.0);
        self.end.map_or(0, |end| end.0.saturating_sub(position))
    }

    /// Sets the position to `lsn`, which a turn indexed, and raises the end
    /// to it if it is past it.
    fn indexed_to(&mut self, lsn: Lsn) {
        self.position = Some(lsn);
        self.end = self.end.max(Some(lsn));
    }

    fn has_work(&self, topic: TopicId, topics: &mut dyn Indexes) -> Result<bool, IndexError> {
        Ok(!self.caught_up || !self.recovered || topics.grown(topic)?)
    }

    fn due_at(&self, topic: TopicId, index: &dyn IndexWrite) -> Option<u64> {
        Indexer::due(index, self.failed_at)
            .inspect_err(|error| warn!(%topic, %error, "training a dictionary failed"))
            .ok()
            .flatten()
            .map(|trainable| trainable.bytes)
    }

    fn train(
        &mut self,
        topic: TopicId,
        due_at: u64,
        index: &mut dyn IndexWrite,
        watchdog: &dyn Watchdog,
        clock: &dyn Clock,
        metrics: &dyn MetricsWrite,
    ) {
        watchdog.beat(Some((topic, Suspect::Training { trained: due_at })));
        let started = clock.now();
        let trained = index.train(Sampling::BUDGET);
        let took = clock.now().saturating_duration_since(started);
        metrics.time(table::INDEX_TRAINING_DURATION, took);
        watchdog.beat(None);
        match trained {
            Ok(Some(dictionary)) => {
                metrics.add(table::INDEX_TRAININGS, 1);
                info!(
                    %topic,
                    trained = dictionary.trained,
                    docs = dictionary.items,
                    sample = dictionary.sample,
                    size = dictionary.size,
                    ?took,
                    "trained a dictionary"
                );
            }
            Ok(None) => {}
            Err(error) => {
                warn!(%topic, %error, "training a dictionary failed");
                self.failed_at = Some(due_at);
            }
        }
    }

    fn record_training_skip(
        &mut self,
        topic: TopicId,
        index: &mut dyn IndexWrite,
        watchdog: &dyn Watchdog,
    ) {
        let Some(trained) = watchdog.training_skip(topic) else {
            return;
        };
        match index.skip_training(trained) {
            Ok(()) => watchdog.clear_training_skip(topic),
            Err(error) => {
                warn!(%topic, %error, "recording a training's skip failed");
                self.failed_at = self.failed_at.max(Some(trained));
            }
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "each is a part of one topic's turn"
)]
fn turn(
    indexer: &Indexer,
    topic: TopicId,
    state: &mut State,
    topics: &mut dyn Indexes,
    watchdog: &dyn Watchdog,
    clock: &dyn Clock,
    metrics: &dyn MetricsWrite,
    topic_metrics: &dyn TopicMetricsWrite,
) -> Result<bool, IndexError> {
    let Indexing {
        log,
        index,
        replaced,
    } = topics.open(topic)?;
    if replaced {
        state.failed_at = None;
        state.diverged = None;
    }
    let mut damaged = None;
    if !state.recovered || replaced {
        watchdog.beat(None);
        state.record_training_skip(topic, index, watchdog);
        let recovery = indexer
            .recover(log, index)
            .inspect_err(|_| state.position = None)?;
        state.position = Some(match recovery {
            Recovery::Reset => Lsn(0),
            Recovery::Resumed(lsn) | Recovery::Rewound { to: lsn, .. } => lsn,
        });
        if let (Recovery::Resumed(_), Some(at)) = (recovery, state.diverged.take()) {
            damaged = Some(at);
        }
        if !matches!(recovery, Recovery::Resumed(_)) {
            state.failed_at = None;
        }
        state.recovered = true;
        state.due = true;
    }
    if state.due {
        state.due = false;
        if let Some(due_at) = state.due_at(topic, index) {
            state.train(topic, due_at, index, watchdog, clock, metrics);
            return Ok(true);
        }
    }
    if let Some(at) = damaged {
        return Err(IndexError::Damaged(at));
    }
    let heartbeat = TopicBeat { topic, watchdog };
    let watch = Watch {
        heartbeat: &heartbeat,
        skips: watchdog.skips(topic),
    };
    let started = clock.now();
    match indexer.step(log, index, watch) {
        Ok(Step::Indexed(batch)) => {
            let took = clock.now().saturating_duration_since(started);
            metrics.time(table::INDEX_BATCH_DURATION, took);
            topic_metrics.time(topic.0, topic::INDEX_TOPIC_BATCH_DURATION, took);
            metrics.add(table::INDEX_ENTRIES, batch.entries);
            topic_metrics.add(topic.0, topic::INDEX_TOPIC_ENTRIES, batch.entries);
            metrics.add(table::INDEX_LINE_BYTES, batch.line_bytes);
            metrics.add(table::INDEX_DOCS, batch.docs);
            metrics.add(table::INDEX_DOC_TEXT_BYTES, batch.doc_text_bytes);
            metrics.add(table::INDEX_UNRECOGNISED_ENTRIES, batch.unrecognised);
            debug!(%topic, lsn = batch.lsn.0, "indexed");
            state.indexed_to(batch.lsn);
            state.caught_up = false;
            state.due = state.due_at(topic, index).is_some();
            Ok(true)
        }
        Ok(Step::CaughtUp(lsn)) => {
            if !state.caught_up {
                debug!(%topic, lsn = lsn.0, "caught up");
            }
            state.indexed_to(lsn);
            state.caught_up = true;
            Ok(false)
        }
        Err(IndexError::Diverged(lsn)) => {
            info!(
                %topic,
                lsn = lsn.0,
                "the log no longer extends the index; recovering"
            );
            state.diverged = Some(lsn);
            state.recovered = false;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}
