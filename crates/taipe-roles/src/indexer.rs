//! The indexer: folds every topic's log into the topic's index, one batch at
//! a time per topic. It has no network and no async runtime.

use std::collections::BTreeMap;
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::clock::Clock;
use taipe_core::index::{
    Heartbeat, IndexError, IndexWrite, Indexer, Indexes, Indexing, Parsers, Recovery, Skips, Step,
    Watch,
};
use taipe_core::log::{Lsn, ReadLimit, Sampling, TopicId};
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

/// What the indexer tells its watchdog, and what the watchdog decided.
pub trait Watchdog {
    /// Records the entry about to be parsed, or `None` when none is.
    fn beat(&self, parsing: Option<(TopicId, Lsn)>);
    /// Returns the entries of `topic` not to parse.
    fn skips(&self, topic: TopicId) -> &Skips;
}

/// A watchdog that listens to nothing and skips nothing.
pub struct Unwatched;

impl Watchdog for Unwatched {
    fn beat(&self, _: Option<(TopicId, Lsn)>) {}

    fn skips(&self, _: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        &NONE
    }
}

pub(crate) struct TopicBeat<'a> {
    pub(crate) topic: TopicId,
    pub(crate) watchdog: &'a dyn Watchdog,
}

impl Heartbeat for TopicBeat<'_> {
    fn beat(&self, parsing: Option<Lsn>) {
        self.watchdog.beat(parsing.map(|lsn| (self.topic, lsn)));
    }
}

/// Folds every topic's log in `topics` into its index with `parsers`, until
/// `stop` returns true. Looks for new and removed topics before every round,
/// so a deleted topic's backlog is not indexed to its end, and waits
/// `config.poll` whenever no topic has work.
pub fn run(
    config: &Config,
    topics: &mut dyn Indexes,
    parsers: Parsers,
    watchdog: &dyn Watchdog,
    stop: &dyn Fn() -> bool,
    clock: Box<dyn Clock>,
) {
    let indexer = Indexer::new(
        parsers,
        ReadLimit {
            entries: config.batch_entries,
            bytes: config.batch_bytes,
        },
    );
    let mut scheduler = Scheduler::new(indexer, clock);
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

/// Shares the indexer's time fairly between the topics with work, charging
/// each topic the wall time of its turns, each a batch or a training, so
/// that a backfill on one topic does not starve the others, and a topic of
/// large batches or trainings gets fewer turns than one of small batches.
pub struct Scheduler {
    indexer: Indexer,
    states: BTreeMap<TopicId, State>,
    fair: Fair<TopicId, ()>,
    clock: Box<dyn Clock>,
}

#[derive(Default)]
struct State {
    recovered: bool,
    caught_up: bool,
    due: bool,
    failed_at: Option<u64>,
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
            info!(?topic, "removed the index, whose log is gone");
        }
        for (topic, error) in &self.failed {
            if let Some(topic) = topic {
                warn!(?topic, %error, "indexing failed");
            } else {
                warn!(%error, "listing topics failed");
            }
        }
    }
}

impl Scheduler {
    const LAG: Duration = Duration::from_millis(250);

    pub fn new(indexer: Indexer, clock: Box<dyn Clock>) -> Self {
        Self {
            indexer,
            states: BTreeMap::new(),
            fair: Fair::new(nanos(Self::LAG)),
            clock,
        }
    }

    /// Adds the topics whose log appeared since the last call, and drops
    /// those whose log is gone, removing their index: an index can always
    /// be rebuilt, so its log alone decides whether it stays.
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
            self.states.entry(topic).or_default();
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

    /// Queues the topics that have work, then runs as many batches as they
    /// number, each for the topic that has used the least indexer time.
    pub fn round(&mut self, topics: &mut dyn Indexes, watchdog: &dyn Watchdog) -> Round {
        let mut round = Round::default();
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
            let turned = turn(&self.indexer, topic, state, topics, watchdog);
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
        round
    }
}

impl State {
    fn has_work(&self, topic: TopicId, topics: &mut dyn Indexes) -> Result<bool, IndexError> {
        Ok(!self.caught_up || !self.recovered || topics.grown(topic)?)
    }

    fn due_at(&self, topic: TopicId, index: &dyn IndexWrite) -> Option<u64> {
        Indexer::due(index, self.failed_at)
            .inspect_err(|error| warn!(?topic, %error, "training a dictionary failed"))
            .ok()
            .flatten()
            .map(|trainable| trainable.bytes)
    }

    /// Trains `index`, due at trainable `bytes`, recording them if it fails.
    fn train(
        &mut self,
        topic: TopicId,
        bytes: u64,
        index: &mut dyn IndexWrite,
        watchdog: &dyn Watchdog,
    ) {
        watchdog.beat(None);
        match index.train(Sampling::BUDGET) {
            Ok(Some(dictionary)) => info!(
                ?topic,
                trained = dictionary.trained,
                docs = dictionary.items,
                sample = dictionary.sample,
                size = dictionary.size,
                "trained a dictionary"
            ),
            Ok(None) => {}
            Err(error) => {
                warn!(?topic, %error, "training a dictionary failed");
                self.failed_at = Some(bytes);
            }
        }
    }
}

fn turn(
    indexer: &Indexer,
    topic: TopicId,
    state: &mut State,
    topics: &mut dyn Indexes,
    watchdog: &dyn Watchdog,
) -> Result<bool, IndexError> {
    let Indexing {
        log,
        index,
        replaced,
    } = topics.open(topic)?;
    if replaced {
        state.failed_at = None;
    }
    if !state.recovered || replaced {
        watchdog.beat(None);
        if !matches!(indexer.recover(log, index)?, Recovery::Resumed(_)) {
            state.failed_at = None;
        }
        state.recovered = true;
        state.due = true;
    }
    if state.due {
        state.due = false;
        if let Some(bytes) = state.due_at(topic, index) {
            state.train(topic, bytes, index, watchdog);
            return Ok(true);
        }
    }
    let heartbeat = TopicBeat { topic, watchdog };
    let watch = Watch {
        heartbeat: &heartbeat,
        skips: watchdog.skips(topic),
    };
    match indexer.step(log, index, watch) {
        Ok(Step::Indexed(lsn)) => {
            debug!(?topic, ?lsn, "indexed");
            state.caught_up = false;
            state.due = state.due_at(topic, index).is_some();
            Ok(true)
        }
        Ok(Step::CaughtUp(lsn)) => {
            if !state.caught_up {
                debug!(?topic, ?lsn, "caught up");
            }
            state.caught_up = true;
            Ok(false)
        }
        Err(IndexError::Diverged(lsn)) => {
            info!(
                ?topic,
                ?lsn,
                "the log no longer extends the index; recovering"
            );
            state.recovered = false;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}
