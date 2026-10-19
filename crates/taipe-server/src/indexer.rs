//! The indexer: folds every topic's log into the topic's index, one batch at
//! a time per topic. It has no network and no async runtime.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::index::{Heartbeat, IndexError, Indexer, Indexes, Indexing, Skips, Step, Watch};
use taipe_core::log::{Lsn, ReadLimit, TopicId};
use taipe_sqlite::SqliteIndexes;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Holds each topic's log under `logs/` and index under `indexes/`.
    pub data: PathBuf,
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
    /// Size in bytes past which an index's WAL is truncated.
    #[serde(default = "default_wal_limit")]
    pub wal_limit: u64,
    /// Time between checkpoints of every index, such as `1s`.
    #[serde(
        default = "default_checkpoint_every",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub checkpoint_every: Duration,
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

fn default_wal_limit() -> u64 {
    64 << 20
}

fn default_checkpoint_every() -> Duration {
    Duration::from_secs(1)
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

struct TopicBeat<'a> {
    topic: TopicId,
    watchdog: &'a dyn Watchdog,
}

impl Heartbeat for TopicBeat<'_> {
    fn beat(&self, parsing: Option<Lsn>) {
        self.watchdog.beat(parsing.map(|lsn| (self.topic, lsn)));
    }
}

/// Runs the indexer on the logs and indexes under `config.data`, with a
/// checkpointer beside it, until `stop` returns true.
///
/// # Errors
///
/// Returns the error of starting the checkpointer.
pub fn run(
    config: &Config,
    watchdog: &dyn Watchdog,
    stop: &dyn Fn() -> bool,
) -> std::io::Result<()> {
    let mut topics = SqliteIndexes::new(&config.data);
    let _checkpointer =
        topics.checkpointer(config.checkpoint_every, config.wal_limit, |path, error| {
            eprintln!("checkpoint of {} failed: {error}", path.display());
        })?;
    let indexer = Indexer::new(
        taipe_parsers::parsers(),
        ReadLimit {
            entries: config.batch_entries,
            bytes: config.batch_bytes,
        },
    );
    let mut scheduler = Scheduler::new(indexer);
    let report = |round: Round| {
        for (topic, error) in round.failed {
            eprintln!(
                "indexing failed: {error}{}",
                topic.map_or(String::new(), |topic| format!(" for {topic:?}"))
            );
        }
    };
    report(scheduler.discover(&mut topics));
    while !stop() {
        let round = scheduler.round(&mut topics, watchdog);
        let idle = !round.worked;
        report(round);
        if idle {
            watchdog.beat(None);
            thread::sleep(config.poll);
            report(scheduler.discover(&mut topics));
        }
    }
    Ok(())
}

/// Takes turns between the topics with work, one batch each, so that a
/// backfill on one topic does not starve the others.
pub struct Scheduler {
    indexer: Indexer,
    states: BTreeMap<TopicId, State>,
}

#[derive(Default)]
struct State {
    recovered: bool,
    caught_up: bool,
}

/// What one pass over the topics did.
#[derive(Debug, Default)]
pub struct Round {
    /// Whether any topic had work.
    pub worked: bool,
    /// The failures, by topic if they had one; each failed topic is
    /// recovered again on its next turn.
    pub failed: Vec<(Option<TopicId>, IndexError)>,
}

impl Scheduler {
    pub fn new(indexer: Indexer) -> Self {
        Self {
            indexer,
            states: BTreeMap::new(),
        }
    }

    /// Adds the topics that appeared since the last call.
    pub fn discover(&mut self, topics: &mut dyn Indexes) -> Round {
        let mut round = Round::default();
        match topics.topics() {
            Ok(found) => {
                for topic in found {
                    self.states.entry(topic).or_default();
                }
            }
            Err(error) => round.failed.push((None, error.into())),
        }
        round
    }

    /// Gives every topic with work one batch.
    pub fn round(&mut self, topics: &mut dyn Indexes, watchdog: &dyn Watchdog) -> Round {
        let mut round = Round::default();
        for (&topic, state) in &mut self.states {
            match turn(&self.indexer, topic, state, topics, watchdog) {
                Ok(worked) => round.worked |= worked,
                Err(error) => {
                    state.recovered = false;
                    round.failed.push((Some(topic), error));
                }
            }
        }
        round
    }
}

fn turn(
    indexer: &Indexer,
    topic: TopicId,
    state: &mut State,
    topics: &mut dyn Indexes,
    watchdog: &dyn Watchdog,
) -> Result<bool, IndexError> {
    if state.caught_up && state.recovered && !topics.grown(topic)? {
        return Ok(false);
    }
    let Indexing { log, index } = topics.open(topic)?;
    if !state.recovered {
        indexer.recover(log, index)?;
        state.recovered = true;
    }
    let heartbeat = TopicBeat { topic, watchdog };
    let watch = Watch {
        heartbeat: &heartbeat,
        skips: watchdog.skips(topic),
    };
    match indexer.step(log, index, watch) {
        Ok(Step::Indexed(_)) => {
            state.caught_up = false;
            Ok(true)
        }
        Ok(Step::CaughtUp(_)) => {
            state.caught_up = true;
            Ok(false)
        }
        Err(IndexError::Diverged(_)) => {
            state.recovered = false;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}
