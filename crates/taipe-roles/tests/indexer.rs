use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use taipe_core::index::conformance::Lines;
use taipe_core::index::{
    IndexError, IndexRead, Indexer, Indexes, Indexing, MemoryIndexes, Parsers, Skips,
};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{Harness, Lsn, MemoryLog, ReadLimit, StorageError, TopicId};
use taipe_roles::indexer::{Config, Round, Scheduler, Unwatched, Watchdog};

const A: TopicId = TopicId([1; 16]);
const B: TopicId = TopicId([2; 16]);
const C: TopicId = TopicId([3; 16]);

fn log_of(topic: TopicId, lines: &[&str]) -> MemoryLog {
    let mut log = MemoryLog::new(topic);
    for line in lines {
        push(&mut log, &stream(1, "a"), "lines", &[format!("{line}\n")]);
    }
    log
}

fn indexer(batch: usize) -> Indexer {
    Indexer::new(
        Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(batch),
    )
}

fn scheduler(batch: usize) -> Scheduler {
    Scheduler::new(indexer(batch), Box::new(taipe_ipc::SystemClock))
}

#[derive(Clone)]
struct Clock(Rc<Cell<Instant>>);

impl Clock {
    fn new() -> Self {
        Self(Rc::new(Cell::new(Instant::now())))
    }

    fn scheduler(&self, batch: usize) -> Scheduler {
        Scheduler::new(indexer(batch), Box::new(self.clone()))
    }
}

impl taipe_ipc::Clock for Clock {
    fn now(&self) -> Instant {
        self.0.get()
    }

    fn monotonic(&self) -> taipe_ipc::Monotonic {
        taipe_ipc::Clock::monotonic(&taipe_ipc::SystemClock)
    }

    fn wall(&self) -> jiff::Timestamp {
        taipe_ipc::Clock::wall(&taipe_ipc::SystemClock)
    }
}

#[derive(Default)]
struct Recorder {
    beats: RefCell<Vec<Option<(TopicId, Lsn)>>>,
    skips: BTreeMap<TopicId, Skips>,
    clock: Option<(Clock, BTreeMap<TopicId, Duration>)>,
}

impl Recorder {
    fn costing(clock: &Clock, costs: &[(TopicId, Duration)]) -> Self {
        Self {
            clock: Some((clock.clone(), costs.iter().copied().collect())),
            ..Self::default()
        }
    }
}

impl Watchdog for Recorder {
    fn beat(&self, parsing: Option<(TopicId, Lsn)>) {
        self.beats.borrow_mut().push(parsing);
        if let (Some((clock, costs)), Some((topic, _))) = (&self.clock, parsing) {
            clock.0.set(clock.0.get() + costs[&topic]);
        }
    }

    fn skips(&self, topic: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        self.skips.get(&topic).unwrap_or(&NONE)
    }
}

/// Runs rounds until no topic has work, returning every failure.
fn settle(
    scheduler: &mut Scheduler,
    topics: &mut dyn Indexes,
    watchdog: &dyn Watchdog,
) -> Vec<(Option<TopicId>, IndexError)> {
    let mut failed = scheduler.discover(topics).failed;
    loop {
        let Round {
            worked,
            failed: more,
            ..
        } = scheduler.round(topics, watchdog);
        failed.extend(more);
        if !worked {
            return failed;
        }
    }
}

fn texts(topics: &MemoryIndexes, topic: TopicId) -> Vec<String> {
    topics
        .index(topic)
        .unwrap()
        .scan(None, Lsn::MAX, usize::MAX)
        .unwrap()
        .into_iter()
        .map(|doc| doc.text)
        .collect()
}

#[test]
fn topics_whose_batches_cost_alike_take_turns() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    let clock = Clock::new();
    let ms = Duration::from_millis(1);
    let watchdog = Recorder::costing(&clock, &[(A, ms), (B, ms)]);

    assert!(settle(&mut clock.scheduler(2), &mut topics, &watchdog).is_empty());
    assert_eq!(texts(&topics, A), ["a1", "a2", "a3", "a4", "a5"]);
    assert_eq!(texts(&topics, B), ["b1", "b2", "b3"]);
    let parsed: Vec<(TopicId, Lsn)> = watchdog.beats.into_inner().into_iter().flatten().collect();
    assert_eq!(
        parsed,
        [
            (A, Lsn(1)),
            (A, Lsn(2)),
            (B, Lsn(1)),
            (B, Lsn(2)),
            (A, Lsn(3)),
            (A, Lsn(4)),
            (B, Lsn(3)),
            (A, Lsn(5)),
        ]
    );
}

#[test]
fn a_round_ends_once_it_ran_about_the_lag_so_new_work_is_seen_soon() {
    let mut topics = MemoryIndexes::default();
    let busy: Vec<TopicId> = (10..20).map(|n| TopicId([n; 16])).collect();
    for &topic in &busy {
        topics.insert(topic, log_of(topic, &["x1", "x2", "x3"]));
    }
    let clock = Clock::new();
    let costs: Vec<(TopicId, Duration)> = busy
        .iter()
        .map(|&topic| (topic, Duration::from_millis(100)))
        .collect();
    let watchdog = Recorder::costing(&clock, &costs);
    let mut scheduler = clock.scheduler(1);
    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &watchdog);
    let batches = watchdog.beats.borrow().iter().flatten().count();
    assert_eq!(batches, 3, "a round of 100 ms batches stops past 250 ms");
}

#[test]
fn a_topic_of_costly_batches_gets_fewer_of_them() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    let cheap: Vec<String> = (1..=12).map(|n| format!("b{n}")).collect();
    let cheap: Vec<&str> = cheap.iter().map(String::as_str).collect();
    topics.insert(B, log_of(B, &cheap));
    let clock = Clock::new();
    let watchdog = Recorder::costing(
        &clock,
        &[
            (A, Duration::from_millis(10)),
            (B, Duration::from_millis(1)),
        ],
    );

    assert!(settle(&mut clock.scheduler(1), &mut topics, &watchdog).is_empty());
    let parsed: Vec<(TopicId, Lsn)> = watchdog.beats.into_inner().into_iter().flatten().collect();
    let a2 = parsed
        .iter()
        .position(|&parsed| parsed == (A, Lsn(2)))
        .unwrap();
    let cheap_first = parsed[..a2].iter().filter(|(topic, _)| *topic == B).count();
    assert!(cheap_first >= 9, "B had {cheap_first} batches of A's one");
}

#[test]
fn new_topics_and_new_entries_are_indexed_on_later_rounds() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    let mut scheduler = scheduler(16);
    settle(&mut scheduler, &mut topics, &Unwatched);

    push(
        topics.log_mut(A).unwrap(),
        &stream(1, "a"),
        "lines",
        &["a2\n"],
    );
    topics.insert(C, log_of(C, &["c1"]));
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(texts(&topics, A), ["a1", "a2"]);
    assert_eq!(texts(&topics, C), ["c1"]);
}

#[test]
fn an_entry_the_watchdog_skips_is_not_parsed() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    let mut watchdog = Recorder::default();
    let mut skips = Skips::default();
    skips.insert(Lsn(2));
    watchdog.skips.insert(A, skips);

    settle(&mut scheduler(16), &mut topics, &watchdog);
    assert_eq!(texts(&topics, A), ["a1", "[SKIPPED]", "a3"]);
    assert!(!watchdog.beats.into_inner().contains(&Some((A, Lsn(2)))));
}

#[test]
fn a_topic_is_recovered_under_a_beat_that_names_no_entry() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    let watchdog = Recorder::default();
    assert!(settle(&mut scheduler(16), &mut topics, &watchdog).is_empty());
    assert_eq!(watchdog.beats.into_inner()[..2], [None, Some((A, Lsn(1)))]);
}

#[test]
fn a_restarted_indexer_rewinds_an_index_ahead_of_a_rolled_back_log() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    settle(&mut scheduler(16), &mut topics, &Unwatched);

    *topics.log_mut(A).unwrap() = log_of(A, &["a1", "x2"]);
    assert!(settle(&mut scheduler(16), &mut topics, &Unwatched).is_empty());
    assert_eq!(texts(&topics, A), ["a1", "x2"]);
}

#[test]
fn a_running_indexer_recovers_a_log_replaced_by_another() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    let mut scheduler = scheduler(16);
    settle(&mut scheduler, &mut topics, &Unwatched);

    topics.insert(A, log_of(A, &["a1", "x2"]));
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(texts(&topics, A), ["a1", "x2"]);
}

#[test]
fn a_running_indexer_rewinds_once_a_rolled_back_log_grows_past_it() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    let mut scheduler = scheduler(16);
    settle(&mut scheduler, &mut topics, &Unwatched);

    *topics.log_mut(A).unwrap() = log_of(A, &["a1", "x2", "x3", "x4"]);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(texts(&topics, A), ["a1", "x2", "x3", "x4"]);
}

/// [`MemoryIndexes`] whose topic `broken` fails to open while `failing` is set.
struct Flaky {
    topics: MemoryIndexes,
    broken: TopicId,
    failing: Cell<bool>,
}

impl Indexes for Flaky {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        self.topics.topics()
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        if topic == self.broken && self.failing.get() {
            return Err(StorageError::new("the disk is gone"));
        }
        self.topics.open(topic)
    }

    fn grown(&mut self, topic: TopicId) -> Result<bool, StorageError> {
        self.topics.grown(topic)
    }

    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError> {
        self.topics.indexed()
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.topics.remove(topic)
    }
}

#[test]
fn a_failing_topic_is_reported_and_the_others_go_on() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    topics.insert(B, log_of(B, &["b1"]));
    let mut flaky = Flaky {
        topics,
        broken: A,
        failing: Cell::new(true),
    };
    let mut scheduler = scheduler(16);

    scheduler.discover(&mut flaky);
    let round = scheduler.round(&mut flaky, &Unwatched);
    assert!(round.worked);
    assert!(matches!(
        &round.failed[..],
        [(Some(A), IndexError::Storage(error))] if error.to_string() == "the disk is gone"
    ));
    assert_eq!(texts(&flaky.topics, B), ["b1"]);

    flaky.failing.set(false);
    assert!(settle(&mut scheduler, &mut flaky, &Unwatched).is_empty());
    assert_eq!(texts(&flaky.topics, A), ["a1"]);
}

#[test]
fn a_topic_whose_log_is_gone_loses_its_index_and_its_turns() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    topics.insert(B, log_of(B, &["b1"]));
    let mut scheduler = scheduler(16);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert!(topics.index(A).is_some());

    topics.remove_log(A);
    let round = scheduler.discover(&mut topics);
    assert_eq!(round.removed, [A]);
    assert!(round.failed.is_empty());
    assert!(topics.index(A).is_none());
    assert_eq!(texts(&topics, B), ["b1"]);
    let round = scheduler.round(&mut topics, &Unwatched);
    assert!(round.failed.is_empty(), "{:?}", round.failed);
    assert_eq!(scheduler.discover(&mut topics).removed, []);
}

#[test]
fn the_config_reads_times_with_their_units() {
    let config: Config = toml::from_str(r#"poll = "PT2S""#).unwrap();
    assert_eq!(config.poll, Duration::from_secs(2));
    assert_eq!(
        toml::from_str::<Config>("").unwrap().poll,
        Duration::from_millis(250)
    );
    for refused in [r#"poll = "-1s""#, "poll = 250"] {
        assert!(toml::from_str::<Config>(refused).is_err(), "{refused}");
    }
}
