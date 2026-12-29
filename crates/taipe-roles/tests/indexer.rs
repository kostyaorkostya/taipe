mod reported;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::rc::Rc;
use std::sync::LazyLock;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use taipe_core::index::conformance::{DatedLines, Lines};
use taipe_core::index::{
    Batch, Checkpoint, Doc, DocId, Header, IndexError, IndexRead, IndexWrite, Indexer, Indexes,
    Indexing, Link, MemoryIndex, MemoryIndexes, Parsers, SessionHandle, SessionRow, Skips,
    Timestamp,
};
use taipe_core::log::conformance::{push, push_at, stream};
use taipe_core::log::{
    Digest, End, Entry, EntryMeta, Harness, IdentityStreams, LogRead, Lsn, MemoryLog, ReadLimit,
    Stopped, StorageError, StreamId, TopicId, TrainError, Trainable, Trained,
};
use taipe_metrics::{
    MemoryMetrics, MetricsRead, MetricsWrite as _, NoopTopicMetrics, TopicEntry, TopicManifest,
    TopicMetricsPage, TopicMetricsRead as _, TopicSlot, table, topic,
};
use taipe_roles::indexer::{Config, Round, Scheduler, Suspect, Unwatched, Watchdog, run};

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
        Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(batch),
    )
}

/// Where a scheduler records what no test reads back.
static METRICS: LazyLock<MemoryMetrics> = LazyLock::new(MemoryMetrics::new);

fn scheduler(batch: usize) -> Scheduler<'static> {
    Scheduler::new(
        indexer(batch),
        Box::new(taipe_core::clock::SystemClock),
        Duration::ZERO,
        &*METRICS,
        &NoopTopicMetrics,
    )
}

#[derive(Clone)]
struct Clock(Rc<Cell<Instant>>);

impl Clock {
    fn new() -> Self {
        Self(Rc::new(Cell::new(SystemClock.now())))
    }

    fn scheduler(&self, batch: usize) -> Scheduler<'static> {
        Scheduler::new(
            indexer(batch),
            Box::new(self.clone()),
            Duration::ZERO,
            &*METRICS,
            &NoopTopicMetrics,
        )
    }
}

impl taipe_core::clock::Clock for Clock {
    fn now(&self) -> Instant {
        self.0.get()
    }

    fn wall(&self) -> jiff::Timestamp {
        taipe_core::clock::Clock::wall(&taipe_core::clock::SystemClock)
    }
}

/// A watchdog that records each beat naming an entry or nothing, and holds
/// the training skips a page would.
#[derive(Default)]
struct Recorder {
    beats: RefCell<Vec<Option<(TopicId, Lsn)>>>,
    skips: BTreeMap<TopicId, Skips>,
    trainings: RefCell<BTreeMap<TopicId, u64>>,
    clock: Option<(Clock, BTreeMap<TopicId, Duration>)>,
    /// How many beats it had been told when it was told the indexer
    /// serves.
    served: std::cell::Cell<Option<usize>>,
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
    fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
        let parsing = match suspect {
            Some((topic, Suspect::Entry(lsn))) => Some((topic, lsn)),
            Some((_, Suspect::Training { .. })) => return,
            None => None,
        };
        self.beats.borrow_mut().push(parsing);
        if let (Some((clock, costs)), Some((topic, _))) = (&self.clock, parsing) {
            clock.0.set(clock.0.get() + costs[&topic]);
        }
    }

    fn skips(&self, topic: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        self.skips.get(&topic).unwrap_or(&NONE)
    }

    fn training_skip(&self, topic: TopicId) -> Option<u64> {
        self.trainings.borrow().get(&topic).copied()
    }

    fn serving(&self) {
        self.served.set(Some(self.beats.borrow().len()));
    }

    fn clear_training_skip(&self, topic: TopicId) {
        self.trainings.borrow_mut().remove(&topic);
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

/// Returns the lag gauges: topics behind, entries behind, and the most
/// entries one topic is behind.
fn lag(metrics: &MemoryMetrics) -> [u64; 3] {
    [
        table::INDEX_TOPICS_BEHIND,
        table::INDEX_ENTRIES_BEHIND,
        table::INDEX_LARGEST_TOPIC_ENTRIES_BEHIND,
    ]
    .map(|gauge| metrics.gauge(gauge))
}

/// Returns the entries indexed, their line bytes, the docs written and
/// their doc text bytes.
fn indexed(metrics: &MemoryMetrics) -> [u64; 4] {
    [
        table::INDEX_ENTRIES,
        table::INDEX_LINE_BYTES,
        table::INDEX_DOCS,
        table::INDEX_DOC_TEXT_BYTES,
    ]
    .map(|counter| metrics.counter(counter))
}

#[test]
fn indexing_counts_entries_and_docs_and_the_lag_reads_zero_once_caught_up() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    let metrics = MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        indexer(2),
        Box::new(Clock::new()),
        Duration::ZERO,
        &metrics,
        &NoopTopicMetrics,
    );
    scheduler.discover(&mut topics);

    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    assert_eq!(indexed(&metrics), [4, 4 * 3, 4, 8]);
    assert_eq!(lag(&metrics), [2, 4, 3]);

    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(indexed(&metrics), [8, 8 * 3, 8, 16]);
    assert_eq!(lag(&metrics), [0, 0, 0]);
    let batches = metrics.histogram(table::INDEX_BATCH_DURATION);
    assert_eq!(batches.buckets.iter().sum::<u64>() + batches.above, 3 + 2);

    push(
        topics.log_mut(B).unwrap(),
        &stream(1, "a"),
        "lines",
        &["b4\n", "b5\n", "b6\n", "b7\n", "b8\n"],
    );
    scheduler.round(&mut topics, &Unwatched);
    let [topics_behind, behind, largest] = lag(&metrics);
    assert_eq!(topics_behind, 1);
    assert!(behind > 0 && behind == largest, "{behind} {largest}");
}

#[test]
fn per_topic_index_metrics_track_lag_overflow_removal_and_restart() {
    let snapshot = |page: &TopicMetricsPage, slot: TopicSlot| {
        let hist = page.histogram(slot, topic::INDEX_TOPIC_BATCH_DURATION);
        (
            page.counter(slot, topic::INDEX_TOPIC_ENTRIES),
            page.gauge(slot, topic::INDEX_TOPIC_ENTRIES_BEHIND),
            hist.buckets.iter().sum::<u64>() + hist.above,
        )
    };
    let manifest = TopicManifest::new(vec![TopicEntry {
        id: A.0,
        name: "alpha".to_owned(),
    }])
    .unwrap();
    let page_fd = TopicMetricsPage::create(&topic::TOPIC_TABLE, "indexer", manifest.len()).unwrap();
    let page =
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "indexer", &manifest).unwrap();

    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    topics.insert(C, log_of(C, &["c1", "c2"]));
    let metrics = MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        indexer(2),
        Box::new(Clock::new()),
        Duration::ZERO,
        &metrics,
        &page,
    );
    scheduler.discover(&mut topics);

    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    assert_eq!(snapshot(&page, TopicSlot::Tracked(0)), (2, 3, 1));
    assert_eq!(snapshot(&page, TopicSlot::Other), (4, 1, 2));

    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(snapshot(&page, TopicSlot::Tracked(0)), (5, 0, 3));
    assert_eq!(snapshot(&page, TopicSlot::Other), (5, 0, 3));

    for (id, lines) in [
        (A, &["a6\n", "a7\n", "a8\n", "a9\n"][..]),
        (B, &["b4\n", "b5\n", "b6\n"][..]),
        (C, &["c3\n", "c4\n", "c5\n", "c6\n"][..]),
    ] {
        push(topics.log_mut(id).unwrap(), &stream(1, "a"), "lines", lines);
    }
    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    assert_eq!(snapshot(&page, TopicSlot::Tracked(0)), (7, 2, 4));
    assert_eq!(snapshot(&page, TopicSlot::Other), (9, 3, 5));

    topics.remove_log(A);
    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &Unwatched);
    assert_eq!(
        page.gauge(TopicSlot::Tracked(0), topic::INDEX_TOPIC_ENTRIES_BEHIND),
        0
    );

    push(
        topics.log_mut(B).unwrap(),
        &stream(1, "a"),
        "lines",
        &["b7\n", "b8\n", "b9\n"],
    );
    scheduler.round(&mut topics, &Unwatched);
    assert_eq!(
        page.gauge(TopicSlot::Other, topic::INDEX_TOPIC_ENTRIES_BEHIND),
        1
    );

    let (a_before, other_before) = (
        snapshot(&page, TopicSlot::Tracked(0)),
        snapshot(&page, TopicSlot::Other),
    );
    drop(scheduler);
    drop(page);

    let restarted =
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "indexer", &manifest).unwrap();
    assert_eq!(
        snapshot(&restarted, TopicSlot::Tracked(0)),
        (a_before.0, 0, a_before.2)
    );
    assert_eq!(
        snapshot(&restarted, TopicSlot::Other),
        (other_before.0, 0, other_before.2)
    );
}

/// Returns a log of `topic` holding one entry of each of `harnesses`, in
/// order, on one stream.
fn harnessed(topic: TopicId, harnesses: &[&str]) -> MemoryLog {
    let mut log = MemoryLog::new(topic);
    for (n, harness) in harnesses.iter().enumerate() {
        push(&mut log, &stream(1, "a"), harness, &[format!("e{n}\n")]);
    }
    log
}

#[test]
fn an_entry_of_a_harness_with_no_parser_counts_once_each_time_an_index_folds_it() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, harnessed(A, &["lines", "other", "lines", "other"]));
    let metrics = MemoryMetrics::new();
    let unrecognised = || metrics.counter(table::INDEX_UNRECOGNISED_ENTRIES);

    let mut scheduler = polling(16, &Clock::new(), Duration::ZERO, &metrics);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(texts(&topics, A), ["e0", "e2"]);
    assert_eq!(metrics.counter(table::INDEX_ENTRIES), 4);
    assert_eq!(unrecognised(), 2);

    let mut restarted = polling(16, &Clock::new(), Duration::ZERO, &metrics);
    assert!(settle(&mut restarted, &mut topics, &Unwatched).is_empty());
    assert_eq!(unrecognised(), 2, "a resumed index folds nothing again");

    push(
        topics.log_mut(A).unwrap(),
        &stream(1, "a"),
        "other",
        &["e4\n"],
    );
    assert!(settle(&mut restarted, &mut topics, &Unwatched).is_empty());
    assert_eq!(unrecognised(), 3);

    *topics.log_mut(A).unwrap() = harnessed(A, &["lines", "other", "other"]);
    let mut rewinding = polling(16, &Clock::new(), Duration::ZERO, &metrics);
    assert!(settle(&mut rewinding, &mut topics, &Unwatched).is_empty());
    assert_eq!(
        unrecognised(),
        4,
        "rewound to LSN 2, the new third entry folded"
    );

    let rebuilding = Indexer::new(
        Parsers::new(2, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    );
    let mut rebuilt = Scheduler::new(
        rebuilding,
        Box::new(Clock::new()),
        Duration::ZERO,
        &metrics,
        &NoopTopicMetrics,
    );
    assert!(settle(&mut rebuilt, &mut topics, &Unwatched).is_empty());
    assert_eq!(unrecognised(), 6, "other parsers rebuild the index");
}

#[test]
fn a_skipped_entry_of_a_harness_with_no_parser_is_not_counted() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, harnessed(A, &["other", "other"]));
    let mut watchdog = Recorder::default();
    let mut skips = Skips::default();
    skips.insert(Lsn(1));
    watchdog.skips.insert(A, skips);
    let metrics = MemoryMetrics::new();

    let mut scheduler = polling(16, &Clock::new(), Duration::ZERO, &metrics);
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(texts(&topics, A), ["[SKPPD]"]);
    assert_eq!(metrics.counter(table::INDEX_UNRECOGNISED_ENTRIES), 1);
}

/// Returns a scheduler on the manual clock `clock` that reads the log ends
/// at most once a `poll` and records into `metrics`.
fn polling<'m>(
    batch: usize,
    clock: &Clock,
    poll: Duration,
    metrics: &'m MemoryMetrics,
) -> Scheduler<'m> {
    Scheduler::new(
        indexer(batch),
        Box::new(clock.clone()),
        poll,
        metrics,
        &NoopTopicMetrics,
    )
}

#[test]
fn a_topic_whose_turns_fail_counts_its_log_and_then_its_growth() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    topics.insert(B, log_of(B, &["b1"]));
    let mut flaky = Flaky {
        topics,
        broken: A,
        failing: Cell::new(true),
        ends: Cell::new(0),
    };
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(16, &Clock::new(), Duration::ZERO, &metrics);

    scheduler.discover(&mut flaky);
    assert_eq!(scheduler.round(&mut flaky, &Unwatched).failed.len(), 1);
    assert_eq!(lag(&metrics), [1, 3, 3]);
    flaky.failing.set(false);
    assert!(settle(&mut scheduler, &mut flaky, &Unwatched).is_empty());
    assert_eq!(lag(&metrics), [0, 0, 0]);

    flaky.failing.set(true);
    assert_eq!(scheduler.round(&mut flaky, &Unwatched).failed.len(), 1);
    assert_eq!(lag(&metrics), [0, 0, 0]);
    push(
        flaky.topics.log_mut(A).unwrap(),
        &stream(1, "a"),
        "lines",
        &["a4\n", "a5\n"],
    );
    assert_eq!(scheduler.round(&mut flaky, &Unwatched).failed.len(), 1);
    assert_eq!(lag(&metrics), [1, 2, 2]);
}

#[test]
fn a_topic_whose_recovery_fails_counts_its_whole_log() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(16, &Clock::new(), Duration::ZERO, &metrics);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(lag(&metrics), [0, 0, 0]);

    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    topics.trainer.unrecoverable.set(true);
    assert_eq!(scheduler.round(&mut topics, &Unwatched).failed.len(), 1);
    assert_eq!(lag(&metrics), [1, 3, 3]);
}

#[test]
fn a_topic_the_rounds_budget_leaves_without_a_turn_still_counts() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    let clock = Clock::new();
    let slow = Duration::from_millis(300);
    let watchdog = Recorder::costing(&clock, &[(A, slow), (B, slow)]);
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(1, &clock, Duration::ZERO, &metrics);

    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &watchdog);
    assert_eq!(watchdog.beats.borrow().iter().flatten().count(), 1);
    assert_eq!(lag(&metrics), [2, 5, 3]);
}

#[test]
fn a_new_indexer_over_caught_up_topics_reads_no_lag_from_its_first_round() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3"]));
    topics.insert(B, log_of(B, &["b1"]));
    assert!(settle(&mut scheduler(16), &mut topics, &Unwatched).is_empty());
    let metrics = MemoryMetrics::new();
    for gauge in [
        table::INDEX_TOPICS_BEHIND,
        table::INDEX_ENTRIES_BEHIND,
        table::INDEX_LARGEST_TOPIC_ENTRIES_BEHIND,
    ] {
        metrics.set(gauge, 7);
    }
    let mut scheduler = polling(16, &Clock::new(), Duration::ZERO, &metrics);

    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &Unwatched);
    assert_eq!(lag(&metrics), [0, 0, 0]);
}

#[test]
fn the_log_ends_are_read_at_polls_alone() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    let mut flaky = Flaky {
        topics,
        broken: A,
        failing: Cell::new(false),
        ends: Cell::new(0),
    };
    let clock = Clock::new();
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(1, &clock, Duration::from_secs(1), &metrics);

    scheduler.discover(&mut flaky);
    assert_eq!(flaky.ends.get(), 0);
    assert!(scheduler.round(&mut flaky, &Unwatched).worked);
    assert_eq!(flaky.ends.get(), 2);
    assert!(scheduler.round(&mut flaky, &Unwatched).worked);
    assert_eq!(flaky.ends.get(), 2);
    clock.0.set(clock.0.get() + Duration::from_secs(1));
    assert!(scheduler.round(&mut flaky, &Unwatched).worked);
    assert_eq!(flaky.ends.get(), 4);
}

/// A watchdog that keeps the value of the entries-behind gauge at each
/// training's beat.
struct Lagging<'a> {
    metrics: &'a MemoryMetrics,
    seen: RefCell<Vec<u64>>,
}

impl Watchdog for Lagging<'_> {
    fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
        if let Some((_, Suspect::Training { .. })) = suspect {
            let behind = self.metrics.gauge(table::INDEX_ENTRIES_BEHIND);
            self.seen.borrow_mut().push(behind);
        }
    }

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
    assert_eq!(texts(&topics, A), ["a1", "[SKPPD]", "a3"]);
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
fn an_index_over_a_log_replaced_by_the_same_entries_keeps_their_first_stored_times() {
    let dated_log = |at| {
        let mut log = MemoryLog::new(A);
        for line in ["a1", "a2", "a3"] {
            push_at(
                &mut log,
                &stream(1, "a"),
                "dated",
                &[format!("{line}\n")],
                at,
            );
        }
        log
    };
    let dates = |topics: &MemoryIndexes| -> Vec<Option<Timestamp>> {
        topics
            .index(A)
            .unwrap()
            .scan(None, Lsn::MAX, usize::MAX)
            .unwrap()
            .into_iter()
            .map(|doc| doc.ts)
            .collect()
    };
    let dating = || {
        Scheduler::new(
            Indexer::new(
                Parsers::new(1, 1 << 20).with(Harness::from("dated"), Box::new(DatedLines)),
                ReadLimit::entries(16),
            ),
            Box::new(Clock::new()),
            Duration::ZERO,
            &*METRICS,
            &NoopTopicMetrics,
        )
    };
    let mut topics = MemoryIndexes::default();
    topics.insert(A, dated_log(Timestamp(10)));
    let mut scheduler = dating();
    settle(&mut scheduler, &mut topics, &Unwatched);

    topics.insert(A, dated_log(Timestamp(20)));
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(dates(&topics), [Some(Timestamp(10)); 3]);

    let mut rebuilt = MemoryIndexes::default();
    rebuilt.insert(A, dated_log(Timestamp(20)));
    settle(&mut dating(), &mut rebuilt, &Unwatched);
    assert_eq!(dates(&rebuilt), [Some(Timestamp(20)); 3]);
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

/// [`MemoryIndexes`] whose topic `broken` fails to open while `failing` is
/// set, counting the reads of a log's end.
struct Flaky {
    topics: MemoryIndexes,
    broken: TopicId,
    failing: Cell<bool>,
    ends: Cell<usize>,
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

    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError> {
        self.ends.set(self.ends.get() + 1);
        self.topics.end(topic)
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
        ends: Cell::new(0),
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

/// What the indexes of [`Trainings`] share.
#[derive(Default)]
struct Trainer {
    refusing: Cell<bool>,
    unreadable: Cell<bool>,
    unreadable_skip: Cell<bool>,
    cost: Option<(Clock, Duration)>,
    trained: RefCell<Vec<(TopicId, u64, bool)>>,
    unrecordable: Cell<bool>,
    unrecoverable: Cell<bool>,
    recorded: RefCell<Vec<(TopicId, u64)>>,
    last_beat: Rc<Cell<Option<(TopicId, Suspect)>>>,
    beats_at_training: RefCell<Vec<Option<(TopicId, Suspect)>>>,
    beats_at_position: RefCell<Vec<Option<(TopicId, Suspect)>>>,
}

impl Trainer {
    fn costing(clock: &Clock, cost: Duration) -> Self {
        Self {
            cost: Some((clock.clone(), cost)),
            ..Self::default()
        }
    }

    fn trained(&self, topic: TopicId) -> Vec<(u64, bool)> {
        self.trained
            .borrow()
            .iter()
            .filter(|trained| trained.0 == topic)
            .map(|&(_, bytes, ok)| (bytes, ok))
            .collect()
    }
}

/// A [`MemoryIndex`] whose trainings, and reads of its trainable bytes and
/// skipped training, go through a [`Trainer`].
struct TrainedIndex {
    topic: TopicId,
    index: MemoryIndex,
    trainer: Rc<Trainer>,
}

impl IndexRead for TrainedIndex {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        if self.trainer.unrecoverable.get() {
            return Err(StorageError::new("the header is unreadable"));
        }
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.trainer
            .beats_at_position
            .borrow_mut()
            .push(self.trainer.last_beat.get());
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
    }
}

impl IndexWrite for TrainedIndex {
    fn reset(&mut self, header: Header) -> Result<(), StorageError> {
        self.index.reset(header)
    }

    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
        self.index.apply(batch)
    }

    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
        self.index.rewind(to)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        if self.trainer.unreadable.get() {
            return Err(StorageError::new("the total is damaged"));
        }
        self.index.trainable()
    }

    fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError> {
        let bytes = self.index.trainable()?.bytes;
        self.trainer
            .beats_at_training
            .borrow_mut()
            .push(self.trainer.last_beat.get());
        if let Some((clock, cost)) = &self.trainer.cost {
            clock.0.set(clock.0.get() + *cost);
        }
        let trained = if self.trainer.refusing.get() {
            Err(TrainError::Failed("too alike".into()))
        } else {
            self.index.train(sample)
        };
        self.trainer
            .trained
            .borrow_mut()
            .push((self.topic, bytes, trained.is_ok()));
        trained
    }

    fn skipped_training(&self) -> Result<Option<u64>, StorageError> {
        if self.trainer.unreadable_skip.get() {
            return Err(StorageError::new("the header is damaged"));
        }
        self.index.skipped_training()
    }

    fn skip_training(&mut self, trained: u64) -> Result<(), StorageError> {
        if self.trainer.unrecordable.get() {
            return Err(StorageError::new("the header is locked"));
        }
        self.trainer
            .recorded
            .borrow_mut()
            .push((self.topic, trained));
        self.index.skip_training(trained)
    }
}

/// Logs and their [`TrainedIndex`]es, as [`MemoryIndexes`] keeps them.
struct Trainings {
    logs: BTreeMap<TopicId, MemoryLog>,
    damaged: BTreeMap<TopicId, Damaged>,
    indexes: BTreeMap<TopicId, TrainedIndex>,
    replaced: BTreeSet<TopicId>,
    trainer: Rc<Trainer>,
}

impl Trainings {
    fn new(trainer: Trainer) -> Self {
        Self {
            logs: BTreeMap::new(),
            damaged: BTreeMap::new(),
            indexes: BTreeMap::new(),
            replaced: BTreeSet::new(),
            trainer: Rc::new(trainer),
        }
    }

    fn insert(&mut self, topic: TopicId, log: MemoryLog) {
        if self.logs.insert(topic, log).is_some() {
            self.replaced.insert(topic);
        }
    }

    fn docs(&self, topic: TopicId) -> usize {
        self.indexes[&topic]
            .scan(None, Lsn::MAX, usize::MAX)
            .unwrap()
            .len()
    }
}

impl Indexes for Trainings {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self
            .logs
            .keys()
            .chain(self.damaged.keys())
            .copied()
            .collect())
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        let trainer = &self.trainer;
        let log: &dyn LogRead = match self.damaged.get(&topic) {
            Some(damaged) => damaged,
            None => &self.logs[&topic],
        };
        Ok(Indexing {
            log,
            index: self.indexes.entry(topic).or_insert_with(|| TrainedIndex {
                topic,
                index: MemoryIndex::new(),
                trainer: Rc::clone(trainer),
            }),
            replaced: self.replaced.remove(&topic),
        })
    }

    fn grown(&mut self, _: TopicId) -> Result<bool, StorageError> {
        Ok(true)
    }

    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError> {
        let log: &dyn LogRead = match self.damaged.get(&topic) {
            Some(damaged) => damaged,
            None => &self.logs[&topic],
        };
        Ok(log.end()?.lsn)
    }

    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self.indexes.keys().copied().collect())
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.indexes.remove(&topic);
        Ok(())
    }
}

/// A log whose stored topic chain is damaged at the second entry of every
/// read.
struct Damaged(MemoryLog);

impl LogRead for Damaged {
    fn topic(&self) -> TopicId {
        self.0.topic()
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        let mut entries = self.0.read(from, limit)?;
        if let Some(entry) = entries.get_mut(1) {
            entry.topic_chain = Digest::EMPTY_CHAIN;
        }
        Ok(entries)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        self.0.read_stream(stream, generation, seqs)
    }

    fn end(&self) -> Result<End, StorageError> {
        self.0.end()
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        self.0.stopped()
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.0.topic_chain(lsn)
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        self.0.streams(after, limit)
    }

    fn identities(&self) -> Result<Vec<IdentityStreams>, StorageError> {
        self.0.identities()
    }
}

/// A watchdog that keeps the last beat where a [`Trainer`] reads it.
struct LastBeat(Rc<Cell<Option<(TopicId, Suspect)>>>);

impl Watchdog for LastBeat {
    fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
        self.0.set(suspect);
    }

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

const KIB: u64 = 1 << 10;

/// Returns a log of `lines` distinct 8 KiB lines, numbered from `from`: an
/// index is first due to train at 11 of them, then at 44, then at 176.
fn long_lines(topic: TopicId, from: usize, lines: usize) -> MemoryLog {
    let lines: Vec<String> = (from..from + lines)
        .map(|n| format!("{n:0>8192}"))
        .collect();
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    log_of(topic, &lines)
}

#[test]
fn a_backlog_shows_while_the_first_turn_after_a_start_trains() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.refusing.set(true);
    topics.insert(A, long_lines(A, 0, 12));
    assert!(settle(&mut scheduler(1), &mut topics, &Unwatched).is_empty());
    topics.trainer.refusing.set(false);
    let backlog: Vec<String> = (0..5).map(|n| format!("more {n}\n")).collect();
    push(
        topics.logs.get_mut(&A).unwrap(),
        &stream(1, "a"),
        "lines",
        &backlog,
    );
    let metrics = MemoryMetrics::new();
    let watchdog = Lagging {
        metrics: &metrics,
        seen: RefCell::default(),
    };
    let mut scheduler = polling(1, &Clock::new(), Duration::ZERO, &metrics);

    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &watchdog);
    assert_eq!(topics.trainer.trained(A).last(), Some(&(96 * KIB, true)));
    assert_eq!(*watchdog.seen.borrow(), [5]);
}

#[test]
fn an_index_past_its_threshold_trains_once_then_not_again_until_the_next() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, long_lines(A, 0, 50));
    topics.insert(B, long_lines(B, 0, 10));
    let log = reported::Log::start();
    assert!(settle(&mut scheduler(1), &mut topics, &Unwatched).is_empty());
    assert_eq!(
        topics.trainer.trained(A),
        [(88 * KIB, true), (352 * KIB, true)]
    );
    assert_eq!(topics.trainer.trained(B), [], "not due at 80 KiB");
    assert_eq!(topics.docs(A), 50);
    assert_eq!(
        log.take().matches("trained a dictionary").count(),
        2,
        "one report a training"
    );
}

#[test]
fn a_training_is_charged_to_its_topic_like_a_batch() {
    let clock = Clock::new();
    let mut topics = Trainings::new(Trainer::costing(&clock, Duration::from_millis(40)));
    topics.insert(A, long_lines(A, 0, 12));
    let cheap: Vec<String> = (1..=80).map(|n| format!("b{n}")).collect();
    let cheap: Vec<&str> = cheap.iter().map(String::as_str).collect();
    topics.insert(B, log_of(B, &cheap));
    let ms = Duration::from_millis(1);
    let watchdog = Recorder::costing(&clock, &[(A, ms), (B, ms)]);
    let metrics = MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        indexer(1),
        Box::new(clock.clone()),
        Duration::ZERO,
        &metrics,
        &NoopTopicMetrics,
    );

    let log = reported::Log::start();
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    let logged = log.take();
    assert!(
        logged.contains(&format!("trained a dictionary topic={A}")) && logged.contains("took=40ms"),
        "{logged}"
    );
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, true)]);
    assert_eq!(metrics.counter(table::INDEX_TRAININGS), 1);
    let trainings = metrics.histogram(table::INDEX_TRAINING_DURATION);
    assert_eq!(trainings.buckets.iter().sum::<u64>() + trainings.above, 1);
    assert_eq!(trainings.sum, 40_000);
    let parsed: Vec<(TopicId, Lsn)> = watchdog.beats.into_inner().into_iter().flatten().collect();
    let between = |from: Lsn, to: Lsn| {
        let at = |lsn| {
            parsed
                .iter()
                .position(|&parsed| parsed == (A, lsn))
                .unwrap()
        };
        parsed[at(from)..at(to)]
            .iter()
            .filter(|(topic, _)| *topic == B)
            .count()
    };
    assert!(between(Lsn(10), Lsn(11)) <= 2, "batches alike take turns");
    let after_training = between(Lsn(11), Lsn(12));
    assert!(
        after_training >= 35,
        "B had {after_training} batches while A trained once"
    );
}

#[test]
fn a_failed_training_backs_off_and_indexing_goes_on() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.refusing.set(true);
    topics.insert(A, long_lines(A, 0, 50));
    let log = reported::Log::start();
    let metrics = MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        indexer(1),
        Box::new(SystemClock),
        Duration::ZERO,
        &metrics,
        &NoopTopicMetrics,
    );
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(
        topics.trainer.trained(A),
        [(88 * KIB, false), (352 * KIB, false)]
    );
    assert_eq!(metrics.counter(table::INDEX_TRAININGS), 0);
    let trainings = metrics.histogram(table::INDEX_TRAINING_DURATION);
    assert_eq!(trainings.buckets.iter().sum::<u64>() + trainings.above, 2);
    assert_eq!(topics.docs(A), 50);
    let logged = log.take();
    assert_eq!(
        logged
            .lines()
            .filter(|line| line.contains("WARN") && line.contains("training a dictionary failed"))
            .count(),
        2,
        "{logged}"
    );
}

/// Shows that a check of an index of 12 long lines, made while `unreadable`
/// is set, is reported as a failed training, records nothing and leaves the
/// topic not due, while indexing goes on.
fn an_unreadable_check_is_a_failed_training_that_records_nothing(
    unreadable: fn(&Trainer) -> &Cell<bool>,
) {
    let mut topics = Trainings::new(Trainer::default());
    unreadable(&topics.trainer).set(true);
    topics.insert(A, long_lines(A, 0, 12));
    let mut scheduler = scheduler(1);
    let log = reported::Log::start();
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), []);
    assert_eq!(topics.docs(A), 12);
    assert_eq!(
        log.take().matches("training a dictionary failed").count(),
        13,
        "one report a check: after the recovery and after each batch"
    );

    unreadable(&topics.trainer).set(false);
    push(
        topics.logs.get_mut(&A).unwrap(),
        &stream(1, "a"),
        "lines",
        &[format!("{:0>8192}\n", 12)],
    );
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), [(104 * KIB, true)]);
}

#[test]
fn an_unreadable_trainable_total_is_a_failed_training_that_records_nothing() {
    an_unreadable_check_is_a_failed_training_that_records_nothing(|trainer| &trainer.unreadable);
}

#[test]
fn an_unreadable_skipped_training_is_a_failed_training_that_records_nothing() {
    an_unreadable_check_is_a_failed_training_that_records_nothing(|trainer| {
        &trainer.unreadable_skip
    });
}

#[test]
fn a_restarted_indexer_trains_an_index_due_when_it_stopped() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.unreadable.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    assert!(settle(&mut scheduler(1), &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), []);

    topics.trainer.unreadable.set(false);
    assert!(settle(&mut scheduler(1), &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, true)]);
}

#[test]
fn a_replaced_log_drops_the_failed_training() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.refusing.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, false)]);

    topics.trainer.refusing.set(false);
    topics.insert(A, long_lines(A, 0, 11));
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(
        topics.trainer.trained(A),
        [(88 * KIB, false), (88 * KIB, true)]
    );
}

#[test]
fn a_rewind_drops_the_failed_training() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.refusing.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());

    topics.trainer.refusing.set(false);
    let mut log = long_lines(A, 0, 10);
    push(
        &mut log,
        &stream(1, "a"),
        "lines",
        &[format!("{:0>8192}\n", 100), format!("{:0>8192}\n", 101)],
    );
    *topics.logs.get_mut(&A).unwrap() = log;
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(
        topics.trainer.trained(A),
        [(88 * KIB, false), (88 * KIB, true)]
    );
}

#[test]
fn a_due_index_rewound_below_its_threshold_before_its_turn_does_not_train() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, long_lines(A, 0, 11));
    let mut scheduler = scheduler(1);
    scheduler.discover(&mut topics);
    for _ in 0..11 {
        scheduler.round(&mut topics, &Unwatched);
    }
    assert_eq!(topics.docs(A), 11);
    assert_eq!(topics.trainer.trained(A), [], "due, its turn yet to come");

    topics.insert(A, long_lines(A, 0, 5));
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.docs(A), 5);
    assert_eq!(topics.trainer.trained(A), []);
}

#[test]
fn a_training_runs_under_its_own_beat_after_another_topic_diverged() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, long_lines(A, 0, 11));
    topics
        .damaged
        .insert(B, Damaged(log_of(B, &["b1", "b2", "b3"])));
    let watchdog = LastBeat(Rc::clone(&topics.trainer.last_beat));
    let clock = Clock::new();
    let mut scheduler = clock.scheduler(2);
    scheduler.discover(&mut topics);
    for _ in 0..20 {
        scheduler.round(&mut topics, &watchdog);
    }
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, true)]);
    assert_eq!(
        *topics.trainer.beats_at_training.borrow(),
        [Some((A, Suspect::Training { trained: 88 * KIB }))]
    );
}

#[test]
fn a_log_that_disagrees_with_itself_fails_its_topic_instead_of_recovering_it_again() {
    let mut topics = Trainings::new(Trainer::default());
    topics
        .damaged
        .insert(A, Damaged(log_of(A, &["a1", "a2", "a3"])));
    let mut scheduler = Clock::new().scheduler(16);
    scheduler.discover(&mut topics);
    let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(worked);
    assert!(failed.is_empty(), "{failed:?}");

    for _ in 0..2 {
        let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
        assert!(!worked);
        let [(Some(A), error)] = &failed[..] else {
            panic!("{failed:?}")
        };
        assert!(matches!(error, IndexError::Damaged(Lsn(2))), "{error}");

        let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
        assert!(worked);
        assert!(failed.is_empty(), "{failed:?}");
    }
}

#[test]
fn the_recovery_that_finds_a_log_disagreeing_with_itself_trains_a_due_index_first() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.unreadable.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    let mut scheduler = Clock::new().scheduler(16);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.trainer.trained(A), []);

    let mut log = topics.logs.remove(&A).unwrap();
    push(&mut log, &stream(1, "a"), "lines", &["b1\n", "b2\n"]);
    topics.damaged.insert(A, Damaged(log));
    let Round { failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(failed.is_empty(), "{failed:?}");

    topics.trainer.unreadable.set(false);
    let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(worked);
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, true)]);

    let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(worked);
    assert!(failed.is_empty(), "{failed:?}");

    let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(!worked);
    let [(Some(A), error)] = &failed[..] else {
        panic!("{failed:?}")
    };
    assert!(matches!(error, IndexError::Damaged(Lsn(13))), "{error}");
}

#[test]
fn a_log_that_takes_the_place_of_a_diverged_one_is_indexed_on_its_next_turn() {
    let mut topics = Trainings::new(Trainer::default());
    topics
        .damaged
        .insert(A, Damaged(log_of(A, &["a1", "a2", "a3"])));
    let mut scheduler = Clock::new().scheduler(16);
    scheduler.discover(&mut topics);
    scheduler.round(&mut topics, &Unwatched);

    let Damaged(log) = topics.damaged.remove(&A).unwrap();
    topics.insert(A, log);
    topics.replaced.insert(A);
    let Round { worked, failed, .. } = scheduler.round(&mut topics, &Unwatched);
    assert!(worked);
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(topics.docs(A), 3);
}

#[test]
fn a_reset_drops_the_failed_training() {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.refusing.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());

    topics.trainer.refusing.set(false);
    let other = Parsers::new(1, 1 << 20).header(C);
    topics.indexes.get_mut(&A).unwrap().reset(other).unwrap();
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(topics.docs(A), 11);
    assert_eq!(
        topics.trainer.trained(A),
        [(88 * KIB, false), (88 * KIB, true)]
    );
}

#[test]
fn the_beat_naming_a_training_ends_with_it() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, long_lines(A, 0, 12));
    let watchdog = LastBeat(Rc::clone(&topics.trainer.last_beat));
    assert!(settle(&mut scheduler(1), &mut topics, &watchdog).is_empty());
    assert_eq!(topics.trainer.trained(A), [(88 * KIB, true)]);
    let training = Some((A, Suspect::Training { trained: 88 * KIB }));
    assert!(
        !topics
            .trainer
            .beats_at_position
            .borrow()
            .contains(&training)
    );
}

fn skipped(topics: &Trainings, topic: TopicId) -> Option<u64> {
    topics.indexes[&topic].skipped_training().unwrap()
}

/// Returns topics whose topic A has an index of 11 long lines, due to train
/// at 88 KiB and not trained, as an indexer leaves it whose training crashed.
fn due_untrained() -> Trainings {
    let mut topics = Trainings::new(Trainer::default());
    topics.trainer.unreadable.set(true);
    topics.insert(A, long_lines(A, 0, 11));
    assert!(settle(&mut scheduler(1), &mut topics, &Unwatched).is_empty());
    topics.trainer.unreadable.set(false);
    topics
}

#[test]
fn a_training_skip_is_recorded_and_holds_the_training_until_its_next_threshold() {
    let mut topics = due_untrained();
    let watchdog = Recorder::default();
    watchdog.trainings.borrow_mut().insert(A, 88 * KIB);
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(topics.trainer.trained(A), []);
    assert_eq!(skipped(&topics, A), Some(88 * KIB));
    assert!(watchdog.trainings.borrow().is_empty(), "cleared");

    topics.insert(A, long_lines(A, 0, 43));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(topics.trainer.trained(A), []);
    topics.insert(A, long_lines(A, 0, 44));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(topics.trainer.trained(A), [(352 * KIB, true)]);
    assert_eq!(skipped(&topics, A), None, "cleared by the training");
}

#[test]
fn a_training_skip_is_recorded_once_and_kept_by_a_replaced_log_that_resumes() {
    let mut topics = due_untrained();
    let watchdog = Recorder::default();
    watchdog.trainings.borrow_mut().insert(A, 88 * KIB);
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    topics.insert(A, long_lines(A, 0, 11));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(*topics.trainer.recorded.borrow(), [(A, 88 * KIB)]);
    assert_eq!(skipped(&topics, A), Some(88 * KIB));
    assert_eq!(topics.trainer.trained(A), []);
}

#[test]
fn a_recovery_that_rewinds_or_resets_drops_the_training_skip() {
    let mut topics = due_untrained();
    let watchdog = Recorder::default();
    watchdog.trainings.borrow_mut().insert(A, 88 * KIB);
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    topics.insert(A, long_lines(A, 0, 5));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(topics.docs(A), 5);
    assert_eq!(skipped(&topics, A), None, "rewound");

    topics
        .indexes
        .get_mut(&A)
        .unwrap()
        .skip_training(1)
        .unwrap();
    topics.insert(A, long_lines(A, 100, 5));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(skipped(&topics, A), None, "reset");
}

#[test]
fn a_training_skip_that_cannot_be_recorded_still_holds_the_training() {
    let mut topics = due_untrained();
    topics.trainer.unrecordable.set(true);
    let watchdog = Recorder::default();
    watchdog.trainings.borrow_mut().insert(A, 88 * KIB);
    let log = reported::Log::start();
    let mut scheduler = scheduler(1);
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    topics.insert(A, long_lines(A, 0, 43));
    assert!(settle(&mut scheduler, &mut topics, &watchdog).is_empty());
    assert_eq!(topics.docs(A), 43);
    assert_eq!(topics.trainer.trained(A), []);
    assert_eq!(skipped(&topics, A), None);
    assert_eq!(
        watchdog.trainings.borrow().get(&A),
        Some(&(88 * KIB)),
        "left for the next indexer"
    );
    let logged = log.take();
    assert!(
        logged.lines().any(
            |line| line.contains("WARN") && line.contains("recording a training's skip failed")
        ),
        "{logged}"
    );
}

#[test]
fn a_training_skip_is_recorded_before_the_first_recovery_which_rewinds_or_resets_it() {
    for (from, lines) in [(0, 5), (100, 5)] {
        let mut topics = due_untrained();
        topics.insert(A, long_lines(A, from, lines));
        let watchdog = Recorder::default();
        watchdog.trainings.borrow_mut().insert(A, 88 * KIB);
        assert!(settle(&mut scheduler(1), &mut topics, &watchdog).is_empty());
        assert_eq!(*topics.trainer.recorded.borrow(), [(A, 88 * KIB)]);
        assert_eq!(skipped(&topics, A), None, "from {from}");
        assert!(watchdog.trainings.borrow().is_empty());
    }
}

#[test]
fn a_topic_found_between_polls_counts_by_the_end_read_as_it_is_found() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    let mut flaky = Flaky {
        topics,
        broken: C,
        failing: Cell::new(true),
        ends: Cell::new(0),
    };
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(1, &Clock::new(), Duration::from_secs(1), &metrics);
    assert!(settle(&mut scheduler, &mut flaky, &Unwatched).is_empty());
    assert_eq!(flaky.ends.get(), 1);

    flaky.topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    flaky.topics.insert(C, log_of(C, &["c1", "c2"]));
    scheduler.discover(&mut flaky);
    scheduler.round(&mut flaky, &Unwatched);
    assert_eq!(flaky.ends.get(), 2, "C's end alone, read as it was found");
    assert_eq!(lag(&metrics), [2, 2 + 2, 2]);
}

#[test]
fn a_reset_index_counts_its_whole_log_while_its_first_step_fails() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    let metrics = MemoryMetrics::new();
    assert!(settle(&mut scheduler(16), &mut topics, &Unwatched).is_empty());
    let log = topics.logs.remove(&A).unwrap();
    topics.damaged.insert(A, Damaged(log));
    let reparsing = Indexer::new(
        Parsers::new(2, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    );
    let mut scheduler = Scheduler::new(
        reparsing,
        Box::new(Clock::new()),
        Duration::from_secs(1),
        &metrics,
        &NoopTopicMetrics,
    );

    scheduler.discover(&mut topics);
    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    assert_eq!(lag(&metrics), [1, 5, 5]);
}

#[test]
fn an_end_a_batch_raised_is_what_a_failed_recovery_counts() {
    let mut topics = Trainings::new(Trainer::default());
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    let metrics = MemoryMetrics::new();
    let mut scheduler = polling(16, &Clock::new(), Duration::from_secs(1), &metrics);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    push(
        topics.logs.get_mut(&A).unwrap(),
        &stream(1, "a"),
        "lines",
        &["a6\n", "a7\n", "a8\n"],
    );
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert_eq!(lag(&metrics), [0, 0, 0]);

    let log = topics.logs.insert(A, MemoryLog::new(A)).unwrap();
    topics.insert(A, log);
    topics.trainer.unrecoverable.set(true);
    assert_eq!(scheduler.round(&mut topics, &Unwatched).failed.len(), 1);
    assert_eq!(lag(&metrics), [1, 8, 8]);
}

/// [`MemoryIndexes`] whose topics grow by a line at each reading of a log's
/// end, counting the readings.
struct Growing {
    topics: MemoryIndexes,
    ends: Rc<Cell<usize>>,
}

impl Indexes for Growing {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        self.topics.topics()
    }

    fn open(&mut self, topic: TopicId) -> Result<Indexing<'_>, StorageError> {
        self.topics.open(topic)
    }

    fn grown(&mut self, topic: TopicId) -> Result<bool, StorageError> {
        self.topics.grown(topic)
    }

    fn end(&mut self, topic: TopicId) -> Result<Lsn, StorageError> {
        self.ends.set(self.ends.get() + 1);
        let line = format!("grown {}\n", self.ends.get());
        push(
            self.topics.log_mut(topic).unwrap(),
            &stream(1, "a"),
            "lines",
            &[line],
        );
        self.topics.end(topic)
    }

    fn indexed(&mut self) -> Result<Vec<TopicId>, StorageError> {
        self.topics.indexed()
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.topics.remove(topic)
    }
}

/// A clock that moves on by a millisecond each time it is read.
struct Ticking(Cell<Instant>);

impl taipe_core::clock::Clock for Ticking {
    fn now(&self) -> Instant {
        let now = self.0.get() + Duration::from_millis(1);
        self.0.set(now);
        now
    }

    fn wall(&self) -> jiff::Timestamp {
        taipe_core::clock::Clock::wall(&SystemClock)
    }
}

#[test]
fn the_indexer_reads_the_log_ends_again_once_its_poll_has_passed() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1"]));
    let ends = Rc::new(Cell::new(0));
    let mut growing = Growing {
        topics,
        ends: Rc::clone(&ends),
    };
    let config = Config {
        poll: Duration::from_millis(1),
        ..Config::default()
    };
    let checks = Cell::new(0);
    run(
        &config,
        &mut growing,
        Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        &Unwatched,
        &|| {
            checks.set(checks.get() + 1);
            ends.get() >= 3 || checks.get() > 50
        },
        Box::new(Ticking(Cell::new(SystemClock.now()))),
        &MemoryMetrics::new(),
        &NoopTopicMetrics,
    );
    assert!(ends.get() >= 3, "{} readings", ends.get());
}

#[test]
fn a_running_indexer_serves_before_its_loop() {
    let mut topics = MemoryIndexes::default();
    let recorder = Recorder::default();
    let asked = std::cell::Cell::new(0);
    taipe_roles::indexer::run(
        &taipe_roles::indexer::Config {
            poll: Duration::ZERO,
            ..taipe_roles::indexer::Config::default()
        },
        &mut topics,
        Parsers::new(1, 1 << 20),
        &recorder,
        &|| {
            asked.set(asked.get() + 1);
            asked.get() > 2
        },
        Box::new(Clock(Rc::new(Cell::new(Instant::from_nanos(1))))),
        &*METRICS,
        &NoopTopicMetrics,
    );
    assert_eq!(recorder.served.get(), Some(0));
    assert_eq!(*recorder.beats.borrow(), [None, None]);
}

#[test]
fn indexer_reports_use_hex_topics_and_decimal_lsns() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2"]));
    let mut scheduler = scheduler(2);
    let log = reported::Log::start();
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    let logged = log.take();
    assert!(
        logged.contains(&format!("indexed topic={A} lsn=2")),
        "{logged}"
    );
    assert!(
        logged.contains(&format!("caught up topic={A} lsn=2")),
        "{logged}"
    );
    assert!(!logged.contains("TopicId("), "{logged}");
    assert!(!logged.contains("Lsn("), "{logged}");

    let mut damaged = Trainings::new(Trainer::default());
    damaged
        .damaged
        .insert(A, Damaged(log_of(A, &["a1", "a2", "a3"])));
    let mut scheduler = Clock::new().scheduler(16);
    scheduler.discover(&mut damaged);
    let log = reported::Log::start();
    scheduler.round(&mut damaged, &Unwatched);
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "the log no longer extends the index; recovering topic={A} lsn=2"
        )),
        "{logged}"
    );
    assert!(!logged.contains("TopicId("), "{logged}");
    assert!(!logged.contains("Lsn("), "{logged}");
}
