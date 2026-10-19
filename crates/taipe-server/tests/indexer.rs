use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::time::Duration;

use taipe_core::index::conformance::Lines;
use taipe_core::index::{
    IndexError, IndexRead, Indexer, Indexes, Indexing, MemoryIndexes, Parsers, Skips,
};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{Harness, Lsn, MemoryLog, ReadLimit, StorageError, TopicId};
use taipe_core::search::{Query, Search};
use taipe_server::indexer::{Config, Round, Scheduler, Unwatched, Watchdog, run};
use taipe_sqlite::{SqliteIndexReader, SqliteIndexes, SqliteLogs, index_path};
use tempfile::TempDir;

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

fn scheduler(batch: usize) -> Scheduler {
    Scheduler::new(Indexer::new(
        Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(batch),
    ))
}

#[derive(Default)]
struct Recorder {
    beats: RefCell<Vec<Option<(TopicId, Lsn)>>>,
    skips: BTreeMap<TopicId, Skips>,
}

impl Watchdog for Recorder {
    fn beat(&self, parsing: Option<(TopicId, Lsn)>) {
        self.beats.borrow_mut().push(parsing);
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
fn every_topic_with_work_gets_a_batch_in_turn() {
    let mut topics = MemoryIndexes::default();
    topics.insert(A, log_of(A, &["a1", "a2", "a3", "a4", "a5"]));
    topics.insert(B, log_of(B, &["b1", "b2", "b3"]));
    let watchdog = Recorder::default();

    assert!(settle(&mut scheduler(2), &mut topics, &watchdog).is_empty());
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
    assert_eq!(
        texts(&topics, A),
        [
            "a1",
            "taipe skipped this entry after it crashed the indexer",
            "a3"
        ]
    );
    assert!(!watchdog.beats.into_inner().contains(&Some((A, Lsn(2)))));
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
fn sqlite_topics_are_indexed_and_grow() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    let log = logs.create(A).unwrap();
    push(log, &stream(1, "a"), "lines", &["first line\n"]);
    let mut topics = SqliteIndexes::new(data.path());
    let mut scheduler = scheduler(16);

    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    assert!(!scheduler.round(&mut topics, &Unwatched).worked);
    push(log, &stream(1, "a"), "lines", &["second line\n"]);
    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    assert!(settle(&mut scheduler, &mut topics, &Unwatched).is_empty());
    drop(topics);

    let index = SqliteIndexReader::open(index_path(data.path(), A)).unwrap();
    assert_eq!(index.position().unwrap().lsn, Lsn(2));
}

#[test]
fn run_indexes_claude_code_transcripts_until_stopped() {
    let data = TempDir::new().unwrap();
    push(
        SqliteLogs::new(data.path()).create(A).unwrap(),
        &stream(1, "s.jsonl"),
        taipe_parsers::CLAUDE_CODE,
        &[concat!(
            r#"{"type":"user","uuid":"u1","sessionId":"s1","timestamp":"2026-01-01T00:00:00Z","#,
            r#""message":{"role":"user","content":"where is the needle"}}"#,
            "\n"
        )],
    );
    let config = Config {
        data: data.path().to_owned(),
        batch_entries: 16,
        batch_bytes: 1 << 20,
        poll: Duration::from_millis(1),
        wal_limit: 64 << 20,
        checkpoint_every: Duration::from_secs(1),
    };
    let checks = Cell::new(0);
    run(&config, &Unwatched, &|| {
        checks.set(checks.get() + 1);
        checks.get() > 20
    })
    .unwrap();

    let index = SqliteIndexReader::open(index_path(data.path(), A)).unwrap();
    let page = index
        .search(&Query {
            terms: vec!["needle".to_owned()],
            ..Query::default()
        })
        .unwrap();
    assert_eq!(page.hits.len(), 1);
}

#[test]
fn the_config_reads_times_with_their_units() {
    let config: Config = toml::from_str(
        r#"
        data = "/var/lib/taipe"
        poll = "250ms"
        checkpoint_every = "PT2S"
        "#,
    )
    .unwrap();
    assert_eq!(config.poll, Duration::from_millis(250));
    assert_eq!(config.checkpoint_every, Duration::from_secs(2));

    let defaults: Config = toml::from_str(r#"data = "/var/lib/taipe""#).unwrap();
    assert_eq!(defaults.poll, Duration::from_millis(250));
    assert_eq!(defaults.checkpoint_every, Duration::from_secs(1));

    for refused in [r#"poll = "-1s""#, "poll = 250"] {
        let toml = format!("data = \"/var/lib/taipe\"\n{refused}");
        assert!(toml::from_str::<Config>(&toml).is_err(), "{refused}");
    }
}
