use std::ops::Range;
use std::os::unix::net;

use bytes::Bytes;
use std::thread;
use std::time::{Duration, Instant};

use compio::net::UnixStream;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{Header, IndexWrite, Indexer, MemoryIndex, Parsers, Step, Watch};
use taipe_core::log::conformance::{push, restart, stream};
use taipe_core::log::{
    self, Digest, Entry, Harness, Kept, Line, LogRead, LogWrite, Lsn, MemoryLog, ReadLimit,
    StorageError, StreamId, TopicId, Unredacted,
};
use taipe_core::search::{self, EntryRef, Interrupt, MemoryReaders, Query, Readers};
use taipe_ipc::{BuildId, Cancels, Client, Error, Unanswered};
use taipe_roles::query::{
    Queries, ReadError, Search, SearchError, Service, Show, ShowError, Worker,
};

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const BUILD: BuildId = BuildId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

fn fill(log: &mut dyn taipe_core::log::LogWrite, streams: &[(&str, &[&str])]) {
    for (path, lines) in streams {
        let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
        push(log, &stream(1, path), "lines", &lines);
    }
}

fn index_into(log: &dyn LogRead, index: &mut dyn IndexWrite) {
    let indexer = Indexer::new(
        Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    );
    indexer.recover(log, index).unwrap();
    while let Step::Indexed(_) = indexer.step(log, index, Watch::NONE).unwrap() {}
}

fn readers(streams: &[(&str, &[&str])], indexed: bool) -> MemoryReaders {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, streams);
    let index = indexed.then(|| {
        let mut index = MemoryIndex::new();
        index_into(&log, &mut index);
        index
    });
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, index);
    readers
}

fn search(terms: &[&str]) -> Search {
    Search {
        topic: TOPIC,
        query: Query {
            terms: terms.iter().map(|&term| term.to_owned()).collect(),
            ..Query::default()
        },
    }
}

fn show(entry: EntryRef, before: u64, after: u64) -> Show {
    Show {
        topic: TOPIC,
        entry,
        before,
        after,
    }
}

fn texts(entries: &[Entry]) -> Vec<String> {
    entries
        .iter()
        .map(|entry| match &entry.kept {
            Kept::Whole(bytes) => String::from_utf8(bytes.to_vec())
                .unwrap()
                .trim_end()
                .to_owned(),
            Kept::Stub { .. } => panic!("test lines are whole"),
        })
        .collect()
}

fn hit(worker: &mut Worker<'_>, term: &str) -> EntryRef {
    let page = worker.search(search(&[term]), &Interrupt::NEVER).unwrap();
    assert_eq!(page.hits.len(), 1, "{term}");
    page.hits[0].entry
}

const STREAMS: &[(&str, &[&str])] = &[
    (
        "a",
        &[
            "alpha0", "alpha1", "alpha2", "alpha3", "alpha4", "alpha5", "alpha6", "alpha7",
            "alpha8", "alpha9",
        ],
    ),
    ("b", &["beta0", "beta1", "beta2"]),
];

#[test]
fn search_finds_what_the_index_holds() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let page = worker
        .search(search(&["alpha5"]), &Interrupt::NEVER)
        .unwrap();
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].snippet.text, "alpha5");
    assert_eq!(page.at, Lsn(13));
}

#[test]
fn a_topic_without_a_log_is_refused() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let mut unknown = search(&["alpha5"]);
    unknown.topic = OTHER;
    let entry = hit(&mut worker, "alpha5");

    assert_eq!(
        worker.search(unknown, &Interrupt::NEVER),
        Err(SearchError::Read(ReadError::UnknownTopic))
    );
    let mut unknown = show(entry, 0, 0);
    unknown.topic = OTHER;
    assert_eq!(
        worker.show(unknown),
        Err(ShowError::Read(ReadError::UnknownTopic))
    );
}

#[test]
fn a_topic_not_indexed_yet_refuses_search_but_shows_entries() {
    let mut readers = readers(STREAMS, false);
    let mut worker = Worker::new(&mut readers);
    assert_eq!(
        worker.search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::NotIndexed)
    );

    let mut indexed = self::readers(STREAMS, true);
    let entry = hit(&mut Worker::new(&mut indexed), "alpha5");
    assert_eq!(texts(&worker.show(show(entry, 0, 0)).unwrap()), ["alpha5"]);
}

#[test]
fn an_invalid_query_is_refused_with_its_reason() {
    let mut readers = readers(STREAMS, true);
    let refused = Worker::new(&mut readers).search(search(&[""]), &Interrupt::NEVER);
    assert!(
        matches!(&refused, Err(SearchError::Invalid(reason)) if reason.contains("empty")),
        "{refused:?}"
    );
}

#[test]
fn show_gives_the_entry_with_context_from_its_own_stream() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);

    let a5 = hit(&mut worker, "alpha5");
    assert_eq!(
        texts(&worker.show(show(a5, 2, 3)).unwrap()),
        ["alpha3", "alpha4", "alpha5", "alpha6", "alpha7", "alpha8"]
    );
    let a1 = hit(&mut worker, "alpha1");
    assert_eq!(
        texts(&worker.show(show(a1, 5, 0)).unwrap()),
        ["alpha0", "alpha1"]
    );
    let b1 = hit(&mut worker, "beta1");
    assert_eq!(
        texts(&worker.show(show(b1, 50, 50)).unwrap()),
        ["beta0", "beta1", "beta2"]
    );
}

#[test]
fn show_refuses_a_reference_the_log_does_not_hold() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let a5 = hit(&mut worker, "alpha5");

    let wrong_chain = EntryRef {
        topic_chain: Digest::of(b"another history"),
        ..a5
    };
    let past_the_end = EntryRef { lsn: Lsn(99), ..a5 };
    let before_the_first = EntryRef {
        lsn: Lsn(0),
        topic_chain: TOPIC.seed(),
    };
    for stale in [wrong_chain, past_the_end, before_the_first] {
        assert_eq!(
            worker.show(show(stale, 0, 0)),
            Err(ShowError::Stale),
            "{stale:?}"
        );
    }
}

fn reference(log: &MemoryLog, lsn: u64) -> EntryRef {
    let entry = &log.read(Lsn(lsn), ReadLimit::entries(1)).unwrap()[0];
    EntryRef {
        lsn: entry.lsn,
        topic_chain: entry.topic_chain,
    }
}

fn worker_over(log: MemoryLog, index: Option<MemoryIndex>) -> MemoryReaders {
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, index);
    readers
}

#[test]
fn show_context_skips_the_streams_in_between() {
    let mut log = MemoryLog::new(TOPIC);
    for n in 0..5 {
        push(&mut log, &stream(1, "a"), "lines", &[format!("alpha{n}\n")]);
        push(&mut log, &stream(1, "b"), "lines", &[format!("beta{n}\n")]);
    }
    let alpha2 = reference(&log, 5);

    let mut readers = worker_over(log, None);
    assert_eq!(
        texts(&Worker::new(&mut readers).show(show(alpha2, 1, 1)).unwrap()),
        ["alpha1", "alpha2", "alpha3"]
    );
}

#[test]
fn show_context_stays_within_its_generation() {
    let mut log = MemoryLog::new(TOPIC);
    push(
        &mut log,
        &stream(1, "a"),
        "lines",
        &["alpha0\n", "alpha1\n"],
    );
    restart(
        &mut log,
        &stream(1, "a"),
        "lines",
        &["alpha2\n", "alpha3\n"],
    );
    let alpha2 = reference(&log, 3);

    let mut readers = worker_over(log, None);
    assert_eq!(
        texts(&Worker::new(&mut readers).show(show(alpha2, 5, 5)).unwrap()),
        ["alpha2", "alpha3"]
    );
}

#[test]
fn show_gives_a_stub_as_kept() {
    let mut log = MemoryLog::new(TOPIC);
    let line = b"{\"long\":\"................\"}\n";
    let stub = Line::Stub {
        prefix: Bytes::from_static(b"{\"long\""),
        suffix: Bytes::from_static(b"\"}\n"),
        len: line.len() as u64,
        digest: Digest::of(line),
    };
    let append = log::Append::continuing(log::Head::empty(0), Harness::from("lines"), vec![stub]);
    log.append(&stream(1, "a"), append, &Unredacted).unwrap();
    let entry = reference(&log, 1);

    let mut readers = worker_over(log, None);
    let shown = Worker::new(&mut readers).show(show(entry, 0, 0)).unwrap();
    assert_eq!(
        shown[0].kept,
        Kept::Stub {
            prefix: Bytes::from_static(b"{\"long\""),
            suffix: Bytes::from_static(b"\"}\n"),
        }
    );
}

#[test]
fn an_index_of_another_topic_refuses_search_but_not_show() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            seed: OTHER.seed(),
            parsers: 1,
        })
        .unwrap();
    let alpha5 = reference(&log, 6);

    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(&mut readers);
    assert!(matches!(
        worker.search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::Read(ReadError::Storage(reason))) if reason.contains("another topic")
    ));
    assert_eq!(texts(&worker.show(show(alpha5, 0, 0)).unwrap()), ["alpha5"]);
}

/// A log rolled back between `show`'s two reads: entries read one by one come
/// from `before`, a stream's from `after`.
struct RolledBack {
    before: MemoryLog,
    after: MemoryLog,
}

impl LogRead for RolledBack {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        self.before.read(from, limit)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError> {
        self.after.read_stream(stream, generation, seqs)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.before.topic_chain(lsn)
    }
}

impl Readers for RolledBack {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(self))
    }

    fn search(&mut self, _: TopicId) -> Result<Option<&dyn search::Search>, StorageError> {
        Ok(None)
    }
}

#[test]
fn show_refuses_an_entry_the_log_replaced_while_it_read() {
    let mut before = MemoryLog::new(TOPIC);
    push(
        &mut before,
        &stream(1, "a"),
        "lines",
        &["x0\n", "x1\n", "x2\n"],
    );
    let mut after = MemoryLog::new(TOPIC);
    push(
        &mut after,
        &stream(1, "a"),
        "lines",
        &["x0\n", "rewritten\n", "x2\n"],
    );
    let x1 = reference(&before, 2);

    let mut rolled_back = RolledBack { before, after };
    assert_eq!(
        Worker::new(&mut rolled_back).show(show(x1, 1, 1)),
        Err(ShowError::Stale)
    );
}

#[test]
fn an_index_without_a_header_is_not_searched_yet() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);

    let mut readers = worker_over(log, Some(MemoryIndex::new()));
    assert_eq!(
        Worker::new(&mut readers).search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::NotIndexed)
    );
}

#[test]
fn show_refuses_more_context_than_the_cap() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let a5 = hit(&mut worker, "alpha5");
    assert!(matches!(
        worker.show(show(a5, 51, 0)),
        Err(ShowError::Invalid(_))
    ));
    assert!(matches!(
        worker.show(show(a5, 0, 51)),
        Err(ShowError::Invalid(_))
    ));
}

#[compio::test]
async fn search_and_show_answer_over_the_channel() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut readers = readers(STREAMS, true);
        Worker::new(&mut readers).serve(&mut theirs, None, BUILD, MAX_FRAME)
    });
    let (client, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let page = client.call(search(&["beta2"])).await.unwrap().unwrap();
    let shown = client
        .call(show(page.hits[0].entry, 1, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(texts(&shown), ["beta1", "beta2"]);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[test]
fn an_interrupted_search_is_refused_as_interrupted() {
    let mut readers = readers(STREAMS, true);
    assert_eq!(
        Worker::new(&mut readers).search(search(&["alpha5"]), &Interrupt::NEVER.or_when(|| true)),
        Err(SearchError::Interrupted)
    );
}

#[compio::test]
async fn a_search_past_its_deadline_is_unanswered_and_the_next_answered() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let cancels = Cancels::local();
    let server = thread::spawn({
        let cancels = cancels.clone();
        move || {
            let mut readers = readers(STREAMS, true);
            Worker::new(&mut readers).serve(&mut theirs, Some(&cancels), BUILD, MAX_FRAME)
        }
    });
    let (client, driver) = Client::<Queries>::connect_cancellable(
        UnixStream::from_std(ours).unwrap(),
        cancels,
        BUILD,
        MAX_FRAME,
    )
    .await
    .unwrap();
    let driver = compio::runtime::spawn(driver);

    let passed = Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    assert!(matches!(
        client.call_by(search(&["beta2"]), passed).await,
        Err(Error::Unanswered(Unanswered::Expired))
    ));
    let later = Instant::now() + Duration::from_secs(60);
    let page = client
        .call_by(search(&["beta2"]), later)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.hits.len(), 1);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}
