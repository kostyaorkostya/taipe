use std::os::unix::net;
use std::thread;

use compio::net::UnixStream;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{IndexWrite, Indexer, MemoryIndex, Parsers, Step};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{Digest, Entry, Harness, Kept, LogRead, Lsn, MemoryLog, ReadLimit, TopicId};
use taipe_core::search::{EntryRef, MemoryReaders, Query};
use taipe_ipc::{BuildId, Client};
use taipe_server::query::{
    Config, Queries, ReadError, Search, SearchError, Service, Show, ShowError, Worker, run,
};
use taipe_sqlite::{SqliteIndex, SqliteLogs, SqliteReader, index_path, log_path};
use tempfile::TempDir;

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
    while let Step::Indexed(_) = indexer.step(log, index).unwrap() {}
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
    let page = worker.search(search(&[term])).unwrap();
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
    let page = worker.search(search(&["alpha5"])).unwrap();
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
        worker.search(unknown),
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
        worker.search(search(&["alpha5"])),
        Err(SearchError::NotIndexed)
    );

    let mut indexed = self::readers(STREAMS, true);
    let entry = hit(&mut Worker::new(&mut indexed), "alpha5");
    assert_eq!(texts(&worker.show(show(entry, 0, 0)).unwrap()), ["alpha5"]);
}

#[test]
fn an_invalid_query_is_refused_with_its_reason() {
    let mut readers = readers(STREAMS, true);
    let refused = Worker::new(&mut readers).search(search(&[""]));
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
        Worker::new(&mut readers).serve(&mut theirs, BUILD, MAX_FRAME)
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

#[compio::test]
async fn run_searches_and_shows_from_sqlite() {
    let data = TempDir::new().unwrap();
    fill(SqliteLogs::new(data.path()).create(TOPIC).unwrap(), STREAMS);
    index_into(
        &SqliteReader::open(log_path(data.path(), TOPIC)).unwrap(),
        &mut SqliteIndex::open(index_path(data.path(), TOPIC)).unwrap(),
    );
    let config = Config {
        data: data.path().to_owned(),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || run(config, &mut theirs, BUILD, MAX_FRAME));
    let (client, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let page = client.call(search(&["alpha7"])).await.unwrap().unwrap();
    assert_eq!(page.hits.len(), 1);
    let shown = client
        .call(show(page.hits[0].entry, 1, 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(texts(&shown), ["alpha6", "alpha7", "alpha8"]);
    let mut unknown = search(&["alpha7"]);
    unknown.topic = OTHER;
    assert_eq!(
        client.call(unknown).await.unwrap(),
        Err(SearchError::Read(ReadError::UnknownTopic))
    );

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}
