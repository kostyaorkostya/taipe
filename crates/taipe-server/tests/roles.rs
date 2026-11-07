use std::cell::Cell;
use std::fs;
use std::os::unix::net;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use compio::net::UnixStream;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{IndexRead, Indexer, Parsers, Step, Timestamp, Watch};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{
    self, Appended, Harness, IdentityId, Kept, LogRead, Lsn, ReadLimit, TopicId,
};
use taipe_core::registry::{Access, Capabilities, Change, Denied, PublicKey, RegistryWrite};
use taipe_core::search::{Interrupt, Query, Search};
use taipe_ipc::{BuildId, CANCEL_SLOTS, Cancels, Client};
use taipe_redact::Rule;
use taipe_roles::acl::{self, Acl, AclError};
use taipe_roles::indexer::{Round, Scheduler, Unwatched};
use taipe_roles::ingest::{Append, Head, Ingest, LogError};
use taipe_roles::query::{self, Queries, ReadError, SearchError, Show};
use taipe_server::{
    AclConfig, Checkpoints, IndexerConfig, IngestConfig, QueryConfig, indexer, ingest,
};
use taipe_sqlite::{
    SqliteIndexReader, SqliteIndexes, SqliteLogs, SqliteReader, SqliteRegistry,
    SqliteRegistryReader, create_index, index_path, log_path,
};
use taipe_sys::SharedTable;
use tempfile::TempDir;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const BUILD: BuildId = BuildId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

fn lines(log: &mut dyn log::LogWrite, path: &str, lines: &[&str]) {
    let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
    push(log, &stream(1, path), "lines", &lines);
}

fn lines_indexer() -> Indexer {
    Indexer::new(
        Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    )
}

fn ingest_config() -> taipe_roles::ingest::Config {
    taipe_roles::ingest::Config {
        rules: vec![Rule::new("test-token", "TOKEN[A-Z]{8,32}")],
        sync: Duration::from_millis(10),
    }
}

fn register(data: &Path, topic: TopicId) -> SqliteRegistry {
    let mut registry = SqliteRegistry::open(data).unwrap();
    let change = Change::CreateTopic {
        id: topic,
        name: format!("{topic:?}"),
    };
    registry.apply(change, Timestamp(0)).unwrap();
    registry
}

async fn eventually(mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        compio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

fn wal_len(database: &Path) -> u64 {
    let mut wal = database.as_os_str().to_owned();
    wal.push("-wal");
    fs::metadata(wal).map_or(0, |wal| wal.len())
}

#[compio::test]
async fn ingest_stores_appends_in_sqlite_and_checkpoints_them() {
    let data = TempDir::new().unwrap();
    register(data.path(), TOPIC);
    let config = IngestConfig {
        data: data.path().to_owned(),
        checkpoints: Checkpoints {
            wal_limit: 0,
            every: Duration::from_millis(10),
        },
        ingest: ingest_config(),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || ingest(config, &mut theirs, BUILD, MAX_FRAME));
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let append = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code"),
        vec![log::Line::Whole("one\n".into())],
    );
    let appended = client
        .call(Append {
            topic: TOPIC,
            stream: stream(1, "a.jsonl"),
            append,
        })
        .await
        .unwrap();
    assert!(matches!(appended, Ok(Appended::Committed(_))));
    let path = log_path(data.path(), TOPIC);
    let deadline = Instant::now() + Duration::from_secs(10);
    while wal_len(&path) > 0 && Instant::now() < deadline {
        compio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(wal_len(&path), 0);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
    let stored = SqliteReader::open(&path)
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap();
    assert_eq!(stored[0].kept, Kept::Whole("one\n".into()));
}

#[compio::test]
async fn ingest_creates_and_removes_logs_as_the_registry_says() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let config = IngestConfig {
        data: data.path().to_owned(),
        checkpoints: Checkpoints::default(),
        ingest: ingest_config(),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || ingest(config, &mut theirs, BUILD, MAX_FRAME));
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);
    let path = log_path(data.path(), TOPIC);
    assert!(eventually(|| path.is_file()).await);

    let unknown = client
        .call(Head {
            topic: OTHER,
            stream: stream(1, "a.jsonl"),
        })
        .await
        .unwrap();
    assert_eq!(unknown, Err(LogError::UnknownTopic));
    registry
        .apply(
            Change::CreateTopic {
                id: OTHER,
                name: "other".into(),
            },
            Timestamp(1),
        )
        .unwrap();
    let found = client
        .call(Head {
            topic: OTHER,
            stream: stream(1, "a.jsonl"),
        })
        .await
        .unwrap();
    assert_eq!(found, Ok(None));

    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(2))
        .unwrap();
    assert!(eventually(|| !path.exists()).await);
    let refused = client
        .call(Head {
            topic: TOPIC,
            stream: stream(1, "a.jsonl"),
        })
        .await
        .unwrap();
    assert_eq!(refused, Err(LogError::UnknownTopic));
    assert!(log_path(data.path(), OTHER).is_file());

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[compio::test]
async fn query_searches_and_shows_from_sqlite() {
    let data = TempDir::new().unwrap();
    lines(
        SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
        "a",
        &["alpha6", "alpha7", "alpha8"],
    );
    let log = SqliteReader::open(log_path(data.path(), TOPIC)).unwrap();
    let mut index = create_index(data.path(), TOPIC).unwrap();
    let indexer = lines_indexer();
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    drop((log, index));

    let config = QueryConfig {
        data: data.path().to_owned(),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let table = SharedTable::create(CANCEL_SLOTS).unwrap();
    let theirs_cancels = Cancels::new(SharedTable::map(&table, CANCEL_SLOTS).unwrap());
    let server = thread::spawn(move || {
        taipe_server::query(config, &mut theirs, &theirs_cancels, BUILD, MAX_FRAME)
    });
    let (client, driver) = Client::<Queries>::connect_cancellable(
        UnixStream::from_std(ours).unwrap(),
        Cancels::new(SharedTable::map(&table, CANCEL_SLOTS).unwrap()),
        BUILD,
        MAX_FRAME,
    )
    .await
    .unwrap();
    let driver = compio::runtime::spawn(driver);

    let search = |topic| query::Search {
        topic,
        query: Query {
            terms: vec!["alpha7".to_owned()],
            ..Query::default()
        },
    };
    let page = client.call(search(TOPIC)).await.unwrap().unwrap();
    let shown = client
        .call(Show {
            topic: TOPIC,
            entry: page.hits[0].entry,
            before: 1,
            after: 1,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(shown.len(), 3);
    assert_eq!(
        client.call(search(OTHER)).await.unwrap(),
        Err(SearchError::Read(ReadError::UnknownTopic))
    );

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

/// Runs rounds until no topic has work.
fn settle(scheduler: &mut Scheduler, topics: &mut SqliteIndexes) {
    assert!(scheduler.discover(topics).failed.is_empty());
    loop {
        let Round { worked, failed, .. } = scheduler.round(topics, &Unwatched);
        assert!(failed.is_empty(), "{failed:?}");
        if !worked {
            return;
        }
    }
}

#[test]
fn sqlite_indexes_are_built_and_follow_their_logs() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    let log = logs.create(TOPIC).unwrap();
    lines(log, "a", &["first line"]);
    let mut topics = SqliteIndexes::new(data.path());
    let mut scheduler = Scheduler::new(lines_indexer());

    settle(&mut scheduler, &mut topics);
    assert!(!scheduler.round(&mut topics, &Unwatched).worked);
    lines(log, "a", &["second line"]);
    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    settle(&mut scheduler, &mut topics);
    drop(topics);

    let index = SqliteIndexReader::open(index_path(data.path(), TOPIC)).unwrap();
    assert_eq!(index.position().unwrap().lsn, Lsn(2));
}

#[test]
fn sqlite_indexes_go_once_their_logs_are_removed() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    lines(logs.create(TOPIC).unwrap(), "a", &["first line"]);
    lines(logs.create(OTHER).unwrap(), "a", &["other line"]);
    let mut topics = SqliteIndexes::new(data.path());
    let mut scheduler = Scheduler::new(lines_indexer());
    settle(&mut scheduler, &mut topics);
    assert!(index_path(data.path(), TOPIC).is_file());

    log::Logs::remove(&mut logs, TOPIC).unwrap();
    let round = scheduler.discover(&mut topics);
    assert_eq!(round.removed, [TOPIC]);
    assert!(!index_path(data.path(), TOPIC).exists());
    assert!(index_path(data.path(), OTHER).is_file());
    settle(&mut scheduler, &mut topics);
    assert!(!index_path(data.path(), TOPIC).exists());
}

/// Renames the directory of the database at `path` to its staging name, as
/// a removal cut short between its two steps leaves it.
fn interrupt_removal(path: &Path) -> PathBuf {
    let dir = path.parent().unwrap();
    let mut staged = std::ffi::OsString::from(".");
    staged.push(dir.file_name().unwrap());
    let staged = dir.with_file_name(staged);
    fs::rename(dir, &staged).unwrap();
    staged
}

#[test]
fn a_log_removal_cut_short_is_finished_by_the_next_sync() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let mut logs = SqliteLogs::new(data.path());
    lines(logs.create(TOPIC).unwrap(), "a", &["line"]);
    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    let staged = interrupt_removal(&log_path(data.path(), TOPIC));

    let mut reader = SqliteRegistryReader::new(data.path());
    let mut worker =
        taipe_roles::ingest::Worker::new(&mut logs, &mut reader, ingest_config()).unwrap();
    let synced = worker.sync();
    assert!(synced.failed.is_empty(), "{:?}", synced.failed);
    assert!(!staged.exists());
}

#[test]
fn an_index_removal_cut_short_is_finished_by_the_next_discovery() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    lines(logs.create(TOPIC).unwrap(), "a", &["line"]);
    let mut topics = SqliteIndexes::new(data.path());
    let mut scheduler = Scheduler::new(lines_indexer());
    settle(&mut scheduler, &mut topics);
    drop(topics);
    log::Logs::remove(&mut logs, TOPIC).unwrap();
    let staged = interrupt_removal(&index_path(data.path(), TOPIC));

    let mut topics = SqliteIndexes::new(data.path());
    let round = Scheduler::new(lines_indexer()).discover(&mut topics);
    assert_eq!(round.removed, [TOPIC]);
    assert!(!staged.exists());
}

#[test]
fn the_indexer_indexes_claude_code_transcripts_until_stopped() {
    let data = TempDir::new().unwrap();
    push(
        SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
        &stream(1, "s.jsonl"),
        taipe_parsers::CLAUDE_CODE,
        &[concat!(
            r#"{"type":"user","uuid":"u1","sessionId":"s1","timestamp":"2026-01-01T00:00:00Z","#,
            r#""message":{"role":"user","content":"where is the needle"}}"#,
            "\n"
        )],
    );
    let config: IndexerConfig = toml::from_str(&format!(
        "data = {:?}\n[indexer]\npoll = \"1ms\"\n",
        data.path()
    ))
    .unwrap();
    let checks = Cell::new(0);
    indexer(&config, &Unwatched, &|| {
        checks.set(checks.get() + 1);
        checks.get() > 20
    })
    .unwrap();

    let index = SqliteIndexReader::open(index_path(data.path(), TOPIC)).unwrap();
    let page = index
        .search(
            &Query {
                terms: vec!["needle".to_owned()],
                ..Query::default()
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    assert_eq!(page.hits.len(), 1);
}

#[test]
fn ingest_refuses_a_sync_interval_of_zero() {
    let data = TempDir::new().unwrap();
    let config = IngestConfig {
        data: data.path().to_owned(),
        checkpoints: Checkpoints::default(),
        ingest: taipe_roles::ingest::Config {
            sync: Duration::ZERO,
            ..ingest_config()
        },
    };
    let (_ours, mut theirs) = net::UnixStream::pair().unwrap();
    assert!(matches!(
        ingest(config, &mut theirs, BUILD, MAX_FRAME),
        Err(taipe_server::RunError::ZeroSync)
    ));
}

#[test]
fn configs_keep_storage_apart_from_each_role() {
    let ingest: IngestConfig = toml::from_str(
        r#"
        data = "/var/lib/taipe"

        [checkpoints]
        every = "250ms"

        [[ingest.rules]]
        id = "test-token"
        regex = "TOKEN[A-Z]{8,32}"
        "#,
    )
    .unwrap();
    assert_eq!(ingest.data, PathBuf::from("/var/lib/taipe"));
    assert_eq!(ingest.checkpoints.every, Duration::from_millis(250));
    assert_eq!(ingest.checkpoints.wal_limit, 64 << 20);
    assert_eq!(ingest.ingest.rules.len(), 1);

    let indexer: IndexerConfig = toml::from_str(r#"data = "/var/lib/taipe""#).unwrap();
    assert_eq!(indexer.checkpoints.every, Duration::from_secs(1));
    assert_eq!(indexer.indexer.poll, Duration::from_millis(250));

    let query: QueryConfig = toml::from_str(r#"data = "/var/lib/taipe""#).unwrap();
    assert_eq!(query.data, PathBuf::from("/var/lib/taipe"));
    assert!(toml::from_str::<QueryConfig>("data = \"/x\"\n[checkpoints]\n").is_err());
}

#[compio::test]
async fn an_acl_server_answers_from_the_control_database_as_it_changes() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let writer = IdentityId([7; 16]);
    let key = PublicKey([7; 32]);
    registry
        .apply(
            Change::AddIdentity {
                id: writer,
                name: "collector".into(),
                key,
                capabilities: Capabilities {
                    write: true,
                    ..Capabilities::default()
                },
                topic: Some(TOPIC),
            },
            Timestamp(0),
        )
        .unwrap();
    let config = AclConfig {
        data: data.path().to_owned(),
        acl: acl::Config {
            accesses: vec![Access::Write],
            freshness: Duration::from_secs(120),
        },
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || taipe_server::acl(config, &mut theirs, BUILD, MAX_FRAME));
    let (client, driver) =
        Client::<Acl>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let hello = acl::Hello {
        key,
        timestamp: jiff::Timestamp::now(),
    };
    assert_eq!(client.call(hello).await.unwrap(), Ok(writer));
    let write = acl::Authorize {
        identity: writer,
        access: Access::Write,
    };
    assert_eq!(client.call(write.clone()).await.unwrap(), Ok(TOPIC));
    registry
        .apply(Change::RevokeIdentity { id: writer }, Timestamp(1))
        .unwrap();
    assert_eq!(
        client.call(write).await.unwrap(),
        Err(AclError::Denied(Denied::Revoked))
    );

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}
