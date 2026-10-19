use std::ffi::OsString;
use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use compio::net::UnixStream;
use taipe_core::log::{
    self, Appended, Corrupt, Digest, Entry, Harness, IdentityId, Kept, Line, LogRead, LogWrite,
    Logs, Lsn, MemoryLogs, PLACEHOLDER, ReadLimit, StorageError, StreamId, TopicId,
};
use taipe_ipc::{BuildId, Client};
use taipe_redact::Rule;
use taipe_server::ingest::{
    Append, AppendError, Config, Head, Ingest, LogError, Service, Worker, run,
};
use taipe_sqlite::{SqliteLogs, SqliteReader, log_path};
use tempfile::TempDir;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const BUILD: BuildId = BuildId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

fn rules() -> Vec<Rule> {
    vec![Rule::new("test-token", "TOKEN[A-Z]{8,32}")]
}

fn memory(topics: &[TopicId]) -> MemoryLogs {
    let mut logs = MemoryLogs::default();
    for &topic in topics {
        logs.create(topic);
    }
    logs
}

fn stream(path: &str) -> StreamId {
    StreamId::new(IdentityId(1), path)
}

fn after(head: log::Head, text: &[&str]) -> log::Append {
    let lines = text
        .iter()
        .map(|line| Line::Whole(Bytes::copy_from_slice(line.as_bytes())))
        .collect();
    log::Append::continuing(head, Harness::from("claude-code"), lines)
}

fn append(topic: TopicId, stream: &StreamId, append: log::Append) -> Append {
    Append {
        topic,
        stream: stream.clone(),
        append,
    }
}

fn head(topic: TopicId, stream: &StreamId) -> Head {
    Head {
        topic,
        stream: stream.clone(),
    }
}

fn committed(appended: Result<Appended, AppendError>) -> log::Head {
    match appended {
        Ok(Appended::Committed(head)) => head,
        other => panic!("not committed: {other:?}"),
    }
}

fn entries(logs: &MemoryLogs, topic: TopicId) -> Vec<Entry> {
    logs.get(topic)
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
}

#[test]
fn appends_continue_the_head_they_report() {
    let mut logs = memory(&[TOPIC]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(worker.head(head(TOPIC, &stream)), Ok(None));
    let first = committed(worker.append(append(
        TOPIC,
        &stream,
        after(log::Head::empty(0), &["one\n", "two\n"]),
    )));
    assert_eq!(worker.head(head(TOPIC, &stream)), Ok(Some(first)));
    let second = committed(worker.append(append(TOPIC, &stream, after(first, &["three\n"]))));
    assert_eq!((second.seq, second.end), (3, 14));
}

#[test]
fn a_resend_is_a_duplicate_and_a_stale_append_a_conflict() {
    let mut logs = memory(&[TOPIC]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    let stream = stream("a.jsonl");
    let sent = after(log::Head::empty(0), &["one\n"]);
    let head = committed(worker.append(append(TOPIC, &stream, sent.clone())));

    assert_eq!(
        worker.append(append(TOPIC, &stream, sent)),
        Ok(Appended::Duplicate(head))
    );
    let mut stale = after(head, &["two\n"]);
    stale.start += 1;
    assert_eq!(
        worker.append(append(TOPIC, &stream, stale)),
        Ok(Appended::Conflict(head))
    );
}

#[test]
fn a_corrupt_append_is_refused() {
    let mut logs = memory(&[TOPIC]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    let mut corrupt = after(log::Head::empty(0), &["one\n"]);
    let computed = corrupt.after;
    corrupt.after = Digest::of(b"something else");

    assert_eq!(
        worker.append(append(TOPIC, &stream("a.jsonl"), corrupt.clone())),
        Err(AppendError::Corrupt(Corrupt {
            claimed: corrupt.after,
            computed,
        }))
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_topic_without_a_log_is_refused() {
    let mut logs = memory(&[]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.head(head(TOPIC, &stream)),
        Err(LogError::UnknownTopic)
    );
    assert_eq!(
        worker.append(append(
            TOPIC,
            &stream,
            after(log::Head::empty(0), &["one\n"])
        )),
        Err(AppendError::Log(LogError::UnknownTopic))
    );
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

struct Broken;

impl Logs for Broken {
    fn log(&mut self, _: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }
}

#[test]
fn storage_failures_reach_the_caller() {
    let mut broken = Broken;
    let mut worker = Worker::new(&mut broken, rules()).unwrap();
    let stream = stream("a.jsonl");
    let failed = LogError::Storage("the disk is gone".to_owned());

    assert_eq!(worker.head(head(TOPIC, &stream)), Err(failed.clone()));
    assert_eq!(
        worker.append(append(
            TOPIC,
            &stream,
            after(log::Head::empty(0), &["one\n"])
        )),
        Err(AppendError::Log(failed))
    );
}

#[test]
fn topics_keep_their_entries_apart() {
    let mut logs = memory(&[TOPIC, OTHER]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    let stream = stream("a.jsonl");
    committed(worker.append(append(
        TOPIC,
        &stream,
        after(log::Head::empty(0), &["one\n"]),
    )));
    committed(worker.append(append(
        OTHER,
        &stream,
        after(log::Head::empty(0), &["two\n", "three\n"]),
    )));

    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
    assert_eq!(entries(&logs, OTHER).len(), 2);
}

#[test]
fn lines_are_redacted_before_they_are_stored() {
    let mut logs = memory(&[TOPIC]);
    let mut worker = Worker::new(&mut logs, rules()).unwrap();
    committed(worker.append(append(
        TOPIC,
        &stream("a.jsonl"),
        after(log::Head::empty(0), &["key TOKENABCDEFGH here\n"]),
    )));

    drop(worker);
    let stored = entries(&logs, TOPIC);
    let mut expected = b"key ".to_vec();
    expected.extend_from_slice(PLACEHOLDER);
    expected.extend_from_slice(b" here\n");
    assert!(stored[0].redacted);
    assert_eq!(stored[0].kept, Kept::Whole(Bytes::from(expected)));
}

#[test]
fn an_invalid_rule_is_refused_at_start() {
    let mut rules = rules();
    rules.push(Rule::new("short", "ab"));
    assert!(Worker::new(&mut MemoryLogs::default(), rules).is_err());
}

#[test]
fn the_config_reads_the_starting_rules_shape() {
    let config: Config = toml::from_str(
        r#"
        data = "/var/lib/taipe"

        [[rules]]
        id = "test-token"
        regex = "TOKEN[A-Z]{8,32}"
        "#,
    )
    .unwrap();
    assert_eq!(config.wal_limit, 64 << 20);
    assert_eq!(config.checkpoint_every, Duration::from_secs(1));
    assert_eq!(config.rules, rules());
}

type Served = thread::JoinHandle<(MemoryLogs, Result<(), taipe_ipc::Error>)>;

fn start(topics: &'static [TopicId]) -> (UnixStream, Served) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut logs = memory(topics);
        let served = Worker::new(&mut logs, rules())
            .unwrap()
            .serve(&mut theirs, BUILD, MAX_FRAME);
        (logs, served)
    });
    (UnixStream::from_std(ours).unwrap(), server)
}

#[compio::test]
async fn pipelined_appends_reach_the_log_in_the_order_sent() {
    let (stream_end, server) = start(&[TOPIC]);
    let (client, driver) = Client::<Ingest>::connect(stream_end, BUILD, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);

    let stream = stream("a.jsonl");
    let mut head = log::Head::empty(0);
    let mut replies = Vec::new();
    for n in 0..50 {
        let next = after(head, &[&format!("line {n}\n")]);
        head = log::Head {
            end: head.end + next.lines[0].len(),
            seq: head.seq + 1,
            chain: next.after,
            ..head
        };
        replies.push(client.call(append(TOPIC, &stream, next)));
    }
    for reply in replies {
        committed(reply.await.unwrap());
    }

    drop(client);
    driver.await.unwrap().unwrap();
    let (logs, served) = server.join().unwrap();
    served.unwrap();
    let stored = entries(&logs, TOPIC);
    assert_eq!(stored.len(), 50);
    assert!(
        stored
            .iter()
            .enumerate()
            .all(|(n, entry)| entry.kept == Kept::Whole(Bytes::from(format!("line {n}\n"))))
    );
}

#[compio::test]
async fn heads_and_appends_of_a_path_that_is_not_utf8_get_their_own_responses() {
    let (stream_end, server) = start(&[TOPIC]);
    let (client, driver) = Client::<Ingest>::connect(stream_end, BUILD, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);

    let path = OsString::from_vec(b"session-\xff.jsonl".to_vec());
    let stream = StreamId::new(IdentityId(1), path);
    let unknown = client.call(head(OTHER, &stream));
    let appended = client.call(append(
        TOPIC,
        &stream,
        after(log::Head::empty(0), &["one\n"]),
    ));
    let stored = client.call(head(TOPIC, &stream));

    assert_eq!(unknown.await.unwrap(), Err(LogError::UnknownTopic));
    let first = committed(appended.await.unwrap());
    assert_eq!(stored.await.unwrap(), Ok(Some(first)));

    drop(client);
    driver.await.unwrap().unwrap();
    let (logs, served) = server.join().unwrap();
    served.unwrap();
    assert_eq!(entries(&logs, TOPIC)[0].stream, stream);
}

fn wal_len(log: &Path) -> u64 {
    let mut wal = log.as_os_str().to_owned();
    wal.push("-wal");
    fs::metadata(wal).map_or(0, |wal| wal.len())
}

#[compio::test]
async fn run_stores_appends_in_sqlite_and_checkpoints_them() {
    let data = TempDir::new().unwrap();
    SqliteLogs::new(data.path()).create(TOPIC).unwrap();
    let config = Config {
        data: data.path().to_owned(),
        rules: rules(),
        wal_limit: 0,
        checkpoint_every: Duration::from_millis(10),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || run(config, &mut theirs, BUILD, MAX_FRAME));
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), BUILD, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let stream = stream("a.jsonl");
    committed(
        client
            .call(append(
                TOPIC,
                &stream,
                after(log::Head::empty(0), &["one\n"]),
            ))
            .await
            .unwrap(),
    );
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
    assert_eq!(stored.len(), 1);
}
