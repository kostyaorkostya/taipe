use std::ffi::OsString;
use std::fs;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net;
use std::path::Path;
use std::thread;

use bytes::Bytes;
use compio::net::UnixStream;
use taipe_core::log::{
    self, Appended, Corrupt, Digest, Entry, Harness, IdentityId, Kept, Line, LogRead, Lsn,
    PLACEHOLDER, ReadLimit, StreamId, TopicId,
};
use taipe_ipc::{BuildId, Client};
use taipe_redact::Rule;
use taipe_server::ingest::{
    Append, AppendError, Config, Head, Ingest, LogError, Service, Worker, log_path,
};
use taipe_sqlite::{SqliteLog, SqliteReader};
use tempfile::TempDir;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const BUILD: BuildId = BuildId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

fn create_topic(data: &Path, topic: TopicId) {
    let path = log_path(data, topic);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    drop(SqliteLog::create(&path, topic).unwrap());
}

fn config(data: &Path) -> Config {
    Config {
        data: data.to_owned(),
        rules: vec![Rule::new("test-token", "TOKEN[A-Z]{8,32}")],
        wal_limit: 64 << 20,
    }
}

fn data_with(topics: &[TopicId]) -> TempDir {
    let data = TempDir::new().unwrap();
    for &topic in topics {
        create_topic(data.path(), topic);
    }
    data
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

fn entries(data: &Path, topic: TopicId) -> Vec<Entry> {
    SqliteReader::open(log_path(data, topic))
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
}

#[test]
fn appends_continue_the_head_they_report() {
    let data = data_with(&[TOPIC]);
    let mut worker = Worker::new(config(data.path())).unwrap();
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
    let data = data_with(&[TOPIC]);
    let mut worker = Worker::new(config(data.path())).unwrap();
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
    let data = data_with(&[TOPIC]);
    let mut worker = Worker::new(config(data.path())).unwrap();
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
    assert_eq!(entries(data.path(), TOPIC), []);
}

#[test]
fn a_wal_past_its_limit_is_truncated_after_a_commit() {
    let data = data_with(&[TOPIC, OTHER]);
    let mut config = config(data.path());
    config.wal_limit = 0;
    let mut truncating = Worker::new(config).unwrap();
    let mut keeping = Worker::new(self::config(data.path())).unwrap();
    let first = after(log::Head::empty(0), &["one\n"]);
    committed(truncating.append(append(TOPIC, &stream("a"), first.clone())));
    committed(keeping.append(append(OTHER, &stream("a"), first)));

    let wal_len = |topic| {
        let mut wal = log_path(data.path(), topic).into_os_string();
        wal.push("-wal");
        fs::metadata(wal).unwrap().len()
    };
    assert_eq!(wal_len(TOPIC), 0);
    assert!(wal_len(OTHER) > 0);
}

#[test]
fn a_topic_without_a_log_is_refused_and_not_created() {
    let data = data_with(&[]);
    let mut worker = Worker::new(config(data.path())).unwrap();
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
    assert_eq!(fs::read_dir(data.path()).unwrap().count(), 0);
}

#[test]
fn a_log_holding_another_topic_is_refused() {
    let data = data_with(&[]);
    let path = log_path(data.path(), TOPIC);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    drop(SqliteLog::create(&path, OTHER).unwrap());
    let mut worker = Worker::new(config(data.path())).unwrap();

    let refused = worker.head(head(TOPIC, &stream("a.jsonl")));
    assert!(
        matches!(&refused, Err(LogError::Storage(message)) if message.contains("another topic")),
        "{refused:?}"
    );
}

#[test]
fn topics_keep_their_entries_apart() {
    let data = data_with(&[TOPIC, OTHER]);
    let mut worker = Worker::new(config(data.path())).unwrap();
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

    assert_eq!(entries(data.path(), TOPIC).len(), 1);
    assert_eq!(entries(data.path(), OTHER).len(), 2);
}

#[test]
fn lines_are_redacted_before_they_are_stored() {
    let data = data_with(&[TOPIC]);
    let mut worker = Worker::new(config(data.path())).unwrap();
    committed(worker.append(append(
        TOPIC,
        &stream("a.jsonl"),
        after(log::Head::empty(0), &["key TOKENABCDEFGH here\n"]),
    )));

    let stored = entries(data.path(), TOPIC);
    let mut expected = b"key ".to_vec();
    expected.extend_from_slice(PLACEHOLDER);
    expected.extend_from_slice(b" here\n");
    assert!(stored[0].redacted);
    assert_eq!(stored[0].kept, Kept::Whole(Bytes::from(expected)));
}

#[test]
fn a_restarted_worker_continues_the_stored_heads() {
    let data = data_with(&[TOPIC]);
    let stream = stream("a.jsonl");
    let first = committed(Worker::new(config(data.path())).unwrap().append(append(
        TOPIC,
        &stream,
        after(log::Head::empty(0), &["one\n"]),
    )));

    let mut restarted = Worker::new(config(data.path())).unwrap();
    assert_eq!(restarted.head(head(TOPIC, &stream)), Ok(Some(first)));
    committed(restarted.append(append(TOPIC, &stream, after(first, &["two\n"]))));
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
    Worker::new(config).unwrap();
}

#[test]
fn an_invalid_rule_is_refused_at_start() {
    let data = data_with(&[]);
    let mut config = config(data.path());
    config.rules.push(Rule::new("short", "ab"));
    assert!(Worker::new(config).is_err());
}

fn start(data: &Path) -> (UnixStream, thread::JoinHandle<Result<(), taipe_ipc::Error>>) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let worker = Worker::new(config(data)).unwrap();
    let server = thread::spawn(move || worker.serve(&mut theirs, BUILD, MAX_FRAME));
    (UnixStream::from_std(ours).unwrap(), server)
}

#[compio::test]
async fn pipelined_appends_reach_the_log_in_the_order_sent() {
    let data = data_with(&[TOPIC]);
    let (stream_end, server) = start(data.path());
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
    server.join().unwrap().unwrap();
    let stored = entries(data.path(), TOPIC);
    assert_eq!(stored.len(), 50);
    assert!(
        stored
            .iter()
            .enumerate()
            .all(|(n, entry)| entry.kept == Kept::Whole(Bytes::from(format!("line {n}\n"))))
    );
}

#[compio::test]
async fn heads_and_appends_get_their_own_responses_over_the_channel() {
    let data = data_with(&[TOPIC]);
    let (stream_end, server) = start(data.path());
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
    server.join().unwrap().unwrap();
    assert_eq!(entries(data.path(), TOPIC)[0].stream, stream);
}
