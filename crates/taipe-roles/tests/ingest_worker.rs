use std::cell::RefCell;
use std::ffi::OsString;
use std::io;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::net;
use std::sync::{LazyLock, Once};
use std::thread;

use bytes::Bytes;
use compio::net::UnixStream;
use std::time::{Duration, Instant};
use taipe_core::log::conformance::{MIB, OneTopic, records};
use taipe_core::log::{
    self, Appended, Corrupt, Digest, Entry, Harness, IdentityId, Kept, Line, LogRead, LogWrite,
    Logs, Lsn, MemoryLog, MemoryLogs, PLACEHOLDER, ReadLimit, StorageError, StreamId, TopicId,
    Trainable, Trained,
};

use taipe_core::index::Timestamp;
use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
use taipe_ipc::{Client, IncarnationId, Monotonic};
use taipe_redact::Rule;
use taipe_roles::Unchecked;
use taipe_roles::handover::MemoryHandover;
use taipe_roles::ingest::{
    Append, AppendError, Config, Head, HeadError, Ingest, LogError, Service, Serving, Stored,
    Train, TrainError, Worker,
};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Sent, VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{self as wire, Budget, IngestClient, IngestServer};
use zeroize::Zeroizing;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

fn rules() -> Vec<Rule> {
    vec![Rule::new("test-token", "TOKEN[A-Z]{8,32}")]
}

fn config() -> Config {
    Config {
        rules: rules(),
        sync: Duration::from_secs(1),
    }
}

fn create_topic(topic: TopicId) -> Change {
    Change::CreateTopic {
        id: topic,
        name: format!("{topic:?}"),
    }
}

/// Returns a registry listing `topics`.
fn registry(topics: &[TopicId]) -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    for &topic in topics {
        registry.apply(create_topic(topic), Timestamp(0)).unwrap();
    }
    registry
}

fn memory(topics: &[TopicId]) -> MemoryLogs {
    let mut logs = MemoryLogs::default();
    for &topic in topics {
        logs.create(topic);
    }
    logs
}

fn stream(path: &str) -> StreamId {
    StreamId::new(IdentityId([1; 16]), path)
}

fn after(head: log::Head, text: &[&str]) -> log::Append {
    let lines = text
        .iter()
        .map(|line| Line::Whole(Bytes::copy_from_slice(line.as_bytes())))
        .collect();
    log::Append::continuing(head, Harness::from("claude-code"), lines)
}

/// The line ceiling the tests' collectors and worker keep to.
const CEILING: u64 = 1 << 30;
const CONNECTION: ConnectionId = ConnectionId([2; ConnectionId::LEN]);

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([4; VoucherKey::LEN]))
}

static KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

/// The worker as it serves its front, with the tests' keys and ceiling.
trait Checked<'a> {
    fn checked(&mut self) -> Serving<'_, 'a>;
}

impl<'a> Checked<'a> for Worker<'a> {
    fn checked(&mut self) -> Serving<'_, 'a> {
        self.serving(&KEYS, CEILING)
    }
}

/// Returns the request `send` makes a collector send, as its front reads it.
fn sent(send: impl FnOnce(&mut IngestClient)) -> Sent {
    let limits = wire::Limits {
        line_ceiling: CEILING,
        max_in_flight: 1,
    };
    let mut client = IngestClient::new(limits, root().request_key(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = IngestServer::new(limits, Budget::new(u64::MAX, Duration::from_secs(1)));
    server.push(&bytes);
    let request = server.next_request(Instant::now()).unwrap().unwrap();
    request.sent().clone()
}

/// Returns `sent` as its front forwards it, under a voucher for it as
/// `stream`'s identity's on `topic`.
fn forwarded(sent: Sent, topic: TopicId, stream: &StreamId) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: stream.identity,
        topic,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    Forwarded::new(voucher, sent)
}

/// Returns the append `stream`'s collector sends, as its front forwards it
/// to the worker of `topic`.
fn append(topic: TopicId, stream: &StreamId, append: &log::Append) -> Append {
    let sent = sent(|client| {
        client.append(&stream.path, append).unwrap();
    });
    Append {
        forwarded: forwarded(sent, topic, stream),
    }
}

/// Returns the head request `stream`'s collector sends, as its front
/// forwards it to the worker of `topic`.
fn head(topic: TopicId, stream: &StreamId) -> Head {
    let sent = sent(|client| {
        client.head(&stream.path).unwrap();
    });
    Head {
        forwarded: forwarded(sent, topic, stream),
    }
}

fn committed(stored: Result<Stored, AppendError>) -> log::Head {
    match appended(stored) {
        Ok(Appended::Committed(head)) => head,
        other => panic!("not committed: {other:?}"),
    }
}

fn appended(stored: Result<Stored, AppendError>) -> Result<Appended, AppendError> {
    stored.map(|stored| stored.appended)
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
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Ok(None));
    let first = committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n", "two\n"]),
    )));
    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Ok(Some(first)));
    let second = committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(first, &["three\n"]),
    )));
    assert_eq!((second.seq, second.end), (3, 14));
}

#[test]
fn a_resend_is_a_duplicate_and_a_stale_append_a_conflict() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");
    let sent = after(log::Head::empty(0), &["one\n"]);
    let head = committed(
        worker
            .checked()
            .append(append(TOPIC, &stream, &sent.clone())),
    );

    assert_eq!(
        appended(worker.checked().append(append(TOPIC, &stream, &sent))),
        Ok(Appended::Duplicate(head))
    );
    let mut stale = after(head, &["two\n"]);
    stale.start += 1;
    assert_eq!(
        appended(worker.checked().append(append(TOPIC, &stream, &stale))),
        Ok(Appended::Conflict(head))
    );
}

#[test]
fn a_corrupt_append_is_refused() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let mut corrupt = after(log::Head::empty(0), &["one\n"]);
    let computed = corrupt.after;
    corrupt.after = Digest::of(b"something else");

    assert_eq!(
        worker
            .checked()
            .append(append(TOPIC, &stream("a.jsonl"), &corrupt.clone())),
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
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    assert_eq!(
        worker.checked().append(append(
            TOPIC,
            &stream,
            &after(log::Head::empty(0), &["one\n"])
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

    fn create(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn close(&mut self, _: TopicId) {}

    fn remove(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn staged(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn move_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn remove_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("the disk is gone"))
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Err(StorageError::new("the disk is gone"))
    }
}

#[test]
fn storage_failures_reach_the_caller() {
    let mut broken = Broken;
    let mut registry = registry(&[TOPIC]).reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut broken, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");
    let failed = LogError::Storage("the disk is gone".to_owned());

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Err(HeadError::Log(failed.clone()))
    );
    assert_eq!(
        worker.checked().append(append(
            TOPIC,
            &stream,
            &after(log::Head::empty(0), &["one\n"])
        )),
        Err(AppendError::Log(failed))
    );
}

fn append_records(worker: &mut Worker<'_>, topic: TopicId, records: &[Vec<u8>]) -> Stored {
    let stream = stream("a.jsonl");
    let mut head = worker
        .checked()
        .head(head(topic, &stream))
        .unwrap()
        .unwrap_or(log::Head::empty(0));
    let mut last = None;
    for record in records {
        let line = Line::Whole(Bytes::copy_from_slice(record));
        let sent = log::Append::continuing(head, Harness::from("claude-code"), vec![line]);
        head = head.extended(&sent.lines);
        last = Some(
            worker
                .checked()
                .append(append(topic, &stream, &sent))
                .unwrap(),
        );
    }
    last.expect("records to append")
}

#[test]
fn appends_report_the_topics_trainable_bytes() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stored = worker
        .checked()
        .append(append(
            TOPIC,
            &stream("a.jsonl"),
            &after(log::Head::empty(0), &["one\n", "two\n"]),
        ))
        .unwrap();
    assert_eq!(
        stored.trainable,
        Some(Trainable {
            bytes: 8,
            trained: 0
        })
    );
}

fn train(
    worker: &mut Worker<'_>,
    trained: u64,
    sample: u64,
) -> Result<Option<Trained>, TrainError> {
    worker.checked().train(Train {
        topic: TOPIC,
        trained,
        sample,
    })
}

/// Appends records numbered from `*next` to `TOPIC`, `step` at a time, until
/// its trainable bytes reach `until`, checking `before` ahead of each step,
/// and returns the topic's last trainable numbers.
fn grow_to(
    worker: &mut Worker<'_>,
    next: &mut usize,
    step: usize,
    until: u64,
    before: &dyn Fn(&mut Worker<'_>),
) -> Trainable {
    loop {
        before(worker);
        let trainable = append_records(worker, TOPIC, &records(*next, step))
            .trainable
            .unwrap();
        *next += step;
        if trainable.bytes >= until {
            return trainable;
        }
    }
}

#[test]
fn a_topic_trains_when_asked_and_reports_it_in_later_appends() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let trainable = append_records(&mut worker, TOPIC, &records(0, 800))
        .trainable
        .unwrap();

    let trained = train(&mut worker, trainable.trained, 2 * MIB)
        .unwrap()
        .expect("trained");
    assert_eq!(trained.trained, trainable.bytes);
    let later = append_records(&mut worker, TOPIC, &records(800, 1)).trainable;
    assert_eq!(later.map(|later| later.trained), Some(trainable.bytes));
}

#[test]
fn a_training_asked_before_the_log_is_due_is_refused_and_trains_nothing() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let mut next = 0;
    let premature = |worker: &mut Worker<'_>| {
        assert_eq!(train(worker, 0, 2 * MIB), Err(TrainError::NotDue));
    };
    let first = grow_to(&mut worker, &mut next, 1, 256 << 10, &premature);

    let trained = train(&mut worker, 0, 2 * MIB).unwrap().expect("trained");
    assert_eq!(trained.trained, first.bytes);
    grow_to(&mut worker, &mut next, 8, 4 * first.bytes, &premature);
    assert!(train(&mut worker, first.bytes, 2 * MIB).unwrap().is_some());
}

#[test]
fn a_training_on_stale_numbers_trains_nothing() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let mut next = 0;
    let first = grow_to(&mut worker, &mut next, 64, 256 << 10, &|_| {});
    train(&mut worker, 0, 2 * MIB).unwrap().expect("trained");
    grow_to(&mut worker, &mut next, 64, 4 * first.bytes, &|_| {});

    assert_eq!(train(&mut worker, 0, 2 * MIB), Ok(None));
    assert!(train(&mut worker, first.bytes, 2 * MIB).unwrap().is_some());
}

#[test]
fn a_failed_training_is_not_retried_before_the_log_grows_as_much_again() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let mut next = 0;
    let failed = grow_to(&mut worker, &mut next, 64, 256 << 10, &|_| {});
    assert!(matches!(
        train(&mut worker, 0, 1),
        Err(TrainError::Refused(_))
    ));

    let premature = |worker: &mut Worker<'_>| {
        assert_eq!(train(worker, 0, 2 * MIB), Err(TrainError::NotDue));
    };
    let again = grow_to(&mut worker, &mut next, 8, 4 * failed.bytes, &premature);
    assert!(matches!(
        train(&mut worker, 0, 1),
        Err(TrainError::Refused(_))
    ));
    grow_to(&mut worker, &mut next, 8, 4 * again.bytes, &premature);
    assert!(train(&mut worker, 0, 2 * MIB).unwrap().is_some());
}

#[test]
fn training_refusals_reach_the_front() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    append_records(&mut worker, TOPIC, &records(0, 800));

    assert!(matches!(
        train(&mut worker, 0, 1),
        Err(TrainError::Refused(_))
    ));
    assert_eq!(
        worker.checked().train(Train {
            topic: OTHER,
            trained: 0,
            sample: 2 * MIB
        }),
        Err(TrainError::Log(LogError::UnknownTopic))
    );
}

#[test]
fn a_training_fails_when_the_logs_trainable_bytes_cannot_be_read() {
    let mut logs = OneTopic(TOPIC, UnreadableLog(MemoryLog::new(TOPIC), false));
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    assert_eq!(
        train(&mut worker, 0, 2 * MIB),
        Err(TrainError::Log(LogError::Storage("unreadable".into())))
    );
}

#[test]
fn a_training_samples_no_more_than_the_largest_sample() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let wide: Vec<Vec<u8>> = (0..600)
        .map(|i| format!("{i:016 }\n").repeat(1 << 10).into_bytes())
        .collect();
    append_records(&mut worker, TOPIC, &wide);
    let trained = worker
        .checked()
        .train(Train {
            topic: TOPIC,
            trained: 0,
            sample: u64::MAX,
        })
        .unwrap()
        .expect("trained");
    assert_eq!(trained.sample, 8 * MIB);
}

#[test]
fn an_append_stands_when_its_trainable_bytes_cannot_be_read() {
    let mut logs = OneTopic(TOPIC, UnreadableLog(MemoryLog::new(TOPIC), false));
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stored = worker
        .checked()
        .append(append(
            TOPIC,
            &stream("a.jsonl"),
            &after(log::Head::empty(0), &["one\n"]),
        ))
        .unwrap();
    assert!(matches!(stored.appended, Appended::Committed(_)));
    assert_eq!(stored.trainable, None);
}

/// A log whose trainable bytes cannot be read, nor its heads if its flag is
/// set.
struct UnreadableLog(MemoryLog, bool);

impl LogWrite for UnreadableLog {
    fn head(&self, stream: &StreamId) -> Result<Option<log::Head>, StorageError> {
        if self.1 {
            return Err(StorageError::new("unreadable"));
        }
        self.0.head(stream)
    }

    fn end(&self) -> Result<log::End, StorageError> {
        LogWrite::end(&self.0)
    }

    fn digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<log::Digest>>, StorageError> {
        self.0.digests(stream, generation, offset, count)
    }

    fn store(&mut self, commit: &log::backend::Commit) -> Result<log::Stored, StorageError> {
        self.0.store(commit)
    }

    fn stop(
        &mut self,
        operation: taipe_core::registry::OperationId,
    ) -> Result<log::Stopped, StorageError> {
        self.0.stop(operation)
    }

    fn resume(&mut self) -> Result<(), StorageError> {
        self.0.resume()
    }

    fn stopped(&self) -> Result<Option<log::Stopped>, StorageError> {
        LogWrite::stopped(&self.0)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, log::TrainError> {
        self.0.train(trained, sample)
    }
}

#[test]
fn topics_keep_their_entries_apart() {
    let mut logs = memory(&[TOPIC, OTHER]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");
    committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    committed(worker.checked().append(append(
        OTHER,
        &stream,
        &after(log::Head::empty(0), &["two\n", "three\n"]),
    )));

    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
    assert_eq!(entries(&logs, OTHER).len(), 2);
}

#[test]
fn lines_are_redacted_before_they_are_stored() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    committed(worker.checked().append(append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["key TOKENABCDEFGH here\n"]),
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
    let mut config = config();
    config.rules.push(Rule::new("short", "ab"));
    let mut registry = MemoryRegistry::new().reader();
    assert!(
        Worker::new(
            &mut MemoryLogs::default(),
            &mut registry,
            &mut MemoryHandover::default(),
            config
        )
        .is_err()
    );
}

#[test]
fn the_config_reads_the_starting_rules_shape() {
    let config: Config = toml::from_str(
        r#"
        [[rules]]
        id = "test-token"
        regex = "TOKEN[A-Z]{8,32}"
        "#,
    )
    .unwrap();
    assert_eq!(config.rules, rules());
    assert_eq!(config.sync, Duration::from_secs(1));
}

type Served = thread::JoinHandle<(MemoryLogs, Result<(), taipe_ipc::Error>)>;

fn start(topics: &'static [TopicId]) -> (UnixStream, Served) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut logs = memory(topics);
        let mut registry = MemoryRegistry::new().reader();
        let mut handover = MemoryHandover::default();
        let served = Worker::new(&mut logs, &mut registry, &mut handover, config())
            .unwrap()
            .serve(&mut theirs, &KEYS, CEILING, INCARNATION, MAX_FRAME);
        (logs, served)
    });
    (UnixStream::from_std(ours).unwrap(), server)
}

#[compio::test]
async fn pipelined_appends_reach_the_log_in_the_order_sent() {
    let (stream_end, server) = start(&[TOPIC]);
    let (client, driver) = Client::<Ingest>::connect(stream_end, INCARNATION, MAX_FRAME)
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
        replies.push(client.call(append(TOPIC, &stream, &next)));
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
    let (client, driver) = Client::<Ingest>::connect(stream_end, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);

    let path = OsString::from_vec(b"session-\xff.jsonl".to_vec());
    let stream = StreamId::new(IdentityId([1; 16]), path);
    let unknown = client.call(head(OTHER, &stream));
    let appended = client.call(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    ));
    let stored = client.call(head(TOPIC, &stream));

    assert_eq!(
        unknown.await.unwrap(),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    let first = committed(appended.await.unwrap());
    assert_eq!(stored.await.unwrap(), Ok(Some(first)));

    drop(client);
    driver.await.unwrap().unwrap();
    let (logs, served) = server.join().unwrap();
    served.unwrap();
    assert_eq!(entries(&logs, TOPIC)[0].stream, stream);
}

#[test]
fn a_registered_topic_gets_its_log_on_its_first_request() {
    let mut logs = MemoryLogs::default();
    let mut registry = registry(&[TOPIC]).reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Ok(None));
    committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    assert_eq!(
        worker.checked().head(head(OTHER, &stream)),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
    assert!(logs.get(OTHER).is_none());
}

#[test]
fn a_topic_refused_before_it_was_registered_is_found_after() {
    let mut logs = MemoryLogs::default();
    let mut writer = registry(&[]);
    let mut registry = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    writer.apply(create_topic(TOPIC), Timestamp(1)).unwrap();
    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Ok(None));
}

/// Logs whose removal fails, so a deleted topic's log stays.
struct Unremovable(MemoryLogs);

impl Logs for Unremovable {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        self.0.log(topic)
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Logs::create(&mut self.0, topic)
    }

    fn close(&mut self, topic: TopicId) {
        self.0.close(topic);
    }

    fn remove(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("busy"))
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.0.topics()
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        self.0.staged(topic)
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.0.move_staged(topic)
    }

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.0.remove_staged(topic)
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.0.staged_topics()
    }
}

#[test]
fn a_deleted_topic_is_refused_while_its_log_remains() {
    let mut logs = Unremovable(MemoryLogs::default());
    let mut writer = registry(&[TOPIC]);
    let mut registry = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");
    committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));

    writer
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    let synced = worker.sync();
    assert_eq!(synced.removed, []);
    assert_eq!(synced.failed.len(), 1);
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    drop(worker);
    assert!(logs.0.get(TOPIC).is_some());
}

#[test]
fn a_deleted_or_archived_topic_without_a_log_is_still_asked_to_be_removed() {
    struct Removals(MemoryLogs, Vec<TopicId>);

    impl Logs for Removals {
        fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
            self.0.log(topic)
        }

        fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
            Logs::create(&mut self.0, topic)
        }

        fn close(&mut self, topic: TopicId) {
            self.0.close(topic);
        }

        fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
            self.1.push(topic);
            self.0.remove(topic)
        }

        fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
            self.0.topics()
        }

        fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
            self.0.staged(topic)
        }

        fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
            self.0.move_staged(topic)
        }

        fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
            self.0.remove_staged(topic)
        }

        fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
            self.0.staged_topics()
        }
    }

    const ARCHIVED: TopicId = TopicId([3; 16]);
    let mut logs = Removals(MemoryLogs::default(), Vec::new());
    let mut writer = registry(&[TOPIC, ARCHIVED]);
    writer
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    let end = log::End {
        lsn: Lsn(0),
        topic_chain: ARCHIVED.seed(),
    };
    writer
        .apply(Change::ArchiveTopic { id: ARCHIVED, end }, Timestamp(2))
        .unwrap();
    let mut registry = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let synced = worker.sync();
    assert_eq!(synced.removed, []);
    assert_eq!(synced.removed_archived, []);
    drop(worker);
    logs.1.sort_unstable();
    assert_eq!(logs.1, [TOPIC, ARCHIVED]);
}

#[test]
fn sync_creates_new_topics_logs_and_removes_deleted_ones_only() {
    const DELETED: TopicId = TopicId([3; 16]);
    const ORPHAN: TopicId = TopicId([4; 16]);
    let mut logs = memory(&[DELETED, ORPHAN]);
    let mut writer = registry(&[TOPIC, DELETED]);
    writer
        .apply(Change::DeleteTopic { id: DELETED }, Timestamp(1))
        .unwrap();
    let mut registry = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();

    let synced = worker.sync();
    assert_eq!(synced.created, [TOPIC]);
    assert_eq!(synced.removed, [DELETED]);
    assert_eq!(synced.orphans, [ORPHAN]);
    assert!(synced.failed.is_empty());

    let again = worker.sync();
    assert!(again.created.is_empty() && again.removed.is_empty() && again.orphans.is_empty());
    writer.apply(create_topic(OTHER), Timestamp(2)).unwrap();
    assert_eq!(worker.sync().created, [OTHER]);
    drop(worker);
    assert_eq!(logs.topics().unwrap(), [TOPIC, OTHER, ORPHAN]);
}

#[test]
fn a_failed_sync_is_tried_again_without_a_change() {
    let mut broken = Broken;
    let mut registry = registry(&[TOPIC]).reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut broken, &mut registry, &mut handover, config()).unwrap();
    assert_eq!(worker.sync().failed.len(), 1);
    assert_eq!(worker.sync().failed.len(), 1);
}

#[test]
fn sync_at_waits_out_the_interval_from_the_last_sync() {
    let mut logs = MemoryLogs::default();
    let mut writer = registry(&[]);
    let mut registry = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let start = Instant::now();

    assert!(worker.sync_at(start).is_some());
    writer.apply(create_topic(TOPIC), Timestamp(1)).unwrap();
    assert!(worker.sync_at(start + Duration::from_millis(999)).is_none());
    let synced = worker.sync_at(start + Duration::from_secs(1)).unwrap();
    assert_eq!(synced.created, [TOPIC]);
    assert!(
        worker
            .sync_at(start + Duration::from_millis(1500))
            .is_none()
    );
}

#[compio::test]
async fn a_served_worker_syncs_while_no_request_arrives() {
    let mut writer = registry(&[]);
    let mut registry = writer.reader();
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut logs = MemoryLogs::default();
        let config = Config {
            sync: Duration::from_millis(1),
            ..config()
        };
        let mut handover = MemoryHandover::default();
        let served = Worker::new(&mut logs, &mut registry, &mut handover, config)
            .unwrap()
            .serve(&mut theirs, &KEYS, CEILING, INCARNATION, MAX_FRAME);
        (logs, served)
    });
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    writer.apply(create_topic(TOPIC), Timestamp(1)).unwrap();
    compio::time::sleep(Duration::from_millis(100)).await;

    drop(client);
    driver.await.unwrap().unwrap();
    let (logs, served) = server.join().unwrap();
    served.unwrap();
    assert!(logs.get(TOPIC).is_some());
}

fn archiving(topic: TopicId) -> Operation {
    Operation::Archiving {
        id: OperationId([9; 16]),
        topic,
    }
}

fn stopped(logs: &MemoryLogs, topic: TopicId) -> Option<log::Stopped> {
    LogRead::stopped(logs.get(topic).unwrap()).unwrap()
}

#[test]
fn a_log_stopped_for_an_archiving_that_ends_stores_again_from_its_heads() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC]);
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let s = stream("a.jsonl");
    let first = committed(worker.checked().append(append(
        TOPIC,
        &s,
        &after(log::Head::empty(0), &["one\n"]),
    )));

    writer.begin(archiving(TOPIC)).unwrap();
    assert_eq!(worker.sync().stopped, [TOPIC]);
    assert_eq!(worker.sync().stopped, []);
    let authorized_before = append(TOPIC, &s, &after(first, &["two\n"]));
    assert_eq!(
        appended(worker.checked().append(authorized_before)),
        Err(AppendError::Log(LogError::Stopped))
    );
    assert_eq!(worker.checked().head(head(TOPIC, &s)), Ok(Some(first)));

    writer.end_operation().unwrap();
    assert_eq!(worker.sync().resumed, [TOPIC]);
    committed(
        worker
            .checked()
            .append(append(TOPIC, &s, &after(first, &["two\n"]))),
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 2);
    assert_eq!(stopped(&logs, TOPIC), None);
}

/// Stops the log of `TOPIC`, holding one entry, for an archiving, and
/// returns where it stopped.
fn stopped_with_an_entry(logs: &mut MemoryLogs, writer: &mut MemoryRegistry) -> log::End {
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(logs, &mut reader, &mut handover, config()).unwrap();
    let s = stream("a.jsonl");
    committed(
        worker
            .checked()
            .append(append(TOPIC, &s, &after(log::Head::empty(0), &["one\n"]))),
    );
    writer.begin(archiving(TOPIC)).unwrap();
    assert_eq!(worker.sync().stopped, [TOPIC]);
    drop(worker);
    stopped(logs, TOPIC).unwrap().end
}

#[test]
fn a_stopped_log_is_removed_once_its_topic_is_archived_at_its_end() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC]);
    let end = stopped_with_an_entry(&mut logs, &mut writer);
    writer
        .apply(Change::ArchiveTopic { id: TOPIC, end }, Timestamp(1))
        .unwrap();

    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    assert_eq!(worker.sync().removed_archived, [TOPIC]);
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream("a.jsonl"))),
        Err(HeadError::Log(LogError::UnknownTopic))
    );
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn a_topic_unarchived_since_the_worker_last_read_the_registry_is_written() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC]);
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let s = stream("a.jsonl");
    let head = committed(worker.checked().append(append(
        TOPIC,
        &s,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    let end = log::End {
        lsn: Lsn(99),
        topic_chain: TOPIC.seed(),
    };
    writer
        .apply(Change::ArchiveTopic { id: TOPIC, end }, Timestamp(1))
        .unwrap();
    assert_eq!(worker.sync().ended_elsewhere.len(), 1);
    writer
        .begin(Operation::Unarchiving {
            id: OperationId([9; 16]),
            topic: TOPIC,
            end,
        })
        .unwrap();
    writer
        .apply(Change::UnarchiveTopic { id: TOPIC }, Timestamp(2))
        .unwrap();
    writer.end_operation().unwrap();

    committed(
        worker
            .checked()
            .append(append(TOPIC, &s, &after(head, &["two\n"]))),
    );
}

#[test]
fn an_archived_topics_log_that_ends_elsewhere_is_kept_and_reported() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC]);
    let end = stopped_with_an_entry(&mut logs, &mut writer);
    let elsewhere = log::End {
        lsn: Lsn(99),
        ..end
    };
    writer
        .apply(
            Change::ArchiveTopic {
                id: TOPIC,
                end: elsewhere,
            },
            Timestamp(1),
        )
        .unwrap();

    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let synced = worker.sync();
    assert_eq!(synced.ended_elsewhere, [(TOPIC, end)]);
    assert_eq!(synced.removed_archived, []);
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
}

#[test]
fn a_live_topic_being_archived_without_a_log_gets_one_stopped_at_its_start() {
    let mut logs = MemoryLogs::default();
    let mut writer = registry(&[TOPIC]);
    writer.begin(archiving(TOPIC)).unwrap();
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let synced = worker.sync();
    assert_eq!((synced.created, synced.stopped), (vec![TOPIC], vec![TOPIC]));
    drop(worker);
    assert_eq!(
        stopped(&logs, TOPIC),
        Some(log::Stopped {
            end: log::End::start(TOPIC),
            operation: OperationId([9; 16]),
        })
    );
}

#[test]
fn only_the_logs_an_unarchiving_names_are_kept_staged_or_archived() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC, OTHER]);
    for topic in [TOPIC, OTHER] {
        let end = log::End {
            lsn: Lsn(7),
            topic_chain: topic.seed(),
        };
        writer
            .apply(Change::ArchiveTopic { id: topic, end }, Timestamp(1))
            .unwrap();
        logs.staged(topic).unwrap();
    }
    writer
        .begin(Operation::Unarchiving {
            id: OperationId([9; 16]),
            topic: TOPIC,
            end: log::End {
                lsn: Lsn(7),
                topic_chain: TOPIC.seed(),
            },
        })
        .unwrap();

    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let synced = worker.sync();
    assert_eq!(synced.removed_staged, [OTHER]);
    assert_eq!(synced.removed_archived, []);
    assert_eq!(synced.ended_elsewhere, []);
    drop(worker);
    assert_eq!(logs.staged_topics().unwrap(), [TOPIC]);
    assert!(logs.get(TOPIC).is_some());

    writer.end_operation().unwrap();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let synced = worker.sync();
    assert_eq!(synced.removed_staged, [TOPIC]);
    assert_eq!(synced.ended_elsewhere.len(), 1);
}

/// Logs that list `OTHER` as staged and fail to remove it, or fail to list
/// any staged log at all.
struct StagedUnremovable {
    logs: MemoryLogs,
    listable: bool,
}

impl Logs for StagedUnremovable {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        self.logs.log(topic)
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Logs::create(&mut self.logs, topic)
    }

    fn close(&mut self, topic: TopicId) {
        self.logs.close(topic);
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(topic)
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.topics()
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        self.logs.staged(topic)
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.move_staged(topic)
    }

    fn remove_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("busy"))
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        if self.listable {
            Ok(vec![OTHER])
        } else {
            Err(StorageError::new("unlistable"))
        }
    }
}

#[test]
fn staged_logs_that_cannot_be_listed_or_removed_fail_the_sync_and_are_tried_again() {
    for listable in [true, false] {
        let mut logs = StagedUnremovable {
            logs: memory(&[TOPIC]),
            listable,
        };
        let mut reader = registry(&[TOPIC]).reader();
        let mut handover = MemoryHandover::default();
        let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
        let failed: Vec<Option<TopicId>> = worker
            .sync()
            .failed
            .into_iter()
            .map(|(topic, _)| topic)
            .collect();
        assert_eq!(failed, [listable.then_some(OTHER)]);
        assert_eq!(worker.sync().failed.len(), 1);
    }
}

/// Logs that record which topics' logs are opened and closed, and fail to
/// open any while `fails` is set.
struct Watched {
    logs: MemoryLogs,
    seen: std::rc::Rc<std::cell::RefCell<(Vec<TopicId>, Vec<TopicId>)>>,
    fails: std::rc::Rc<std::cell::Cell<bool>>,
}

impl Logs for Watched {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        self.seen.borrow_mut().0.push(topic);
        if self.fails.get() {
            return Err(StorageError::new("the disk is gone"));
        }
        self.logs.log(topic)
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Logs::create(&mut self.logs, topic)
    }

    fn close(&mut self, topic: TopicId) {
        self.seen.borrow_mut().1.push(topic);
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(topic)
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.topics()
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        self.logs.staged(topic)
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.move_staged(topic)
    }

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove_staged(topic)
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.staged_topics()
    }
}

#[test]
fn only_the_first_sync_opens_every_live_log_and_it_closes_each() {
    const ARCHIVED: TopicId = TopicId([3; 16]);
    const NEW: TopicId = TopicId([4; 16]);
    let seen = std::rc::Rc::default();
    let mut logs = Watched {
        logs: memory(&[TOPIC, OTHER, ARCHIVED]),
        seen: std::rc::Rc::clone(&seen),
        fails: std::rc::Rc::default(),
    };
    let mut writer = registry(&[TOPIC, OTHER, ARCHIVED]);
    let end = log::End {
        lsn: Lsn(7),
        topic_chain: ARCHIVED.seed(),
    };
    writer
        .apply(Change::ArchiveTopic { id: ARCHIVED, end }, Timestamp(1))
        .unwrap();
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let sync = |worker: &mut Worker<'_>| {
        let synced = worker.sync();
        assert!(synced.failed.is_empty(), "{synced:?}");
        (synced, std::mem::take(&mut *seen.borrow_mut()))
    };

    let (synced, opened) = sync(&mut worker);
    assert_eq!(synced.ended_elsewhere.len(), 1);
    assert_eq!(
        opened,
        (vec![ARCHIVED, TOPIC, OTHER], vec![ARCHIVED, TOPIC, OTHER])
    );

    writer.begin(archiving(TOPIC)).unwrap();
    let (synced, opened) = sync(&mut worker);
    assert_eq!(synced.stopped, [TOPIC]);
    assert_eq!(opened, (vec![ARCHIVED, TOPIC], vec![ARCHIVED]));

    writer.apply(create_topic(NEW), Timestamp(2)).unwrap();
    let (synced, opened) = sync(&mut worker);
    assert_eq!((synced.created, synced.stopped), (vec![NEW], vec![]));
    assert_eq!(synced.resumed, []);
    assert_eq!(opened, (vec![ARCHIVED], vec![ARCHIVED]));

    writer.end_operation().unwrap();
    let (synced, opened) = sync(&mut worker);
    assert_eq!(synced.resumed, [TOPIC]);
    assert_eq!(opened, (vec![ARCHIVED, TOPIC], vec![ARCHIVED]));

    writer
        .apply(create_topic(TopicId([5; 16])), Timestamp(3))
        .unwrap();
    let (synced, opened) = sync(&mut worker);
    assert_eq!(synced.created, [TopicId([5; 16])]);
    assert_eq!(opened, (vec![ARCHIVED], vec![ARCHIVED]));
}

#[test]
fn a_sync_that_fails_to_stop_or_resume_a_log_tries_again() {
    let seen = std::rc::Rc::default();
    let fails = std::rc::Rc::new(std::cell::Cell::new(true));
    let mut logs = Watched {
        logs: memory(&[TOPIC, OTHER]),
        seen: std::rc::Rc::clone(&seen),
        fails: std::rc::Rc::clone(&fails),
    };
    let mut writer = registry(&[TOPIC, OTHER]);
    let mut reader = writer.reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    let sync = |worker: &mut Worker<'_>, failing: bool| {
        fails.set(failing);
        let synced = worker.sync();
        let failed: Vec<_> = synced.failed.iter().map(|(topic, _)| *topic).collect();
        seen.borrow_mut().0.clear();
        (synced, failed)
    };

    assert_eq!(sync(&mut worker, true).1, [Some(TOPIC), Some(OTHER)]);
    sync(&mut worker, false);
    assert_eq!(seen.borrow().1, [TOPIC, OTHER, TOPIC, OTHER]);

    writer.begin(archiving(TOPIC)).unwrap();
    assert_eq!(sync(&mut worker, true).1, [Some(TOPIC)]);
    assert_eq!(sync(&mut worker, false).0.stopped, [TOPIC]);

    writer.end_operation().unwrap();
    assert_eq!(sync(&mut worker, true).1, [Some(TOPIC)]);
    assert_eq!(sync(&mut worker, false).0.resumed, [TOPIC]);
    assert_eq!(sync(&mut worker, false).0.resumed, []);
}

thread_local! {
    static LOGGED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes what is logged on a thread to that thread's [`LOGGED`].
struct ThreadLog;

impl io::Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOGGED.with_borrow_mut(|logged| logged.extend_from_slice(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `run`, and returns what it logged.
fn reported<T>(run: impl FnOnce() -> T) -> (T, String) {
    static SUBSCRIBED: Once = Once::new();
    SUBSCRIBED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| ThreadLog)
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    LOGGED.with_borrow_mut(Vec::clear);
    let ran = run();
    let logged = LOGGED.with_borrow_mut(std::mem::take);
    (ran, String::from_utf8(logged).unwrap())
}

#[test]
fn a_request_runs_as_its_vouchers_identity_on_its_vouchers_topic() {
    let mut logs = memory(&[TOPIC, OTHER]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let vouched = StreamId::new(IdentityId([9; 16]), "a.jsonl");
    committed(worker.checked().append(append(
        OTHER,
        &vouched,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    drop(worker);
    assert_eq!(entries(&logs, OTHER)[0].stream, vouched);
    assert_eq!(entries(&logs, TOPIC), []);
}

/// Returns an append to `TOPIC` whose voucher expires at `expiry`.
fn expiring(expiry: u64) -> Append {
    let stream = stream("a.jsonl");
    let mut append = append(TOPIC, &stream, &after(log::Head::empty(0), &["one\n"]));
    append.forwarded.voucher = voucher_key().issue(Authorized {
        expiry,
        ..append.forwarded.voucher.authorized
    });
    append
}

#[test]
fn a_forwarded_request_that_fails_a_check_runs_nothing_and_is_reported_by_whose_doing_it_is() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let stream = stream("a.jsonl");
    let genuine = || append(TOPIC, &stream, &after(log::Head::empty(0), &["one\n"]));

    let mut forged = genuine();
    forged.forwarded.voucher.authorized.topic = OTHER;
    let mut bad_mac = genuine();
    bad_mac.forwarded.mac[0] ^= 1;
    let expired = expiring(Monotonic::now().0);
    for (request, answer, level) in [
        (forged, Unchecked::Rejected, "ERROR"),
        (bad_mac, Unchecked::Rejected, "DEBUG"),
        (expired, Unchecked::Expired, "DEBUG"),
    ] {
        let (appended, logged) = reported(|| worker.checked().append(request));
        assert_eq!(appended, Err(AppendError::Unchecked(answer)));
        assert!(
            logged.contains("a forwarded request failed a check"),
            "{logged}"
        );
        assert!(logged.contains(level), "{logged}");
    }
    let mut head = head(TOPIC, &stream);
    head.forwarded.bytes = Bytes::new();
    assert_eq!(
        worker.checked().head(head),
        Err(HeadError::Unchecked(Unchecked::Rejected))
    );
    committed(
        worker
            .checked()
            .append(expiring(Monotonic::now().0 + 60_000_000_000)),
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
}

#[test]
fn the_worker_refuses_an_append_past_its_own_line_ceiling() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    let request = append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n"]),
    );
    let (appended, logged) = reported(|| worker.serving(&KEYS, 259).append(request));
    assert_eq!(appended, Err(AppendError::Unchecked(Unchecked::Rejected)));
    assert!(logged.contains("ERROR"), "{logged}");
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_head_that_cannot_be_read_fails_the_request() {
    let mut logs = OneTopic(TOPIC, UnreadableLog(MemoryLog::new(TOPIC), true));
    let mut registry = MemoryRegistry::new().reader();
    let mut handover = MemoryHandover::default();
    let mut worker = Worker::new(&mut logs, &mut registry, &mut handover, config()).unwrap();
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream("a.jsonl"))),
        Err(HeadError::Log(LogError::Storage("unreadable".to_owned())))
    );
}
