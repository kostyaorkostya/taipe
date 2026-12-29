use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::os::unix::net;
use std::sync::LazyLock;
use std::thread;
use taipe_core::clock::Clock as _;

use bytes::Bytes;
use compio::net::UnixStream;
use std::time::Duration;
use taipe_core::log::conformance::{MIB, OneTopic, records};
use taipe_core::log::stub::{Cuts, Stub};
use taipe_core::log::{
    self, Appended, Corrupt, Digest, Entry, Harness, IdentityId, Kept, Line, LogRead, LogWrite,
    Logs, Lsn, MemoryLog, MemoryLogs, PLACEHOLDER, ReadLimit, StorageError, StreamId, TopicId,
    Trainable, Trained,
};

use taipe_core::clock::SystemClock;
use taipe_core::index::Timestamp;
use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
use taipe_ipc::{Client, IncarnationId};
use taipe_metrics::{
    MemoryMetrics, MetricsRead, NoopTopicMetrics, TopicEntry, TopicManifest, TopicMetricsPage,
    TopicMetricsRead as _, TopicSlot, Unit, table, topic,
};
use taipe_redact::Rule;
use taipe_roles::Unchecked;
use taipe_roles::ingest::Channels;
use taipe_roles::ingest::{
    Answered, Append, BackupShare, Config, Deny, Fence, Head, Ingest, LogError, Peer, ServeError,
    Service, Serving, Stored, Train, TrainError, Worker,
};
use taipe_wire::auth::{Authenticated, Authorized, ConnectionId, Forwarded, Sent, WorkerKeys};
use taipe_wire::ingest::{
    self as wire, AppendFailure, Budget, Event, Failure, IngestClient, IngestServer, Reason, Reply,
    Request,
};

pub mod keys;
mod relay;
mod reported;
mod still;
pub mod wall;

use keys::{connection_key_root, voucher_key};
use reported::Log;
use wall::Wall;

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
        backup_share: BackupShare::default(),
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
    StreamId::new(IdentityId([1; 16]), path.to_owned())
}

fn after(head: log::Head, text: &[&str]) -> log::Append {
    let lines = text
        .iter()
        .map(|line| Line::Whole(Bytes::copy_from_slice(line.as_bytes())))
        .collect();
    log::Append::continuing(head, Harness::from("claude-code-cli"), lines)
}

/// The line ceiling the tests' collectors and worker keep to.
const CEILING: u64 = 1 << 30;
const CONNECTION: ConnectionId = ConnectionId([2; ConnectionId::LEN]);

static KEYS: LazyLock<WorkerKeys> =
    LazyLock::new(|| WorkerKeys::new(voucher_key(), connection_key_root()));

/// Where the worker records what no test reads back.
static METRICS: LazyLock<MemoryMetrics> = LazyLock::new(MemoryMetrics::new);

/// The worker as it serves its front, with the tests' keys and ceiling.
trait Checked<'a> {
    fn checked(&mut self) -> Serving<'_, 'a>;
}

impl<'a> Checked<'a> for Worker<'a> {
    fn checked(&mut self) -> Serving<'_, 'a> {
        self.serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        )
    }
}

/// What a collector reads of a worker's answer once its front passed it on
/// and its `Mac` verified, or why the worker gave none.
#[derive(Debug, PartialEq)]
enum Said {
    Head(Option<log::Head>),
    Appended(Appended),
    Corrupt(Corrupt),
    /// `DENIED`, after which the connection ends.
    Denied,
    Unavailable,
    Unchecked(Unchecked),
}

/// What a collector reads of the worker's answer to an append, with the
/// topic's trainable bytes the worker reported to its front.
#[derive(Debug)]
struct Told {
    said: Said,
    trainable: Option<Trainable>,
}

/// The ingest protocol's methods as the tests ask them of a worker serving
/// its front, each answer read by the collector that sent the request.
trait Asked {
    fn head(self, head: Head) -> Said;
    fn append(self, append: Append) -> Told;
    fn train(self, train: Train) -> Result<Option<Trained>, TrainError>;
    fn deny(self, deny: Deny) -> Option<Authenticated>;
    fn fence(self, fence: Fence) -> Option<Authenticated>;
}

impl Asked for Serving<'_, '_> {
    fn head(mut self, head: Head) -> Said {
        let hash = head.forwarded.voucher.authorized.hash;
        said(Service::head(&mut self, head), hash)
    }

    fn append(mut self, append: Append) -> Told {
        let hash = append.forwarded.voucher.authorized.hash;
        told(Service::append(&mut self, append), hash)
    }

    fn train(mut self, train: Train) -> Result<Option<Trained>, TrainError> {
        Service::train(&mut self, train)
    }

    fn deny(mut self, deny: Deny) -> Option<Authenticated> {
        Service::deny(&mut self, deny)
    }

    fn fence(mut self, fence: Fence) -> Option<Authenticated> {
        Service::fence(&mut self, fence)
    }
}

/// A request a collector sent through its front, which holds it until the
/// worker answers.
struct Pipe {
    client: IngestClient,
    server: IngestServer,
    reply: Reply,
}

thread_local! {
    /// The pipes of the requests [`sent`] made and no answer took yet, by
    /// the hash of their messages.
    static PIPES: RefCell<HashMap<[u8; 32], VecDeque<Pipe>>> = RefCell::default();
}

/// Returns what the collector that sent the request whose messages hash to
/// `hash` reads of `answered`, the worker's answer, once the front passes
/// it on.
fn said(answered: Result<Answered, Unchecked>, hash: [u8; 32]) -> Said {
    let pipe = PIPES.with_borrow_mut(|pipes| pipes.get_mut(&hash).and_then(VecDeque::pop_front));
    let Pipe {
        mut client,
        mut server,
        reply,
    } = pipe.expect("a request the tests sent");
    let denied = matches!(answered, Ok(Answered::Denied(_)));
    match answered {
        Ok(Answered::Authenticated(answer)) => server.answer(reply, answer),
        Ok(Answered::Denied(denied)) => server.deny(reply, denied),
        Ok(Answered::Unavailable) => server.unavailable(reply),
        Err(unchecked) => return Said::Unchecked(unchecked),
    }
    let mut out = Vec::new();
    server.drain_output(&mut out);
    client.push(&out);
    let said = match client.next_event().unwrap().expect("an answer") {
        Event::Head {
            answer: Ok(head), ..
        } => Said::Head(head),
        Event::Append {
            answer: Ok(appended),
            ..
        } => Said::Appended(appended),
        Event::Append {
            answer: Err(AppendFailure::Corrupt(corrupt)),
            ..
        } => Said::Corrupt(corrupt),
        Event::Head {
            answer: Err(Failure::Denied),
            ..
        }
        | Event::Append {
            answer: Err(AppendFailure::Failure(Failure::Denied)),
            ..
        } => Said::Denied,
        Event::Head {
            answer: Err(Failure::Unavailable),
            ..
        }
        | Event::Append {
            answer: Err(AppendFailure::Failure(Failure::Unavailable)),
            ..
        } => Said::Unavailable,
        other => panic!("no worker answers {other:?}"),
    };
    assert_eq!(said == Said::Denied, denied, "{said:?}");
    if denied {
        assert_eq!(client.next_event().unwrap(), Some(Event::End(Reason::Done)));
    }
    said
}

/// Returns the request `send` makes a collector send, as its front reads it,
/// and keeps the collector and the front's end for [`said`].
fn sent(send: impl FnOnce(&mut IngestClient)) -> Sent {
    let limits = wire::Limits {
        line_ceiling: CEILING,
        max_in_flight: 1,
    };
    let mut client = IngestClient::new(limits, connection_key_root().keys(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = IngestServer::new(
        limits,
        Budget::new(
            u64::MAX,
            Duration::from_secs(1),
            std::rc::Rc::new(taipe_wire::OsRandom),
        ),
    );
    server.push(&bytes);
    let (request, reply) = match server.next_request(SystemClock.now()).unwrap().unwrap() {
        Request::Head { sent, reply, .. } | Request::Append { sent, reply, .. } => (sent, reply),
    };
    PIPES.with_borrow_mut(|pipes| {
        pipes.entry(request.hash).or_default().push_back(Pipe {
            client,
            server,
            reply,
        });
    });
    request
}

/// Returns `sent` as its front forwards it, under a voucher for it as
/// `stream`'s identity's on `topic`.
fn forwarded(sent: Sent, topic: TopicId, stream: &StreamId) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: stream.identity,
        topic,
        named: false,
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

/// Returns what the collector that sent the append whose messages hash to
/// `hash` reads of `stored`, the worker's answer, as [`said`] does.
fn told(stored: Result<Stored, Unchecked>, hash: [u8; 32]) -> Told {
    match stored {
        Ok(Stored {
            answered,
            trainable,
        }) => Told {
            said: said(Ok(answered), hash),
            trainable,
        },
        Err(unchecked) => Told {
            said: said(Err(unchecked), hash),
            trainable: None,
        },
    }
}

fn committed(told: Told) -> log::Head {
    match told.said {
        Said::Appended(Appended::Committed(head)) => head,
        other => panic!("not committed: {other:?}"),
    }
}

fn appended(told: Told) -> Said {
    told.said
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Said::Head(None)
    );
    let first = committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n", "two\n"]),
    )));
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Said::Head(Some(first))
    );
    let second = committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(first, &["three\n"]),
    )));
    assert_eq!((second.seq, second.end), (3, 14));
}

/// The system's monotonic clock, moved on by [`Stepped::STEP`] each time it
/// is read.
struct Stepped(std::cell::Cell<taipe_core::clock::Instant>);

impl Stepped {
    const STEP: Duration = Duration::from_millis(3);

    fn new() -> Self {
        Self(std::cell::Cell::new(SystemClock.now()))
    }
}

impl taipe_core::clock::Clock for Stepped {
    fn now(&self) -> taipe_core::clock::Instant {
        let now = self.0.get() + Self::STEP;
        self.0.set(now);
        now
    }

    fn wall(&self) -> jiff::Timestamp {
        SystemClock.wall()
    }
}

#[test]
fn an_append_the_log_commits_moves_the_append_counters_by_what_it_added() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let (clock, metrics) = (Stepped::new(), MemoryMetrics::new());
    let stream = stream("a.jsonl");
    let sent = after(log::Head::empty(0), &["one TOKENABCDEFGH\n", "two\n"]);
    let mut serve = |sent: &log::Append| {
        worker
            .serving(&KEYS, CEILING, &clock, &metrics, &NoopTopicMetrics)
            .append(append(TOPIC, &stream, sent))
    };
    let head = committed(serve(&sent));
    assert_eq!(
        appended(serve(&sent)),
        Said::Appended(Appended::Duplicate(head))
    );
    let mut stale = after(head, &["three\n"]);
    stale.start += 1;
    assert_eq!(
        appended(serve(&stale)),
        Said::Appended(Appended::Conflict(head))
    );
    committed(serve(&after(head, &[])));
    drop(worker);

    let stored = entries(&logs, TOPIC);
    assert_eq!(
        stored[0].kept,
        Kept::Whole(Bytes::from_static(b"one [RDCTD]\n"))
    );
    let counted = [
        table::INGEST_APPENDS,
        table::INGEST_ENTRIES,
        table::INGEST_LINE_BYTES,
        table::INGEST_STORED_BYTES,
    ]
    .map(|counter| metrics.counter(counter));
    assert_eq!(counted, [2, 2, 18 + 4, 12 + 4]);
    let timed = metrics.histogram(table::INGEST_COMMIT_DURATION);
    assert_eq!(timed.buckets.iter().sum::<u64>() + timed.above, 2);
    assert_eq!(timed.sum, 2 * Unit::micros(Stepped::STEP));
}

#[test]
fn per_topic_ingest_metrics_track_overflow_and_survive_restart() {
    let other_topic = TopicId([0xee; 16]);
    let manifest = TopicManifest::new(vec![TopicEntry {
        id: TOPIC.0,
        name: "tracked".to_owned(),
    }])
    .unwrap();
    let page_fd =
        TopicMetricsPage::create(&topic::TOPIC_TABLE, "ingest-worker", manifest.len()).unwrap();
    let page =
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "ingest-worker", &manifest).unwrap();

    let mut logs = memory(&[TOPIC, other_topic]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let clock = Stepped::new();
    let stream = stream("a.jsonl");

    let sent_tracked = after(log::Head::empty(0), &["one TOKENABCDEFGH\n", "two\n"]);
    let head_tracked = committed(
        worker
            .serving(&KEYS, CEILING, &clock, &*METRICS, &page)
            .append(append(TOPIC, &stream, &sent_tracked)),
    );
    assert_eq!(
        appended(
            worker
                .serving(&KEYS, CEILING, &clock, &*METRICS, &page)
                .append(append(TOPIC, &stream, &sent_tracked))
        ),
        Said::Appended(Appended::Duplicate(head_tracked))
    );
    let mut conflict = after(head_tracked, &["three\n"]);
    conflict.start += 1;
    assert_eq!(
        appended(
            worker
                .serving(&KEYS, CEILING, &clock, &*METRICS, &page)
                .append(append(TOPIC, &stream, &conflict))
        ),
        Said::Appended(Appended::Conflict(head_tracked))
    );
    committed(
        worker
            .serving(&KEYS, CEILING, &clock, &*METRICS, &page)
            .append(append(TOPIC, &stream, &after(head_tracked, &[]))),
    );

    let sent_other = after(log::Head::empty(0), &["untracked\n"]);
    committed(
        worker
            .serving(&KEYS, CEILING, &clock, &*METRICS, &page)
            .append(append(other_topic, &stream, &sent_other)),
    );
    drop(worker);

    let assert_counts = |reader: &TopicMetricsPage| {
        assert_eq!(
            [
                topic::INGEST_TOPIC_APPENDS,
                topic::INGEST_TOPIC_ENTRIES,
                topic::INGEST_TOPIC_LINE_BYTES,
                topic::INGEST_TOPIC_STORED_BYTES,
            ]
            .map(|counter| reader.counter(TopicSlot::Tracked(0), counter)),
            [2, 2, 18 + 4, 12 + 4]
        );
        let tracked_dur =
            reader.histogram(TopicSlot::Tracked(0), topic::INGEST_TOPIC_COMMIT_DURATION);
        assert_eq!(
            tracked_dur.buckets.iter().sum::<u64>() + tracked_dur.above,
            2
        );
        assert_eq!(tracked_dur.sum, 2 * Unit::micros(Stepped::STEP));

        assert_eq!(
            [
                topic::INGEST_TOPIC_APPENDS,
                topic::INGEST_TOPIC_ENTRIES,
                topic::INGEST_TOPIC_LINE_BYTES,
                topic::INGEST_TOPIC_STORED_BYTES,
            ]
            .map(|counter| reader.counter(TopicSlot::Other, counter)),
            [1, 1, 10, 10]
        );
        let other_dur = reader.histogram(TopicSlot::Other, topic::INGEST_TOPIC_COMMIT_DURATION);
        assert_eq!(other_dur.buckets.iter().sum::<u64>() + other_dur.above, 1);
        assert_eq!(other_dur.sum, Unit::micros(Stepped::STEP));
    };

    assert_counts(&page);
    drop(page);
    let restarted =
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "ingest-worker", &manifest).unwrap();
    assert_counts(&restarted);
}

#[test]
fn an_append_stores_its_stream_at_the_wall_clocks_time() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    let wall = Wall::at(Timestamp(1_800_000_000_000));

    let first = committed(
        worker
            .serving(&KEYS, CEILING, &wall, &*METRICS, &NoopTopicMetrics)
            .append(append(
                TOPIC,
                &stream,
                &after(log::Head::empty(0), &["one\n"]),
            )),
    );
    wall.set(Timestamp(1_800_000_000_007));
    let sent = after(first, &["two\n"]);
    committed(
        worker
            .serving(&KEYS, CEILING, &wall, &*METRICS, &NoopTopicMetrics)
            .append(append(TOPIC, &stream, &sent)),
    );
    wall.set(Timestamp(1_900_000_000_000));
    assert_eq!(
        appended(
            worker
                .serving(&KEYS, CEILING, &wall, &*METRICS, &NoopTopicMetrics)
                .append(append(TOPIC, &stream, &sent))
        ),
        Said::Appended(Appended::Duplicate(first.extended(&sent.lines)))
    );

    drop(worker);
    assert_eq!(
        logs.get(TOPIC).unwrap().streams(None, usize::MAX).unwrap(),
        [(stream, Timestamp(1_800_000_000_007))]
    );
}

#[test]
fn a_resend_is_a_duplicate_and_a_stale_append_a_conflict() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    let sent = after(log::Head::empty(0), &["one\n"]);
    let head = committed(
        worker
            .checked()
            .append(append(TOPIC, &stream, &sent.clone())),
    );

    assert_eq!(
        appended(worker.checked().append(append(TOPIC, &stream, &sent))),
        Said::Appended(Appended::Duplicate(head))
    );
    let mut stale = after(head, &["two\n"]);
    stale.start += 1;
    assert_eq!(
        appended(worker.checked().append(append(TOPIC, &stream, &stale))),
        Said::Appended(Appended::Conflict(head))
    );
}

#[test]
fn a_corrupt_append_is_refused() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let mut corrupt = after(log::Head::empty(0), &["one\n"]);
    let computed = corrupt.after;
    corrupt.after = Digest::of(b"something else");

    assert_eq!(
        worker
            .checked()
            .append(append(TOPIC, &stream("a.jsonl"), &corrupt.clone()))
            .said,
        Said::Corrupt(Corrupt {
            claimed: corrupt.after,
            computed,
        })
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_stub_with_a_chaining_value_altered_is_corrupt_and_nothing_is_stored() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let cuts = Cuts::new(CEILING, 1024, 1024).unwrap();
    let (prefix, suffix) = (Bytes::from(vec![b'a'; 1024]), Bytes::from(vec![b'b'; 1024]));
    let mut values = vec![7; cuts.chaining_value_count() * 32];
    let honest = Stub::new(cuts, prefix.clone(), suffix.clone(), values.clone().into()).unwrap();
    let claimed = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code-cli"),
        vec![Line::Stub(honest)],
    )
    .after;
    values[31] ^= 1;
    let forged = Stub::new(cuts, prefix, suffix, values.into()).unwrap();
    let mut sent = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code-cli"),
        vec![Line::Stub(forged)],
    );
    sent.after = claimed;

    let said = worker
        .checked()
        .append(append(TOPIC, &stream("a.jsonl"), &sent))
        .said;
    assert!(
        matches!(said, Said::Corrupt(Corrupt { claimed: got, .. }) if got == claimed),
        "{said:?}"
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_topic_without_a_log_is_refused() {
    let mut logs = memory(&[]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Said::Denied);
    assert_eq!(
        appended(worker.checked().append(append(
            TOPIC,
            &stream,
            &after(log::Head::empty(0), &["one\n"])
        ))),
        Said::Denied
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
    let mut worker = Worker::new(&mut broken, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Said::Unavailable
    );
    assert_eq!(
        appended(worker.checked().append(append(
            TOPIC,
            &stream,
            &after(log::Head::empty(0), &["one\n"])
        ))),
        Said::Unavailable
    );
}

fn append_records(worker: &mut Worker<'_>, topic: TopicId, records: &[Vec<u8>]) -> Told {
    let stream = stream("a.jsonl");
    let Said::Head(head) = worker.checked().head(head(topic, &stream)) else {
        panic!("no head");
    };
    let mut head = head.unwrap_or(log::Head::empty(0));
    let mut last = None;
    for record in records {
        let line = Line::Whole(Bytes::copy_from_slice(record));
        let sent = log::Append::continuing(head, Harness::from("claude-code-cli"), vec![line]);
        head = head.extended(&sent.lines);
        last = Some(worker.checked().append(append(topic, &stream, &sent)));
    }
    last.expect("records to append")
}

#[test]
fn appends_report_the_topics_trainable_bytes() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stored = worker.checked().append(append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n", "two\n"]),
    ));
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    assert_eq!(
        train(&mut worker, 0, 2 * MIB),
        Err(TrainError::Log(LogError::Storage("unreadable".into())))
    );
}

#[test]
fn a_training_samples_no_more_than_the_largest_sample() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stored = worker.checked().append(append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n"]),
    ));
    assert!(matches!(
        stored.said,
        Said::Appended(Appended::Committed(_))
    ));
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

    fn store(
        &mut self,
        commit: &log::backend::Commit,
        at: Timestamp,
    ) -> Result<log::Stored, StorageError> {
        self.0.store(commit, at)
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    assert!(Worker::new(&mut MemoryLogs::default(), &mut registry, config).is_err());
}

type Served = thread::JoinHandle<(MemoryLogs, Result<(), taipe_ipc::Error>)>;

fn start(topics: &'static [TopicId]) -> (UnixStream, Served) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut logs = memory(topics);
        let mut registry = MemoryRegistry::new().reader();
        let served = Worker::new(&mut logs, &mut registry, config())
            .unwrap()
            .serve(
                Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &KEYS,
                CEILING,
                INCARNATION,
                MAX_FRAME,
                &SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
                &(),
                Duration::MAX,
            )
            .map(drop)
            .map_err(|failed| failed.error);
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
        let append = append(TOPIC, &stream, &next);
        let hash = append.forwarded.voucher.authorized.hash;
        replies.push((client.call(append), hash));
    }
    for (reply, hash) in replies {
        committed(told(reply.await.unwrap(), hash));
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

    let path = Bytes::from_static(b"session-\xff.jsonl");
    let stream = StreamId::new(IdentityId([1; 16]), path);
    let hash = |head: &Head| head.forwarded.voucher.authorized.hash;
    let (unknown, stored) = (head(OTHER, &stream), head(TOPIC, &stream));
    let first = append(TOPIC, &stream, &after(log::Head::empty(0), &["one\n"]));
    let hashes = (
        hash(&unknown),
        first.forwarded.voucher.authorized.hash,
        hash(&stored),
    );
    let unknown = client.call(unknown);
    let appended = client.call(first);
    let stored = client.call(stored);

    assert_eq!(said(unknown.await.unwrap(), hashes.0), Said::Denied);
    let first = committed(told(appended.await.unwrap(), hashes.1));
    assert_eq!(
        said(stored.await.unwrap(), hashes.2),
        Said::Head(Some(first))
    );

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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Said::Head(None)
    );
    committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    assert_eq!(worker.checked().head(head(OTHER, &stream)), Said::Denied);
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
    assert!(logs.get(OTHER).is_none());
}

#[test]
fn a_topic_refused_before_it_was_registered_is_found_after() {
    let mut logs = MemoryLogs::default();
    let mut writer = registry(&[]);
    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");

    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Said::Denied);
    writer.apply(create_topic(TOPIC), Timestamp(1)).unwrap();
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream)),
        Said::Head(None)
    );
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));

    writer
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    let synced = worker.sync(&());
    assert_eq!(synced.removed, []);
    assert_eq!(synced.failed.len(), 1);
    assert_eq!(worker.checked().head(head(TOPIC, &stream)), Said::Denied);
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let synced = worker.sync(&());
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();

    let synced = worker.sync(&());
    assert_eq!(synced.created, [TOPIC]);
    assert_eq!(synced.removed, [DELETED]);
    assert_eq!(synced.orphans, [ORPHAN]);
    assert!(synced.failed.is_empty());

    let again = worker.sync(&());
    assert!(again.created.is_empty() && again.removed.is_empty() && again.orphans.is_empty());
    writer.apply(create_topic(OTHER), Timestamp(2)).unwrap();
    assert_eq!(worker.sync(&()).created, [OTHER]);
    drop(worker);
    assert_eq!(logs.topics().unwrap(), [TOPIC, OTHER, ORPHAN]);
}

#[test]
fn a_failed_sync_is_tried_again_without_a_change() {
    let mut broken = Broken;
    let mut registry = registry(&[TOPIC]).reader();
    let mut worker = Worker::new(&mut broken, &mut registry, config()).unwrap();
    assert_eq!(worker.sync(&()).failed.len(), 1);
    assert_eq!(worker.sync(&()).failed.len(), 1);
}

#[test]
fn sync_at_waits_out_the_interval_from_the_last_sync() {
    let mut logs = MemoryLogs::default();
    let mut writer = registry(&[]);
    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let start = SystemClock.now();

    assert!(worker.sync_at(start, &()).is_some());
    writer.apply(create_topic(TOPIC), Timestamp(1)).unwrap();
    assert!(
        worker
            .sync_at(start + Duration::from_millis(999), &())
            .is_none()
    );
    let synced = worker.sync_at(start + Duration::from_secs(1), &()).unwrap();
    assert_eq!(synced.created, [TOPIC]);
    assert!(
        worker
            .sync_at(start + Duration::from_millis(1500), &())
            .is_none()
    );
}

#[test]
fn a_worker_ticks_only_when_its_sync_is_due_while_an_unarchiving_is_in_progress() {
    let mut writer = registry(&[TOPIC]);
    writer
        .apply(
            Change::ArchiveTopic {
                id: TOPIC,
                end: log::End::start(TOPIC),
            },
            Timestamp(1),
        )
        .unwrap();
    writer
        .begin(Operation::Unarchiving {
            id: OperationId([9; 16]),
            topic: TOPIC,
            end: log::End::start(TOPIC),
        })
        .unwrap();
    let mut logs = MemoryLogs::default();
    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let now = SystemClock.now();
    let later = |millis| now + Duration::from_millis(millis);

    assert_eq!(worker.next_tick(now), Duration::ZERO);
    worker.tick(now, &());
    assert_eq!(worker.next_tick(now), config().sync);
    assert_eq!(worker.next_tick(later(400)), Duration::from_millis(600));
    assert_eq!(worker.next_tick(later(1400)), Duration::ZERO);
    assert_eq!(
        taipe_ipc::Tick::next_tick(
            &worker.serving(
                &KEYS,
                1,
                &taipe_core::clock::SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
            ),
            later(400)
        ),
        Some(Duration::from_millis(600))
    );
}

#[test]
fn a_served_worker_fails_with_its_channel() {
    let serve = |hello: &[u8], max_frame| {
        let registry = MemoryRegistry::new();
        let mut reader = registry.reader();
        let mut logs = MemoryLogs::default();
        let (mut front, mut theirs) = net::UnixStream::pair().unwrap();
        std::io::Write::write_all(&mut front, hello).unwrap();
        front.shutdown(std::net::Shutdown::Write).unwrap();
        Worker::new(&mut logs, &mut reader, config())
            .unwrap()
            .serve(
                Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &KEYS,
                1 << 20,
                INCARNATION,
                max_frame,
                &SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
                &(),
                Duration::MAX,
            )
    };
    let hello = hello(b"backup");
    let mismatched = serve(&hello, MAX_FRAME);
    assert!(matches!(
        mismatched,
        Err(ServeError {
            peer: Some(Peer::Front),
            error: taipe_ipc::Error::Mismatch { .. }
        })
    ));
    let report = mismatched.unwrap_err().to_string();
    assert!(report.starts_with("the front's channel: "), "{report}");
    assert!(matches!(
        serve(&hello, 10),
        Err(ServeError {
            peer: Some(Peer::Front),
            error: taipe_ipc::Error::TooLarge { max: 10, .. }
        })
    ));
}

fn hello(protocol: &[u8]) -> Vec<u8> {
    let mut hello = Vec::new();
    taipe_ipc::frame::write_frame(&mut hello, MAX_FRAME, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(protocol);
        Ok(())
    })
    .unwrap();
    hello
}

#[test]
fn a_worker_serving_the_backup_server_names_its_channel_when_it_ends_or_fails() {
    let serve = |backup_hello: Vec<u8>| {
        let (done, served) = std::sync::mpsc::channel();
        let front_hello = hello(b"ingest");
        thread::spawn(move || {
            let registry = MemoryRegistry::new();
            let mut reader = registry.reader();
            let mut logs = MemoryLogs::default();
            let (mut front, mut front_theirs) = net::UnixStream::pair().unwrap();
            let (mut backup, mut backup_theirs) = net::UnixStream::pair().unwrap();
            std::io::Write::write_all(&mut front, &front_hello).unwrap();
            std::io::Write::write_all(&mut backup, &backup_hello).unwrap();
            backup.shutdown(std::net::Shutdown::Write).unwrap();
            let ended = Worker::new(&mut logs, &mut reader, config())
                .unwrap()
                .serve(
                    Channels {
                        front: &mut front_theirs,
                        backup: Some((&mut backup_theirs, MAX_FRAME)),
                    },
                    &KEYS,
                    1 << 20,
                    INCARNATION,
                    MAX_FRAME,
                    &SystemClock,
                    &*METRICS,
                    &NoopTopicMetrics,
                    &(),
                    Duration::MAX,
                );
            done.send(ended).unwrap();
            drop(front);
        });
        served.recv_timeout(Duration::from_secs(10)).unwrap()
    };
    assert!(matches!(serve(hello(b"backup")), Ok(Peer::Backup)));
    let mismatched = serve(hello(b"ingest"));
    assert!(matches!(
        mismatched,
        Err(ServeError {
            peer: Some(Peer::Backup),
            error: taipe_ipc::Error::Mismatch { .. }
        })
    ));
    let report = mismatched.unwrap_err().to_string();
    assert!(
        report.starts_with("the backup server's channel: "),
        "{report}"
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
        let served = Worker::new(&mut logs, &mut registry, config)
            .unwrap()
            .serve(
                Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &KEYS,
                CEILING,
                INCARNATION,
                MAX_FRAME,
                &SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
                &(),
                Duration::MAX,
            )
            .map(drop)
            .map_err(|failed| failed.error);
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let s = stream("a.jsonl");
    let first = committed(worker.checked().append(append(
        TOPIC,
        &s,
        &after(log::Head::empty(0), &["one\n"]),
    )));

    writer.begin(archiving(TOPIC)).unwrap();
    assert_eq!(worker.sync(&()).stopped, [TOPIC]);
    assert_eq!(worker.sync(&()).stopped, []);
    let authorized_before = append(TOPIC, &s, &after(first, &["two\n"]));
    assert_eq!(
        appended(worker.checked().append(authorized_before)),
        Said::Unavailable
    );
    assert_eq!(
        worker.checked().head(head(TOPIC, &s)),
        Said::Head(Some(first))
    );

    writer.end_operation().unwrap();
    assert_eq!(worker.sync(&()).resumed, [TOPIC]);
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
    let mut worker = Worker::new(logs, &mut reader, config()).unwrap();
    let s = stream("a.jsonl");
    committed(
        worker
            .checked()
            .append(append(TOPIC, &s, &after(log::Head::empty(0), &["one\n"]))),
    );
    writer.begin(archiving(TOPIC)).unwrap();
    assert_eq!(worker.sync(&()).stopped, [TOPIC]);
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    assert_eq!(worker.sync(&()).removed_archived, [TOPIC]);
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream("a.jsonl"))),
        Said::Denied
    );
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn a_topic_unarchived_since_the_worker_last_read_the_registry_is_written() {
    let mut logs = memory(&[TOPIC]);
    let mut writer = registry(&[TOPIC]);
    let mut reader = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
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
    assert_eq!(worker.sync(&()).ended_elsewhere.len(), 1);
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

/// Returns a registry where `topic` was archived and then unarchived
/// without its log being put in place.
fn stranded(topic: TopicId) -> MemoryRegistry {
    let mut registry = registry(&[topic]);
    let end = log::End {
        lsn: Lsn(3),
        topic_chain: topic.seed(),
    };
    registry
        .apply(Change::ArchiveTopic { id: topic, end }, Timestamp(1))
        .unwrap();
    registry
        .begin(Operation::Unarchiving {
            id: OperationId([9; 16]),
            topic,
            end,
        })
        .unwrap();
    registry
        .apply(Change::UnarchiveTopic { id: topic }, Timestamp(2))
        .unwrap();
    registry
}

#[test]
fn an_unarchived_topic_without_a_log_is_unavailable_reported_and_given_none() {
    let mut logs = MemoryLogs::default();
    let writer = stranded(TOPIC);
    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let synced = worker.sync(&());
    assert_eq!(synced.stranded, [TOPIC]);
    assert_eq!(synced.created, []);
    drop(worker);

    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let s = stream("a.jsonl");
    let log = Log::start();
    worker.tick(SystemClock.now(), &());
    let logged = log.take();
    assert!(
        logged.contains("the unarchived topic has no log"),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");

    let log = Log::start();
    assert_eq!(worker.checked().head(head(TOPIC, &s)), Said::Unavailable);
    let logged = log.take();
    assert!(
        logged.contains("the unarchived topic has no log"),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");

    let log = Log::start();
    let appended = appended(worker.checked().append(append(
        TOPIC,
        &s,
        &after(log::Head::empty(0), &["one\n"]),
    )));
    let logged = log.take();
    assert_eq!(appended, Said::Unavailable);
    assert!(
        logged.contains("the unarchived topic has no log"),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn a_restoring_worker_reports_no_unarchived_topic_without_a_log() {
    let mut logs = MemoryLogs::default();
    let mut registry = stranded(TOPIC).reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config())
        .unwrap()
        .restoring();

    let synced = worker.sync(&());
    assert_eq!(synced.stranded, []);
    assert_eq!(synced.created, []);
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let synced = worker.sync(&());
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let synced = worker.sync(&());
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let synced = worker.sync(&());
    assert_eq!(synced.removed_staged, [OTHER]);
    assert_eq!(synced.removed_archived, []);
    assert_eq!(synced.ended_elsewhere, []);
    drop(worker);
    assert_eq!(logs.staged_topics().unwrap(), [TOPIC]);
    assert!(logs.get(TOPIC).is_some());

    writer.end_operation().unwrap();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let synced = worker.sync(&());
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
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
        let failed: Vec<Option<TopicId>> = worker
            .sync(&())
            .failed
            .into_iter()
            .map(|(topic, _)| topic)
            .collect();
        assert_eq!(failed, [listable.then_some(OTHER)]);
        assert_eq!(worker.sync(&()).failed.len(), 1);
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let sync = |worker: &mut Worker<'_>| {
        let synced = worker.sync(&());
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
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let sync = |worker: &mut Worker<'_>, failing: bool| {
        fails.set(failing);
        let synced = worker.sync(&());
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

#[test]
fn a_request_runs_as_its_vouchers_identity_on_its_vouchers_topic() {
    let mut logs = memory(&[TOPIC, OTHER]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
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
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    let genuine = || append(TOPIC, &stream, &after(log::Head::empty(0), &["one\n"]));

    let mut forged = genuine();
    forged.forwarded.voucher.authorized.topic = OTHER;
    let mut bad_mac = genuine();
    bad_mac.forwarded.mac[0] ^= 1;
    let expired = expiring(SystemClock.now().as_nanos());
    for (request, answer, level) in [
        (forged, Unchecked::Rejected, "ERROR"),
        (bad_mac, Unchecked::Rejected, "DEBUG"),
        (expired, Unchecked::Expired, "DEBUG"),
    ] {
        let log = Log::start();
        let appended = worker.checked().append(request);
        let logged = log.take();
        assert_eq!(appended.said, Said::Unchecked(answer));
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
        Said::Unchecked(Unchecked::Rejected)
    );
    committed(
        worker
            .checked()
            .append(expiring(SystemClock.now().as_nanos() + 60_000_000_000)),
    );
    drop(worker);
    assert_eq!(entries(&logs, TOPIC).len(), 1);
}

#[test]
fn the_worker_refuses_an_append_past_its_own_line_ceiling() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let request = append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n"]),
    );
    let log = Log::start();
    let appended = worker
        .serving(
            &KEYS,
            259,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        )
        .append(request);
    let logged = log.take();
    assert_eq!(appended.said, Said::Unchecked(Unchecked::Rejected));
    assert!(logged.contains("ERROR"), "{logged}");
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_head_that_cannot_be_read_fails_the_request() {
    let mut logs = OneTopic(TOPIC, UnreadableLog(MemoryLog::new(TOPIC), true));
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    assert_eq!(
        worker.checked().head(head(TOPIC, &stream("a.jsonl"))),
        Said::Unavailable
    );
}

/// Returns the head request `stream`'s collector sends, as its front
/// forwards it once its ACL server denied it.
fn denied_head(stream: &StreamId) -> Deny {
    let sent = sent(|client| {
        client.head(&stream.path).unwrap();
    });
    let voucher = voucher_key().deny(CONNECTION, None, sent.method, sent.id, sent.hash);
    Deny {
        denied: Forwarded::new(voucher, sent),
    }
}

#[test]
fn a_request_its_acl_server_denied_is_answered_denied_under_its_connections_response_key() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let append = append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n"]),
    );
    let sent = Sent {
        method: append.forwarded.voucher.authorized.method,
        id: append.forwarded.voucher.authorized.id,
        hash: append.forwarded.voucher.authorized.hash,
        bytes: append.forwarded.bytes,
        mac: append.forwarded.mac,
    };
    let voucher = voucher_key().deny(CONNECTION, None, sent.method, sent.id, sent.hash);
    let hash = sent.hash;
    let denied = worker
        .checked()
        .deny(Deny {
            denied: Forwarded::new(voucher, sent),
        })
        .expect("a genuine denial is answered");
    assert_eq!(said(Ok(Answered::Denied(denied)), hash), Said::Denied);
    drop(worker);
    assert_eq!(entries(&logs, TOPIC), []);
}

#[test]
fn a_denial_whose_request_or_voucher_was_altered_gets_no_answer() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    let mut altered_bytes = denied_head(&stream);
    let mut bytes = altered_bytes.denied.bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    altered_bytes.denied.bytes = Bytes::from(bytes);
    let mut altered_hash = denied_head(&stream);
    altered_hash.denied.voucher.hash[0] ^= 1;
    let mut altered_mac = denied_head(&stream);
    altered_mac.denied.mac[0] ^= 1;
    let mut other_connection = denied_head(&stream);
    let voucher = other_connection.denied.voucher;
    other_connection.denied.voucher = voucher_key().deny(
        ConnectionId([9; ConnectionId::LEN]),
        None,
        voucher.method,
        voucher.id,
        voucher.hash,
    );
    for deny in [altered_bytes, altered_hash, altered_mac, other_connection] {
        let log = Log::start();
        let answer = worker.checked().deny(deny);
        let logged = log.take();
        assert!(answer.is_none());
        assert!(
            logged.contains("a forwarded request failed a check"),
            "{logged}"
        );
    }
}

#[test]
fn a_fence_voucher_gets_its_connections_end_fenced_carrying_the_fencing_hello() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let hello: jiff::Timestamp = "2026-11-25T12:00:00.123456789Z".parse().unwrap();
    let nanos = u64::try_from(hello.as_nanosecond()).unwrap();
    let end = worker
        .checked()
        .fence(Fence {
            voucher: voucher_key().fence(CONNECTION, nanos),
        })
        .expect("a genuine fence voucher is answered");

    let limits = wire::Limits {
        line_ceiling: CEILING,
        max_in_flight: 1,
    };
    let mut server = IngestServer::new(
        limits,
        Budget::new(
            u64::MAX,
            Duration::from_secs(1),
            std::rc::Rc::new(taipe_wire::OsRandom),
        ),
    );
    server.fence();
    server.fenced(Some(end.clone()));
    let mut out = Vec::new();
    server.drain_output(&mut out);
    let mut client = IngestClient::new(limits, connection_key_root().keys(CONNECTION));
    client.push(&out);
    assert_eq!(client.next_event().unwrap(), Some(Event::Fenced { hello }));

    let mut other = IngestClient::new(
        limits,
        connection_key_root().keys(ConnectionId([9; ConnectionId::LEN])),
    );
    other.push(&out);
    assert!(other.next_event().is_err());
}

#[test]
fn a_forged_fence_voucher_gets_no_end_and_is_reported_as_an_error() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let mut voucher = voucher_key().fence(CONNECTION, 1);
    voucher.hello += 1;
    let log = Log::start();
    let end = worker.checked().fence(Fence { voucher });
    let logged = log.take();
    assert!(end.is_none());
    assert!(
        logged.contains("a fence voucher failed a check"),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");
}

/// A log that cannot store anything.
struct UnstorableLog(MemoryLog);

impl LogWrite for UnstorableLog {
    fn head(&self, stream: &StreamId) -> Result<Option<log::Head>, StorageError> {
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

    fn store(
        &mut self,
        _: &log::backend::Commit,
        _: Timestamp,
    ) -> Result<log::Stored, StorageError> {
        Err(StorageError::new("the disk is full"))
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
        self.0.trainable()
    }

    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, log::TrainError> {
        self.0.train(trained, sample)
    }
}

#[test]
fn an_append_the_log_cannot_store_is_unavailable_and_reported_as_an_error() {
    let mut logs = OneTopic(TOPIC, UnstorableLog(MemoryLog::new(TOPIC)));
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let request = append(
        TOPIC,
        &stream("a.jsonl"),
        &after(log::Head::empty(0), &["one\n"]),
    );
    let log = Log::start();
    let told = worker.checked().append(request);
    let logged = log.take();
    assert_eq!(told.said, Said::Unavailable);
    assert!(logged.contains("the disk is full"), "{logged}");
    assert!(logged.contains("ERROR"), "{logged}");
}

#[test]
fn a_sync_beats_at_each_topic_of_the_registry() {
    const TOPICS: [TopicId; 4] = [
        TopicId([1; 16]),
        TopicId([2; 16]),
        TopicId([3; 16]),
        TopicId([4; 16]),
    ];
    let mut logs = MemoryLogs::default();
    let writer = registry(&TOPICS);
    let mut registry = writer.reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let (heartbeat, telling) = relay::Relay::new();
    let synced = worker.sync(&heartbeat);
    assert!(synced.read);
    assert_eq!(
        telling.rest().len(),
        2 * TOPICS.len(),
        "a beat at each topic it syncs and at each whose stop it checks"
    );
}

#[test]
fn an_ingest_worker_serves_once_a_sync_read_the_registry_and_beats_while_it_waits() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (heartbeat, telling) = relay::Relay::new();
    let server = thread::spawn(move || {
        let mut logs = memory(&[]);
        let mut registry = MemoryRegistry::new().reader();
        let _ = Worker::new(&mut logs, &mut registry, config())
            .unwrap()
            .serve(
                Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &KEYS,
                CEILING,
                INCARNATION,
                MAX_FRAME,
                &still::Still,
                &*METRICS,
                &NoopTopicMetrics,
                &heartbeat,
                Duration::ZERO,
            );
    });
    assert_eq!(
        telling.take(3),
        [relay::Told::Serving, relay::Told::Beat, relay::Told::Beat]
    );
    drop(ours);
    server.join().unwrap();
    assert!(!telling.rest().contains(&relay::Told::Serving));
}

/// A clock a second later at each look, so that every tick is due to sync.
#[derive(Default)]
struct Stepping(std::sync::atomic::AtomicU64);

impl taipe_core::clock::Clock for Stepping {
    fn now(&self) -> taipe_core::clock::Instant {
        let seconds = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        taipe_core::clock::Instant::from_nanos((seconds + 1) * 1_000_000_000)
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

#[test]
fn an_ingest_worker_serves_only_once_a_sync_has_read_the_registry() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (heartbeat, telling) = relay::Relay::new();
    let server = thread::spawn(move || {
        let mut logs = memory(&[]);
        let mut reader = MemoryRegistry::new().reader();
        let mut registry = taipe_core::registry::conformance::Unready {
            registry: &mut reader,
            failing: 2,
        };
        let _ = Worker::new(&mut logs, &mut registry, config())
            .unwrap()
            .serve(
                Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &KEYS,
                CEILING,
                INCARNATION,
                MAX_FRAME,
                &Stepping::default(),
                &*METRICS,
                &NoopTopicMetrics,
                &heartbeat,
                Duration::ZERO,
            );
    });
    assert_eq!(
        telling.take(4),
        [
            relay::Told::Beat,
            relay::Told::Beat,
            relay::Told::Serving,
            relay::Told::Beat
        ]
    );
    drop(ours);
    server.join().unwrap();
}

#[test]
fn conflict_and_early_training_reports_unpack_head_and_trainable_fields() {
    let mut logs = memory(&[TOPIC]);
    let mut registry = MemoryRegistry::new().reader();
    let mut worker = Worker::new(&mut logs, &mut registry, config()).unwrap();
    let stream = stream("a.jsonl");
    let first_head = committed(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["one\n"]),
    )));

    let log = Log::start();
    let conflict = appended(worker.checked().append(append(
        TOPIC,
        &stream,
        &after(log::Head::empty(0), &["other\n"]),
    )));
    let logged = log.take();
    assert_eq!(conflict, Said::Appended(Appended::Conflict(first_head)));
    assert!(
        logged.contains(&format!(
            "append conflicts with the head topic={TOPIC} generation={} end={} seq={}",
            first_head.generation, first_head.end, first_head.seq
        )),
        "{logged}"
    );
    assert!(!logged.contains("head="), "{logged}");
    assert!(!logged.contains("Head {"), "{logged}");

    let log = Log::start();
    let trained = worker.checked().train(taipe_roles::ingest::Train {
        topic: TOPIC,
        trained: 0,
        sample: 1024,
    });
    let logged = log.take();
    assert_eq!(trained, Err(taipe_roles::ingest::TrainError::NotDue));
    assert!(
        logged.contains(&format!(
            "training asked before the log is due topic={TOPIC} bytes={} trained=0",
            "one\n".len()
        )),
        "{logged}"
    );
    assert!(!logged.contains("trainable="), "{logged}");
    assert!(!logged.contains("Trainable {"), "{logged}");
}
