use std::future::poll_fn;
use std::net::IpAddr;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::os::unix::net;
use std::rc::Rc;
use std::sync::atomic::AtomicU64;
use std::task::Poll;
use std::thread;
use std::time::Duration;
use taipe_core::clock::Clock as _;

use bytes::Bytes;
use compio::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::UnixStream;
use curve25519_dalek::MontgomeryPoint;
use futures_util::future::join;
use taipe_core::clock::SystemClock;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{OneTopic, records};
use taipe_core::log::{
    self, Appended, Entry, Harness, IdentityId, Line, LogRead, LogWrite, Lsn, MemoryLog,
    MemoryLogs, ReadLimit, StorageError, StreamId, TopicId,
};
use taipe_core::registry::{
    Capability, Change, MemoryRegistry, Operation, OperationId, PublicKey, RegistryWrite,
};
use taipe_ipc::{Client, IncarnationId};
use taipe_metrics::table::{self, IngestFailure};
use taipe_metrics::{MemoryMetrics, MetricsRead};
use taipe_roles::acl::{self, Acl};
use taipe_roles::ingest::front::{Accepting, Config, Front, Source};
use taipe_roles::ingest::{self, Ingest, Worker};
use taipe_roles::key_holder::{self, KeyHolder};
use taipe_wire::auth;
use taipe_wire::ingest::{self as wire, AppendFailure, Event, Failure, IngestClient, Reason};
use taipe_wire::noise::{ClientHandshake, Established, ServerKey, ServerKeys, Transport};
use zeroize::Zeroizing;

pub mod keys;
mod reported;
mod seeded;
mod support;

use seeded::Seeded;

use reported::Log;
use support::{Arrivals, received, within_limit};

const TOPIC: TopicId = TopicId([1; 16]);
const WRITER: IdentityId = IdentityId([7; 16]);
const REVOKED: IdentityId = IdentityId([8; 16]);
const OTHER_WRITER: IdentityId = IdentityId([9; 16]);
const OTHER_TOPIC: TopicId = TopicId([2; 16]);
const OTHER_TOPIC_WRITER: IdentityId = IdentityId([10; 16]);
const SERVER: u8 = 42;
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 21;
const CONFIG: Config = Config {
    line_ceiling: NonZeroU64::new(1 << 20).unwrap(),
    max_in_flight: NonZeroU32::new(8).unwrap(),
    memory_budget: 64 << 20,
    max_connections: NonZeroUsize::new(64).unwrap(),
    max_connections_per_identity: NonZeroUsize::MIN,
    retry_after: Duration::from_secs(5),
    accepting: ACCEPTING,
};
const ACCEPTING: Accepting = Accepting {
    max_handshakes: NonZeroUsize::new(64).unwrap(),
    max_handshakes_per_source: NonZeroUsize::new(16).unwrap(),
    handshake_timeout_min: Duration::from_secs(10),
    handshake_timeout_max: Duration::from_secs(10),
    drain_timeout: Duration::from_secs(10),
    write_timeout: Duration::from_secs(10),
};
const BRIEF_HANDSHAKES: Config = Config {
    accepting: Accepting {
        handshake_timeout_min: Duration::from_millis(300),
        handshake_timeout_max: Duration::from_millis(300),
        ..ACCEPTING
    },
    ..CONFIG
};

/// Returns the X25519 public key of the private key of `n` bytes.
fn public(n: u8) -> [u8; 32] {
    MontgomeryPoint::mul_base_clamped([n; 32]).to_bytes()
}

/// Returns the private key byte of `identity`.
fn private_of(identity: IdentityId) -> u8 {
    identity.0[0]
}

fn apply(registry: &mut MemoryRegistry, change: Change) {
    registry.apply(change, Timestamp(0)).unwrap();
}

/// Returns a registry where `WRITER` and `OTHER_WRITER` write `TOPIC`,
/// `OTHER_TOPIC_WRITER` writes `OTHER_TOPIC`, and `REVOKED` is revoked.
fn registry() -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    for (id, name) in [(TOPIC, "topic"), (OTHER_TOPIC, "other topic")] {
        apply(
            &mut registry,
            Change::CreateTopic {
                id,
                name: name.into(),
            },
        );
    }
    let writers = [
        (WRITER, TOPIC),
        (REVOKED, TOPIC),
        (OTHER_WRITER, TOPIC),
        (OTHER_TOPIC_WRITER, OTHER_TOPIC),
    ];
    for (id, topic) in writers {
        apply(
            &mut registry,
            Change::AddIdentity {
                id,
                name: format!("collector {}", private_of(id)),
                key: PublicKey(public(private_of(id))),
                write_topic: Some(topic),
                allowances: std::collections::BTreeMap::new(),
                list: false,
            },
        );
    }
    apply(&mut registry, Change::RevokeIdentity { id: REVOKED });
    registry
}

async fn key_holder(limits: wire::Limits) -> Client<KeyHolder> {
    key_holder_lasting(limits, support::TTL).await
}

/// Starts a key holder whose connections last between half of `ttl` and
/// `ttl`.
async fn key_holder_lasting(limits: wire::Limits, ttl: Duration) -> Client<KeyHolder> {
    support::key_holder(SERVER, limits, ttl, INCARNATION, MAX_FRAME).await
}

/// Returns the caps the ACL server takes from `config`.
fn caps(config: &Config) -> acl::Caps {
    acl::Caps {
        connections: config.max_connections,
        per_identity: config.max_connections_per_identity,
    }
}

/// Starts an ingest ACL server on a thread of its own, reading `registry`,
/// with the caps of `CONFIG`.
async fn acl_server(registry: &MemoryRegistry) -> Client<Acl> {
    acl_server_with(registry, caps(&CONFIG)).await
}

async fn acl_server_with(registry: &MemoryRegistry, caps: acl::Caps) -> Client<Acl> {
    acl_server_on(registry, caps, jiff::Timestamp::now(), SystemClock).await
}

/// Starts an ingest ACL server on a thread of its own, reading `registry`,
/// admitting hellos newer than `started` and telling the time by `clock`.
async fn acl_server_on(
    registry: &MemoryRegistry,
    caps: acl::Caps,
    started: jiff::Timestamp,
    clock: impl taipe_core::clock::Clock + Send + 'static,
) -> Client<Acl> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let mut reader = registry.reader();
    thread::spawn(move || {
        let config = acl::Config {
            capabilities: vec![Capability::Write],
            freshness: Duration::from_secs(120),
            recorded: 256,
        };
        let tickets = support::tickets(auth::Listener::Ingest, public(SERVER));
        acl::Server::new(
            &mut reader,
            config,
            tickets,
            support::vouchers(),
            caps,
            started,
            &clock,
        )
        .serve(&mut theirs, INCARNATION, MAX_FRAME, &(), Duration::MAX)
        .unwrap();
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

/// A clock whose time of day stands still at its timestamp, on the system's
/// monotonic timeline.
struct FixedWall(jiff::Timestamp);

impl taipe_core::clock::Clock for FixedWall {
    fn now(&self) -> taipe_core::clock::Instant {
        SystemClock.now()
    }

    fn wall(&self) -> jiff::Timestamp {
        self.0
    }
}

type Served<L = MemoryLogs> = thread::JoinHandle<L>;

/// The ingest worker's thread and the task that drives the front's channel to
/// it.
struct Running<L = MemoryLogs> {
    served: Served<L>,
    driver: compio::runtime::JoinHandle<Result<(), taipe_ipc::Error>>,
}

impl<L> Running<L> {
    /// Returns the worker's logs once every holder of the channel is gone.
    async fn logs(self) -> L {
        self.driver.await.unwrap().unwrap();
        self.served.join().unwrap()
    }
}

fn worker() -> (UnixStream, Served) {
    let mut logs = MemoryLogs::default();
    logs.create(TOPIC);
    worker_with(logs)
}

fn worker_with<L: log::Logs + Send + 'static>(mut logs: L) -> (UnixStream, Served<L>) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || {
        let mut registry = MemoryRegistry::new().reader();
        let config = ingest::Config {
            rules: Vec::new(),
            sync: Duration::from_secs(1),
            backup_share: ingest::BackupShare::default(),
        };
        Worker::new(&mut logs, &mut registry, config)
            .unwrap()
            .serve(
                ingest::Channels {
                    front: &mut theirs,
                    backup: None,
                },
                &support::worker_keys(),
                CONFIG.line_ceiling.get(),
                INCARNATION,
                MAX_FRAME,
                &SystemClock,
                &MemoryMetrics::new(),
                &taipe_metrics::NoopTopicMetrics,
                &(),
                Duration::MAX,
            )
            .unwrap();
        logs
    });
    (UnixStream::from_std(ours).unwrap(), served)
}

async fn front_over<L>(stream: UnixStream, served: Served<L>) -> (Rc<Front>, Running<L>) {
    front_of(CONFIG, stream, served).await
}

async fn front_of<L>(
    config: Config,
    stream: UnixStream,
    served: Served<L>,
) -> (Rc<Front>, Running<L>) {
    front_lasting(config, support::TTL, stream, served).await
}

/// A front of `config` on the worker of `stream`, whose connections last
/// between half of `ttl` and `ttl`.
async fn front_lasting<L>(
    config: Config,
    ttl: Duration,
    stream: UnixStream,
    served: Served<L>,
) -> (Rc<Front>, Running<L>) {
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);
    let key_holder = key_holder_lasting(config.limits(), ttl).await;
    let acl = acl_server_with(&registry(), caps(&config)).await;
    let front = Front::new(
        config,
        ttl,
        vec![public(SERVER)],
        key_holder,
        acl,
        client,
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(MemoryMetrics::new()),
    )
    .unwrap();
    (Rc::new(front), Running { served, driver })
}

/// Waits until `front` serves `connections` connections past their
/// handshake.
async fn serving(front: &Front, connections: usize) {
    within_limit(async {
        while front.connections() != connections {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

/// A front on a worker and an ACL server reading `registry()`, and the
/// registry, whose changes the ACL server sees.
async fn front() -> (Rc<Front>, MemoryRegistry, Running) {
    front_with(CONFIG).await
}

async fn front_with(config: Config) -> (Rc<Front>, MemoryRegistry, Running) {
    front_recording(config, Rc::new(MemoryMetrics::new())).await
}

/// A front as [`front_with`] makes it, recording into `metrics`.
async fn front_recording(
    config: Config,
    metrics: Rc<MemoryMetrics>,
) -> (Rc<Front>, MemoryRegistry, Running) {
    let registry = registry();
    let acl = acl_server_with(&registry, caps(&config)).await;
    let (stream, served) = worker();
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);
    let key_holder = key_holder(config.limits()).await;
    let front = Front::new(
        config,
        support::TTL,
        vec![public(SERVER)],
        key_holder,
        acl,
        client,
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        metrics,
    )
    .unwrap();
    (Rc::new(front), registry, Running { served, driver })
}

/// Returns whatever `stream` receives until it ends.
async fn read_to_end(stream: &mut impl AsyncRead) -> Vec<u8> {
    let mut received = Vec::new();
    loop {
        let BufResult(read, chunk) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        if read.unwrap() == 0 {
            return received;
        }
        received.extend_from_slice(&chunk);
    }
}

/// Connects as `identity` through `arrivals`, completing the handshake.
async fn connect(arrivals: &Arrivals, identity: IdentityId) -> Collector<UnixStream> {
    shake(arrivals.arrive(1), identity).await
}

/// Completes a handshake as `identity` on `stream`.
async fn shake<S: AsyncRead + AsyncWrite>(stream: S, identity: IdentityId) -> Collector<S> {
    shake_at(stream, identity, jiff::Timestamp::now()).await
}

/// Completes a handshake as `identity` on `stream` with a hello sent at
/// `timestamp`.
async fn shake_at<S: AsyncRead + AsyncWrite>(
    stream: S,
    identity: IdentityId,
    timestamp: jiff::Timestamp,
) -> Collector<S> {
    shake_sending(stream, identity, timestamp, None).await
}

/// Heads a stalled collector queues, enough that their answers fill the
/// front's socket.
const FILLING: u64 = 400;

/// Connects as `identity` from a socket whose front end has the smallest
/// send buffer, with a client that sends any number of requests at once
/// and has queued [`FILLING`] heads, so that the front's writes stall once
/// the collector flushes them and reads nothing.
async fn connect_stalled(arrivals: &Arrivals, identity: IdentityId) -> Collector<UnixStream> {
    let (ours, theirs) = net::UnixStream::pair().unwrap();
    rustix::net::sockopt::set_socket_send_buffer_size(&theirs, 1).unwrap();
    arrivals.arrive_on(theirs, 1);
    let mut collector = shake_sending(
        UnixStream::from_std(ours).unwrap(),
        identity,
        jiff::Timestamp::now(),
        Some(u32::MAX),
    )
    .await;
    for n in 0..FILLING {
        collector.client.head(format!("/{n}").as_bytes()).unwrap();
    }
    collector
}

/// Completes a handshake as [`shake_at`] does, with a client that sends up
/// to `in_flight` requests at once, or as many as the reply announced.
async fn shake_sending<S: AsyncRead + AsyncWrite>(
    mut stream: S,
    identity: IdentityId,
    timestamp: jiff::Timestamp,
    in_flight: Option<u32>,
) -> Collector<S> {
    let (mut handshake, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(identity); 32],
        &public(SERVER),
        timestamp,
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let BufResult(written, _) = stream.write_all(hello).await;
    written.unwrap();
    let Established {
        transport,
        limits,
        keys: key,
        ..
    } = loop {
        let BufResult(read, chunk) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        assert_ne!(read.unwrap(), 0, "the server answered the hello");
        handshake.push(&chunk);
        if let Some(finished) = handshake.finish().unwrap() {
            break finished;
        }
    };
    let sending = in_flight.map_or(limits, |max_in_flight| wire::Limits {
        max_in_flight,
        ..limits
    });
    Collector {
        client: IngestClient::new(sending, key),
        hello: timestamp,
        limits,
        transport,
        stream,
        data: Vec::new(),
    }
}

struct Collector<S> {
    client: IngestClient,
    /// When its hello was sent.
    hello: jiff::Timestamp,
    /// What the reply announced.
    limits: wire::Limits,
    transport: Transport,
    stream: S,
    data: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite> Collector<S> {
    async fn flush(&mut self) {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        self.send(&out).await;
    }

    /// Sends `bytes` as the message layer's byte stream, sealed into frames.
    async fn send(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut frames = Vec::new();
        self.transport.seal(bytes, &mut frames).unwrap();
        let BufResult(written, _) = self.stream.write_all(frames).await;
        written.unwrap();
    }

    /// Returns the next event, reading as needed; `None` once the stream ends.
    async fn event(&mut self) -> Option<Event> {
        loop {
            self.transport.open(&mut self.data).unwrap();
            self.client.push(&self.data);
            self.data.clear();
            if let Some(event) = self.client.next_event().unwrap() {
                return Some(event);
            }
            let BufResult(read, chunk) =
                within_limit(self.stream.read(Vec::with_capacity(1 << 16))).await;
            if read.unwrap() == 0 {
                return None;
            }
            self.transport.push(&chunk);
        }
    }
}

fn after(head: log::Head, text: &str) -> log::Append {
    let lines = vec![Line::Whole(Bytes::copy_from_slice(text.as_bytes()))];
    log::Append::continuing(head, Harness::from("claude-code-cli"), lines)
}

fn entries(logs: &MemoryLogs) -> Vec<Entry> {
    logs.get(TOPIC)
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
}

#[compio::test]
async fn the_reply_announces_the_configured_limits_and_nothing_precedes_the_end() {
    let (front, _, _running) = front().await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    assert_eq!(
        collector.limits,
        wire::Limits {
            line_ceiling: CONFIG.line_ceiling.get(),
            max_in_flight: CONFIG.max_in_flight.get(),
        }
    );
    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    stop.send(()).unwrap();
    listening.await.unwrap();
}

#[compio::test]
async fn pipelined_appends_reach_the_log_in_the_order_sent() {
    let (front, _, running) = front().await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let path = b"/logs/a.jsonl";

    let id = collector.client.head(path).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );

    let mut head = log::Head::empty(0);
    let mut sent = Vec::new();
    for n in 0..CONFIG.max_in_flight.get() {
        let append = after(head, &format!("line {n}\n"));
        head = head.extended(&append.lines);
        sent.push((collector.client.append(path, &append).unwrap(), head));
    }
    collector.flush().await;
    for (id, head) in sent {
        assert_eq!(
            collector.event().await,
            Some(Event::Append {
                id,
                answer: Ok(Appended::Committed(head))
            })
        );
    }

    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);

    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    let logs = running.logs().await;
    let stored = entries(&logs);
    assert_eq!(stored.len(), CONFIG.max_in_flight.get() as usize);
    for (n, entry) in stored.iter().enumerate() {
        assert_eq!(
            entry.stream,
            StreamId::new(WRITER, Bytes::from_static(path))
        );
        assert_eq!(entry.seq, n as u64);
    }
}

struct Gated<L = MemoryLogs> {
    logs: L,
    gate: Option<std::sync::mpsc::Receiver<()>>,
}

impl<L: log::Logs> log::Logs for Gated<L> {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        if let Some(gate) = self.gate.take() {
            let _ = gate.recv();
        }
        self.logs.log(topic)
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        self.logs.create(topic)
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

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove_staged(topic)
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.staged_topics()
    }
}

/// A log that reports how each training it is asked for ends, failing the
/// first `failing` of them.
struct ReportingLog {
    log: MemoryLog,
    failing: usize,
    reports: std::sync::mpsc::Sender<Training>,
}

/// How a training ended: with a dictionary at the log's `trained` bytes, or
/// failed.
#[derive(Debug, PartialEq)]
enum Training {
    Trained(u64),
    Failed,
}

impl LogWrite for ReportingLog {
    fn head(&self, stream: &StreamId) -> Result<Option<log::Head>, StorageError> {
        self.log.head(stream)
    }

    fn end(&self) -> Result<log::End, StorageError> {
        LogWrite::end(&self.log)
    }

    fn digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<log::Digest>>, StorageError> {
        self.log.digests(stream, generation, offset, count)
    }

    fn store(
        &mut self,
        commit: &log::backend::Commit,
        at: Timestamp,
    ) -> Result<log::Stored, StorageError> {
        self.log.store(commit, at)
    }

    fn stop(
        &mut self,
        operation: taipe_core::registry::OperationId,
    ) -> Result<log::Stopped, StorageError> {
        self.log.stop(operation)
    }

    fn resume(&mut self) -> Result<(), StorageError> {
        self.log.resume()
    }

    fn stopped(&self) -> Result<Option<log::Stopped>, StorageError> {
        LogWrite::stopped(&self.log)
    }

    fn trainable(&self) -> Result<log::Trainable, StorageError> {
        self.log.trainable()
    }

    fn train(
        &mut self,
        trained: u64,
        sample: u64,
    ) -> Result<Option<log::Trained>, log::TrainError> {
        if self.failing > 0 {
            self.failing -= 1;
            let _ = self.reports.send(Training::Failed);
            return Err(log::TrainError::Failed("refused by the test".into()));
        }
        let outcome = self.log.train(trained, sample);
        if let Ok(Some(dictionary)) = &outcome {
            let _ = self.reports.send(Training::Trained(dictionary.trained));
        }
        outcome
    }
}

/// Appends records to a log failing its first `failing` trainings until it
/// reports `wanted` trainings, and returns them with the bytes sent.
async fn trainings(failing: usize, wanted: usize) -> (Vec<Training>, u64) {
    const MAX_RECORDS: usize = 20_000;
    const BATCH: usize = 8;
    let (reports, reported) = std::sync::mpsc::channel();
    let log = ReportingLog {
        log: MemoryLog::new(TOPIC),
        failing,
        reports,
    };
    let (stream, served) = worker_with(OneTopic(TOPIC, log));
    let (front, running) = front_over(stream, served).await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collector = connect(&arrivals, WRITER).await;

    let path = b"/logs/a.jsonl";
    let mut head = log::Head::empty(0);
    let mut sent = 0;
    let mut trainings = Vec::new();
    for first in (0..MAX_RECORDS).step_by(BATCH) {
        let batch = records(first, BATCH);
        for record in &batch {
            let lines = vec![Line::Whole(Bytes::copy_from_slice(record))];
            let append = log::Append::continuing(head, Harness::from("claude-code-cli"), lines);
            head = head.extended(&append.lines);
            collector.client.append(path, &append).unwrap();
            sent += record.len() as u64;
        }
        collector.flush().await;
        for _ in &batch {
            assert!(matches!(
                collector.event().await,
                Some(Event::Append { answer: Ok(_), .. })
            ));
        }
        trainings.extend(reported.try_iter());
        if trainings.len() >= wanted {
            break;
        }
    }
    assert!(
        trainings.len() >= wanted,
        "{trainings:?} after {sent} bytes"
    );

    collector.client.finish();
    collector.flush().await;
    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    running.logs().await;
    (trainings, sent)
}

#[compio::test]
async fn a_topic_that_grows_enough_is_trained() {
    let (trainings, sent) = trainings(0, 1).await;
    let [Training::Trained(at)] = trainings[..] else {
        panic!("{trainings:?}");
    };
    assert!((256 << 10..=sent).contains(&at), "trained at {at}");
}

#[compio::test]
async fn a_topic_that_keeps_growing_is_trained_again() {
    let (trainings, _) = trainings(0, 2).await;
    let [Training::Trained(first), Training::Trained(second)] = trainings[..] else {
        panic!("{trainings:?}");
    };
    assert!(second >= 4 * first, "trained at {first}, then {second}");
}

#[compio::test]
async fn a_topic_whose_training_failed_is_trained_once_it_grows() {
    let (trainings, _) = trainings(1, 2).await;
    assert!(
        matches!(trainings[..], [Training::Failed, Training::Trained(_)]),
        "{trainings:?}"
    );
}

/// Logs holding a reporting log for each of their topics, which create and
/// remove none.
struct ReportingLogs(Vec<(TopicId, ReportingLog)>);

impl log::Logs for ReportingLogs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        Ok(self
            .0
            .iter_mut()
            .find(|(id, _)| *id == topic)
            .map(|(_, log)| log as &mut dyn LogWrite))
    }

    fn create(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("these logs create no topic"))
    }

    fn close(&mut self, _: TopicId) {}

    fn remove(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs remove no topic"))
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Ok(self.0.iter().map(|(id, _)| *id).collect())
    }

    fn staged(&mut self, _: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Err(StorageError::new("these logs stage no log"))
    }

    fn move_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs stage no log"))
    }

    fn remove_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        Err(StorageError::new("these logs stage no log"))
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        Ok(Vec::new())
    }
}

/// Waits for the next training `reports` reports.
async fn reported(reports: &std::sync::mpsc::Receiver<Training>) -> Training {
    let deadline = SystemClock.now() + Duration::from_secs(10);
    loop {
        if let Ok(training) = reports.try_recv() {
            return training;
        }
        assert!(SystemClock.now() < deadline, "no training reported");
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[compio::test]
async fn a_topic_due_while_another_trains_is_trained_after_it() {
    let mut logs = Vec::new();
    let mut reports = Vec::new();
    for topic in [TOPIC, OTHER_TOPIC] {
        let (sender, receiver) = std::sync::mpsc::channel();
        let log = ReportingLog {
            log: MemoryLog::new(topic),
            failing: 0,
            reports: sender,
        };
        logs.push((topic, log));
        reports.push(receiver);
    }
    let (release, gate) = std::sync::mpsc::channel();
    let logs = Gated {
        logs: ReportingLogs(logs),
        gate: Some(gate),
    };
    let (stream, served) = worker_with(logs);
    let (front, running) = front_over(stream, served).await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collectors = Vec::new();
    for identity in [WRITER, OTHER_TOPIC_WRITER] {
        let collector = connect(&arrivals, identity).await;
        collectors.push(collector);
    }

    let path = b"/logs/a.jsonl";
    let lines = records(0, 800)
        .into_iter()
        .map(|record| Line::Whole(Bytes::from(record)))
        .collect();
    let append =
        log::Append::continuing(log::Head::empty(0), Harness::from("claude-code-cli"), lines);
    for collector in &mut collectors {
        collector.client.append(path, &append).unwrap();
        collector.flush().await;
        compio::time::sleep(Duration::from_millis(200)).await;
    }
    release.send(()).unwrap();
    for collector in &mut collectors {
        assert!(matches!(
            collector.event().await,
            Some(Event::Append { answer: Ok(_), .. })
        ));
    }
    for reports in &reports {
        assert!(matches!(reported(reports).await, Training::Trained(_)));
    }

    for mut collector in collectors {
        collector.client.finish();
        collector.flush().await;
    }
    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    running.logs().await;
}

async fn gated_front() -> (Rc<Front>, std::sync::mpsc::Sender<()>, Running<Gated>) {
    gated_front_lasting(support::TTL).await
}

/// A front as [`gated_front`] makes, whose connections last between half
/// of `ttl` and `ttl`.
async fn gated_front_lasting(
    ttl: Duration,
) -> (Rc<Front>, std::sync::mpsc::Sender<()>, Running<Gated>) {
    let (release, gate) = std::sync::mpsc::channel();
    let mut logs = Gated {
        logs: MemoryLogs::default(),
        gate: Some(gate),
    };
    logs.logs.create(TOPIC);
    let (stream, served) = worker_with(logs);
    let (front, running) = front_lasting(CONFIG, ttl, stream, served).await;
    (front, release, running)
}

/// The connection TTL of the tests of lifetimes: connections last between
/// 150 ms and 300 ms.
const BRIEF_TTL: Duration = Duration::from_millis(300);

#[compio::test]
async fn a_collector_still_connected_at_the_end_of_its_lifetime_is_ended_as_expired() {
    let (stream, served) = worker();
    let (front, _running) = front_lasting(CONFIG, BRIEF_TTL, stream, served).await;
    let arrivals = listen(&front);
    let connected = SystemClock.now();
    let mut collector = connect(&arrivals, WRITER).await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Expired)));
    assert_eq!(collector.event().await, None);
    let lasted = SystemClock.now() - connected;
    assert!(
        (BRIEF_TTL / 2..BRIEF_TTL * 10).contains(&lasted),
        "{lasted:?}"
    );
}

#[compio::test]
async fn an_append_in_flight_at_the_end_of_its_connections_lifetime_is_answered_before_the_end() {
    let (front, release, running) = gated_front_lasting(BRIEF_TTL).await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let path = b"/logs/a.jsonl";
    let append = after(log::Head::empty(0), "line\n");
    collector.client.append(path, &append).unwrap();
    collector.flush().await;
    compio::time::sleep(BRIEF_TTL * 2).await;
    release.send(()).unwrap();
    assert!(matches!(
        collector.event().await,
        Some(Event::Append {
            answer: Ok(log::Appended::Committed(_)),
            ..
        })
    ));
    assert_eq!(collector.event().await, Some(Event::End(Reason::Expired)));
    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    assert_eq!(entries(&running.logs().await.logs).len(), 1);
}

#[compio::test]
async fn requests_of_a_connection_gone_are_not_sent_to_the_worker() {
    let (front, release, running) = gated_front().await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let path = b"/logs/a.jsonl";
    let mut head = log::Head::empty(0);
    for n in 0..CONFIG.max_in_flight.get() {
        let append = after(head, &format!("line {n}\n"));
        head = head.extended(&append.lines);
        collector.client.append(path, &append).unwrap();
    }
    collector.flush().await;
    compio::time::sleep(Duration::from_millis(200)).await;
    drop(collector);
    compio::time::sleep(Duration::from_millis(200)).await;
    release.send(()).unwrap();
    compio::time::sleep(Duration::from_millis(300)).await;

    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    let stored = entries(&running.logs().await.logs);
    assert!(
        stored.len() < CONFIG.max_in_flight.get() as usize,
        "{} of the connection's requests were sent after it was gone",
        stored.len()
    );
}

#[compio::test]
async fn a_live_line_is_stored_ahead_of_another_collectors_backfill() {
    let (front, release, running) = gated_front().await;
    let (arrivals, stop, listening) = listen_until(&front);
    let mut backfill = connect(&arrivals, WRITER).await;
    let old = b"/logs/old.jsonl";
    let mut head = log::Head::empty(0);
    let mut sent = Vec::new();
    for n in 0..CONFIG.max_in_flight.get() {
        let append = after(head, &format!("old line {n}\n"));
        head = head.extended(&append.lines);
        sent.push(backfill.client.append(old, &append).unwrap());
    }
    backfill.flush().await;
    compio::time::sleep(Duration::from_millis(200)).await;

    let mut live = connect(&arrivals, OTHER_WRITER).await;
    let new = b"/logs/new.jsonl";
    let id = live
        .client
        .append(new, &after(log::Head::empty(0), "live line\n"))
        .unwrap();
    live.flush().await;
    compio::time::sleep(Duration::from_millis(200)).await;
    release.send(()).unwrap();

    assert!(matches!(
        live.event().await,
        Some(Event::Append { id: answered, answer: Ok(Appended::Committed(_)) }) if answered == id
    ));
    for id in sent {
        assert!(matches!(
            backfill.event().await,
            Some(Event::Append { id: answered, answer: Ok(Appended::Committed(_)) }) if answered == id
        ));
    }
    for collector in [&mut backfill, &mut live] {
        collector.client.finish();
        collector.flush().await;
        assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    }
    stop.send(()).unwrap();
    listening.await.unwrap();
    drop(front);
    let stored = entries(&running.logs().await.logs);
    let at = stored
        .iter()
        .position(|entry| entry.stream.path == new[..])
        .unwrap();
    assert_eq!(
        at, 2,
        "only the two appends in flight when it arrived went first"
    );
}

#[compio::test]
async fn a_revoked_identity_gets_no_reply() {
    let (front, _, _running) = front_with(BRIEF_HANDSHAKES).await;
    let mut stream = listen(&front).arrive(1);
    let (_, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(REVOKED); 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let BufResult(written, _) = stream.write_all(hello).await;
    written.unwrap();
    assert_eq!(read_to_end(&mut stream).await, b"");
}

#[compio::test]
async fn garbage_gets_no_reply_until_the_deadline() {
    let (front, _, _running) = front_with(BRIEF_HANDSHAKES).await;
    let mut stream = listen(&front).arrive(1);
    let opened = SystemClock.now();
    let BufResult(written, _) = stream.write_all(vec![0x5a; 4096]).await;
    written.unwrap();
    assert_eq!(read_to_end(&mut stream).await, b"");
    assert!((SystemClock.now() - opened) >= Duration::from_millis(250));
}

#[compio::test]
async fn a_revocation_reaches_an_open_connection() {
    let metrics = Rc::new(MemoryMetrics::new());
    let (front, mut registry, _running) = front_recording(CONFIG, Rc::clone(&metrics)).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    serving(&front, 1).await;
    assert_eq!(metrics.gauge(table::INGEST_CONNECTIONS), 1);
    let first = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: first,
            answer: Ok(None)
        })
    );

    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let second = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: second,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    serving(&front, 0).await;
    assert_eq!(metrics.gauge(table::INGEST_CONNECTIONS), 0);
    assert_eq!(metrics.counter(table::INGEST_REQUESTS), 2);
    assert_eq!(failures(&metrics), [0, 1, 0, 0]);
    assert_eq!(metrics.gauge(table::INGEST_IN_FLIGHT_BYTES), 0);
}

/// Returns the requests the front counted as failed, by reason: busy,
/// denied, unavailable and unanswered.
fn failures(metrics: &MemoryMetrics) -> [u64; 4] {
    [
        IngestFailure::Busy,
        IngestFailure::Denied,
        IngestFailure::Unavailable,
        IngestFailure::Unanswered,
    ]
    .map(|reason| metrics.counter(table::INGEST_REQUESTS_FAILED.at(reason)))
}

#[compio::test]
async fn a_topic_being_archived_is_answered_unavailable_until_the_archiving_ends() {
    let metrics = Rc::new(MemoryMetrics::new());
    let (front, mut registry, _running) = front_recording(CONFIG, Rc::clone(&metrics)).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    registry
        .begin(Operation::Archiving {
            id: OperationId([9; 16]),
            topic: TOPIC,
        })
        .unwrap();
    let path = b"/a";

    let refused = collector.client.head(path).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: refused,
            answer: Err(Failure::Unavailable)
        })
    );
    registry.end_operation().unwrap();
    let answered = collector.client.head(path).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: answered,
            answer: Ok(None)
        })
    );
    assert_eq!(metrics.counter(table::INGEST_REQUESTS), 2);
    assert_eq!(failures(&metrics), [0, 0, 1, 0]);
}

#[compio::test]
async fn a_newer_connection_fences_the_older() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut older = connect(&arrivals, WRITER).await;
    let mut newer = connect(&arrivals, WRITER).await;
    assert_eq!(
        older.event().await,
        Some(Event::Fenced { hello: newer.hello })
    );
    assert_eq!(older.event().await, None);
    serving(&front, 1).await;

    let id = newer.client.head(b"/a").unwrap();
    newer.flush().await;
    assert_eq!(
        newer.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[compio::test]
async fn closing_every_connection_ends_each_with_its_reason() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    front.close_all(Reason::Shutdown);
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
    assert_eq!(collector.event().await, None);
}

#[compio::test]
async fn a_collector_that_breaks_the_protocol_is_ended() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    collector.send(&[0x01, 0x00]).await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
    assert_eq!(collector.event().await, None);
}

#[compio::test]
async fn a_frame_that_fails_ends_the_connection() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let mut frame = Vec::new();
    collector.transport.seal(b"bytes", &mut frame).unwrap();
    *frame.last_mut().unwrap() ^= 1;
    let BufResult(written, _) = collector.stream.write_all(frame).await;
    written.unwrap();
    read_to_end(&mut collector.stream).await;
}

#[compio::test]
async fn an_end_behind_a_full_window_is_answered() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let ids: Vec<u64> = (0..CONFIG.max_in_flight.get())
        .map(|n| collector.client.head(format!("/{n}").as_bytes()).unwrap())
        .collect();
    collector.client.finish();
    collector.flush().await;
    for id in ids {
        assert_eq!(
            collector.event().await,
            Some(Event::Head {
                id,
                answer: Ok(None)
            })
        );
    }
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
}

#[compio::test]
async fn a_connection_past_the_cap_is_told_to_come_back() {
    let config = Config {
        max_connections: NonZeroUsize::MIN,
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let arrivals = listen(&front);
    let mut first = connect(&arrivals, WRITER).await;
    let log = Log::start();
    let mut second = connect(&arrivals, OTHER_WRITER).await;
    let Some(Event::End(Reason::Busy { retry_after_ms })) = second.event().await else {
        panic!("the second connection is not told to come back");
    };
    assert!((2500..7500).contains(&retry_after_ms));
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "connection turned away source=192.0.2.1 retry_after_ms={retry_after_ms}"
        )),
        "{logged}"
    );
    assert_eq!(second.event().await, None);

    let id = first.client.head(b"/a").unwrap();
    first.flush().await;
    assert_eq!(
        first.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[test]
fn a_budget_too_small_for_two_windows_of_the_largest_requests_is_refused() {
    let floor = NonZeroU64::new(wire::MIN_LINE_CEILING).unwrap();
    for line_ceiling in [CONFIG.line_ceiling, floor] {
        let config = Config {
            line_ceiling,
            ..CONFIG
        };
        let windows = 2 * config.limits().largest_request() * u64::from(CONFIG.max_in_flight.get());
        for (memory_budget, refused) in [(windows - 1, true), (windows, false)] {
            let config = Config {
                memory_budget,
                ..config
            };
            assert_eq!(
                matches!(
                    config.validate(),
                    Err(taipe_roles::ingest::front::ConfigError::BudgetTooSmall)
                ),
                refused,
                "{config:?}"
            );
        }
    }
    let config = Config {
        memory_budget: 0,
        ..CONFIG
    };
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (stream, _served) = worker();
        let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        let acl = acl_server_with(&registry(), caps(&config)).await;
        let key_holder = key_holder(config.limits()).await;
        assert!(matches!(
            Front::new(
                config,
                support::TTL,
                vec![public(SERVER)],
                key_holder,
                acl,
                client,
                std::rc::Rc::new(taipe_wire::OsRandom),
                std::rc::Rc::new(taipe_core::clock::SystemClock),
                std::rc::Rc::new(MemoryMetrics::new()),
            ),
            Err(taipe_roles::ingest::front::ConfigError::BudgetTooSmall)
        ));
    });
}

/// Starts `front` accepting what the returned arrivals hand it.
fn listen(front: &Rc<Front>) -> Arrivals {
    let arrivals = Arrivals::default();
    let listener = arrivals.clone();
    let front = Rc::clone(front);
    compio::runtime::spawn(async move { front.run(listener, std::future::pending()).await })
        .detach();
    arrivals
}

/// Lets every other task run until it waits, so that what the front does with
/// what has arrived is done.
async fn settle() {
    for _ in 0..64 {
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await;
    }
}

#[compio::test]
async fn a_collector_appends_through_the_accept_loop() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = shake(arrivals.arrive(1), WRITER).await;
    let path = b"/a";
    let append = after(log::Head::empty(0), "accepted\n");
    let id = collector.client.append(path, &append).unwrap();
    collector.flush().await;
    assert!(matches!(
        collector.event().await,
        Some(Event::Append {
            id: answered,
            answer: Ok(Appended::Committed(_))
        }) if answered == id
    ));
}

#[compio::test]
async fn a_source_past_its_handshakes_is_closed_unread() {
    let config = Config {
        accepting: Accepting {
            max_handshakes_per_source: NonZeroUsize::new(2).unwrap(),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let arrivals = listen(&front);
    let first = arrivals.arrive(1);
    let second = arrivals.arrive(1);
    let mut third = arrivals.arrive(1);
    let elsewhere = arrivals.arrive(2);
    assert_eq!(read_to_end(&mut third).await, b"");
    for stream in [first, second, elsewhere] {
        shake(stream, WRITER).await;
    }
}

#[compio::test]
async fn past_the_handshakes_the_front_accepts_no_more_until_one_ends() {
    let config = Config {
        accepting: Accepting {
            max_handshakes: NonZeroUsize::MIN,
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let arrivals = listen(&front);
    let first = arrivals.arrive(1);
    settle().await;
    assert_eq!(arrivals.taken.get(), 1);
    let second = arrivals.arrive(2);
    settle().await;
    assert_eq!(
        arrivals.taken.get(),
        1,
        "the second waits while the first shakes hands"
    );
    drop(first);
    shake(second, WRITER).await;
    assert_eq!(arrivals.taken.get(), 2);
}

#[compio::test]
async fn an_idle_connection_is_closed_at_the_handshake_timeout() {
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_millis(300),
            handshake_timeout_max: Duration::from_millis(300),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let arrivals = listen(&front);
    let opened = SystemClock.now();
    let mut stream = arrivals.arrive(1);
    assert_eq!(read_to_end(&mut stream).await, b"");
    let held = SystemClock.now() - opened;
    assert!(
        (Duration::from_millis(250)..Duration::from_secs(2)).contains(&held),
        "held for {held:?}"
    );
}

#[test]
fn an_ipv6_source_is_its_64_and_a_mapped_ipv4_one_its_address() {
    let source = |address: &str| Source::from(address.parse::<IpAddr>().unwrap());
    assert_eq!(source("2001:db8:1:2::1"), source("2001:db8:1:2:ffff::9"));
    assert_ne!(source("2001:db8:1:2::1"), source("2001:db8:1:3::1"));
    assert_eq!(source("::ffff:192.0.2.7"), source("192.0.2.7"));
    assert_ne!(source("192.0.2.7"), source("192.0.2.8"));
    assert_eq!(source("2001:db8:1:2::1").to_string(), "2001:db8:1:2::/64");
    assert_eq!(source("192.0.2.7").to_string(), "192.0.2.7");
}

/// Starts `front` accepting what the returned arrivals hand it, until the
/// returned sender stops it; the handle resolves once its accept loop has
/// returned.
fn listen_until(
    front: &Rc<Front>,
) -> (
    Arrivals,
    futures_channel::oneshot::Sender<()>,
    compio::runtime::JoinHandle<()>,
) {
    let arrivals = Arrivals::default();
    let listener = arrivals.clone();
    let (stop, stopped) = futures_channel::oneshot::channel::<()>();
    let front = Rc::clone(front);
    let running = compio::runtime::spawn(async move {
        front
            .run(listener, async {
                let _ = stopped.await;
            })
            .await;
    });
    (arrivals, stop, running)
}

#[compio::test]
async fn stopping_closes_handshakes_in_progress_at_once() {
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(60),
            handshake_timeout_max: Duration::from_secs(60),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let (arrivals, stop, running) = listen_until(&front);
    let mut idle = arrivals.arrive(1);
    settle().await;
    let stopped = SystemClock.now();
    stop.send(()).unwrap();
    within_limit(running).await.unwrap();
    assert!((SystemClock.now() - stopped) < Duration::from_secs(5));
    assert_eq!(read_to_end(&mut idle).await, b"");
}

#[compio::test]
async fn stopping_ends_each_connection_once_it_has_answered() {
    let (front, _, _running) = front().await;
    let (arrivals, stop, running) = listen_until(&front);
    let mut collector = shake(arrivals.arrive(1), WRITER).await;
    stop.send(()).unwrap();
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
    assert_eq!(collector.event().await, None);
    within_limit(running).await.unwrap();
}

/// Returns a front whose worker reads requests but never answers them.
async fn stalled_front(config: Config, metrics: Rc<MemoryMetrics>) -> Rc<Front> {
    let registry = registry();
    let acl = acl_server_with(&registry, caps(&config)).await;
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let _ = taipe_ipc::serve::<Ingest>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |_, _| {
                loop {
                    thread::park();
                }
            },
        );
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    let key_holder = key_holder(config.limits()).await;
    Rc::new(
        Front::new(
            config,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            client,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            metrics,
        )
        .unwrap(),
    )
}

#[compio::test]
async fn connections_still_open_past_the_drain_timeout_are_dropped() {
    let config = Config {
        accepting: Accepting {
            drain_timeout: Duration::from_millis(300),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let metrics = Rc::new(MemoryMetrics::new());
    let front = stalled_front(config, Rc::clone(&metrics)).await;
    let (arrivals, stop, running) = listen_until(&front);
    let mut collector = shake(arrivals.arrive(1), WRITER).await;
    collector.client.head(b"/never").unwrap();
    collector.flush().await;
    settle().await;
    assert!(metrics.gauge(table::INGEST_IN_FLIGHT_BYTES) > 0);
    let stopped = SystemClock.now();
    stop.send(()).unwrap();
    within_limit(running).await.unwrap();
    let took = SystemClock.now() - stopped;
    assert!(
        (Duration::from_millis(250)..Duration::from_secs(5)).contains(&took),
        "took {took:?}"
    );
    assert_eq!(collector.event().await, None);
    assert_eq!(front.connections(), 0);
    assert_eq!(metrics.counter(table::INGEST_REQUESTS), 1);
    assert_eq!(failures(&metrics), [0, 0, 0, 1]);
    assert_eq!(metrics.gauge(table::INGEST_IN_FLIGHT_BYTES), 0);
}

#[compio::test]
async fn an_append_to_a_stopped_log_is_answered_unavailable_on_an_open_connection() {
    let mut logs = MemoryLogs::default();
    logs.create(TOPIC).stop(OperationId([9; 16])).unwrap();
    let (stream, served) = worker_with(logs);
    let (front, _running) = front_over(stream, served).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let path = b"/a";

    let id = collector
        .client
        .append(path, &after(log::Head::empty(0), "one\n"))
        .unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Append {
            id,
            answer: Err(AppendFailure::Failure(Failure::Unavailable))
        })
    );
    let id = collector.client.head(path).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

/// A key holder that tells the test the candidates of each hello it is
/// asked to answer, on `seen`, and answers once the test says `go`.
struct Held {
    client: Client<KeyHolder>,
    seen: std::sync::mpsc::Receiver<Vec<u32>>,
    go: std::sync::mpsc::Sender<()>,
}

impl Held {
    /// Starts one holding the server keys of `privates`, the primary first.
    async fn start(privates: Vec<[u8; 32]>) -> Self {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let (seen_tx, seen) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel::<()>();
        thread::spawn(move || {
            let keys = ServerKeys::new(
                privates
                    .into_iter()
                    .map(|private| ServerKey::new(Zeroizing::new(private)))
                    .collect(),
            );
            let server = key_holder::Server::new(
                keys,
                keys::ticket_key(),
                keys::connection_key_root(),
                CONFIG.limits(),
                support::TTL,
                std::sync::Arc::new(taipe_wire::OsRandom),
            )
            .unwrap();
            let _ = taipe_ipc::serve::<KeyHolder>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                |request, reply| {
                    let key_holder::Request::Handshake(handshake) = request;
                    seen_tx.send(handshake.candidates.clone()).unwrap();
                    go_rx.recv().unwrap();
                    reply.answer(handshake, |handshake| {
                        server.handshake(&handshake, SystemClock.now())
                    })
                },
            );
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<KeyHolder>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        Self { client, seen, go }
    }

    /// Waits until it is asked to answer a hello, and returns the hello's
    /// candidates.
    async fn asked(&self) -> Vec<u32> {
        received(&self.seen).await
    }
}

/// A front of `config` reading hellos to the keys whose public keys are
/// `keys`, which `key_holder` answers, on a worker and `acl`.
async fn front_holding(
    config: Config,
    keys: Vec<[u8; 32]>,
    key_holder: Client<KeyHolder>,
    acl: Client<Acl>,
) -> (Rc<Front>, Running) {
    let (stream, served) = worker();
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);
    let front = Front::new(
        config,
        support::TTL,
        keys,
        key_holder,
        acl,
        client,
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(MemoryMetrics::new()),
    )
    .unwrap();
    (Rc::new(front), Running { served, driver })
}

/// An ingest ACL server reading `registry()` that tells the test of each
/// request it is asked, and answers it once the test says so, telling the
/// test too of each answer to an `Admit`.
struct HeldAcl {
    client: Client<Acl>,
    asked: std::sync::mpsc::Receiver<acl::Request>,
    go: std::sync::mpsc::Sender<()>,
    admitted: std::sync::mpsc::Receiver<Result<acl::Admitted, acl::Refused>>,
}

impl HeldAcl {
    /// Starts one with the caps of `CONFIG`.
    async fn start() -> Self {
        Self::capped(caps(&CONFIG)).await
    }

    async fn capped(caps: acl::Caps) -> Self {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let (asked_tx, asked) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel::<()>();
        let (admitted_tx, admitted) = std::sync::mpsc::channel();
        let registry = registry();
        let started = jiff::Timestamp::now();
        thread::spawn(move || {
            let mut reader = registry.reader();
            let config = acl::Config {
                capabilities: vec![Capability::Write],
                ..acl::Config::default()
            };
            let tickets = support::tickets(auth::Listener::Ingest, public(SERVER));
            let mut server = acl::Server::new(
                &mut reader,
                config,
                tickets,
                support::vouchers(),
                caps,
                started,
                &taipe_core::clock::SystemClock,
            );
            let _ = taipe_ipc::serve::<Acl>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                |request, reply| {
                    if asked_tx.send(request.clone()).is_err() || go_rx.recv().is_err() {
                        return Err(taipe_ipc::Error::Closed);
                    }
                    let acl::Request::Admit(admit) = request else {
                        return acl::dispatch(&mut server, request, reply);
                    };
                    reply.answer(admit, |admit| {
                        let answer = acl::Service::admit(&mut server, admit);
                        let _ = admitted_tx.send(answer.clone());
                        answer
                    })
                },
            );
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        Self {
            client,
            asked,
            go,
            admitted,
        }
    }

    /// Waits until it is asked, and returns the request.
    async fn asked(&self) -> acl::Request {
        received(&self.asked).await
    }

    /// Waits until it is asked, lets it answer, and returns the request.
    async fn answered(&self) -> acl::Request {
        let asked = self.asked().await;
        self.go.send(()).unwrap();
        asked
    }
}

#[compio::test]
async fn a_collector_reconnecting_once_its_connection_ended_is_admitted_and_fences_nothing_live() {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut first, _) = join(connect(&arrivals, WRITER), held.answered()).await;
    first.client.finish();
    first.flush().await;
    assert_eq!(first.event().await, Some(Event::End(Reason::Done)));
    let closed_and_admitted = async {
        held.answered().await;
        held.answered().await;
    };
    let (mut second, ()) = join(connect(&arrivals, WRITER), closed_and_admitted).await;
    let admitted = held.admitted.try_iter().last();
    let Some(Ok(acl::Admitted::Accepted { identity, .. })) = admitted else {
        panic!("{admitted:?}");
    };
    assert_eq!(identity, WRITER);
    second.client.finish();
    second.flush().await;
    assert_eq!(second.event().await, Some(Event::End(Reason::Done)));
}

/// Returns the connection that `request`, an `Admit`, names.
fn admitting(request: &acl::Request) -> auth::ConnectionId {
    let acl::Request::Admit(admit) = request else {
        panic!("{request:?} is not an admit");
    };
    admit.ticket.connection
}

fn closed(request: &acl::Request) -> auth::ConnectionId {
    let acl::Request::Closed(closed) = request else {
        panic!("{request:?} is not a closed");
    };
    closed.connection
}

async fn write(stream: &mut UnixStream, bytes: &[u8]) {
    let BufResult(written, _) = stream.write_all(bytes.to_vec()).await;
    written.unwrap();
}

/// Reads the reply to `handshake`'s hello from `stream`, failing the test if
/// the stream ends first or the reply does not complete the handshake.
async fn replied(handshake: &mut ClientHandshake<wire::Limits>, stream: &mut UnixStream) {
    loop {
        let BufResult(read, chunk) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        assert_ne!(read.unwrap(), 0, "the server answered the hello");
        handshake.push(&chunk);
        if handshake.finish().unwrap().is_some() {
            return;
        }
    }
}

#[compio::test]
async fn bytes_after_a_hello_before_its_reply_leave_it_unanswered_and_unadmitted() {
    let held = Held::start(vec![[SERVER; 32]]).await;
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(2),
            handshake_timeout_max: Duration::from_secs(2),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let acl = acl_server(&registry()).await;
    let (front, _running) =
        front_holding(config, vec![public(SERVER)], held.client.clone(), acl).await;
    let arrivals = listen(&front);
    let (mut handshake, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let mut stream = arrivals.arrive(1);
    let log = Log::start();
    write(&mut stream, &hello).await;
    assert_eq!(held.asked().await, [0]);
    write(&mut stream, b"x").await;
    compio::time::sleep(Duration::from_millis(200)).await;
    held.go.send(()).unwrap();
    assert_eq!(read_to_end(&mut stream).await, b"");
    let logged = log.take();
    assert!(
        logged.contains("bytes arrived after a hello, before its reply source=192.0.2.1"),
        "{logged}"
    );

    let mut again = arrivals.arrive(1);
    write(&mut again, &hello).await;
    assert_eq!(held.asked().await, [0]);
    held.go.send(()).unwrap();
    replied(&mut handshake, &mut again).await;
}

/// The length of a hello's Noise message.
const NOISE_HELLO: usize = 1306;

/// The private key of the server's primary key, which no hello of these
/// tests pins.
const PRIMARY: u8 = 41;

/// A front on a held key holder holding a primary key and the server's key
/// as its previous one, of `config`, with a hello of `WRITER` to the
/// previous key padded with at least one byte.
async fn front_with_a_previous_key(
    config: Config,
) -> (
    Held,
    Rc<Front>,
    Running,
    ClientHandshake<wire::Limits>,
    Vec<u8>,
) {
    let wall = jiff::Timestamp::constant(1_800_000_000, 0);
    let started = wall - jiff::SignedDuration::from_secs(1);
    let acl = acl_server_on(&registry(), caps(&config), started, FixedWall(wall)).await;
    let (handshake, hello) = writer_hello_at(wall, Seeded(AtomicU64::new(0)));
    assert!(hello.len() > NOISE_HELLO);
    let held = Held::start(vec![[PRIMARY; 32], [SERVER; 32]]).await;
    let keys = vec![public(PRIMARY), public(SERVER)];
    let (front, running) = front_holding(config, keys, held.client.clone(), acl).await;
    (held, front, running, handshake, hello)
}

#[compio::test]
async fn a_hello_to_a_previous_key_whose_padding_follows_its_first_call_is_answered_on_a_second() {
    let (held, front, _running, mut handshake, hello) = front_with_a_previous_key(CONFIG).await;
    let mut stream = listen(&front).arrive(1);
    write(&mut stream, &hello[..NOISE_HELLO]).await;
    assert_eq!(held.asked().await, [0, 1]);
    held.go.send(()).unwrap();
    compio::time::sleep(Duration::from_millis(300)).await;
    write(&mut stream, &hello[NOISE_HELLO..]).await;
    assert_eq!(held.asked().await, [1]);
    held.go.send(()).unwrap();
    replied(&mut handshake, &mut stream).await;
}

#[compio::test]
async fn a_hello_whose_padding_comes_with_its_noise_message_takes_one_call() {
    let (held, front, _running, mut handshake, hello) = front_with_a_previous_key(CONFIG).await;
    let mut stream = listen(&front).arrive(1);
    write(&mut stream, &hello).await;
    assert_eq!(held.asked().await, [0, 1]);
    held.go.send(()).unwrap();
    replied(&mut handshake, &mut stream).await;
    assert!(held.seen.try_recv().is_err(), "one call");
}

#[compio::test]
async fn a_hello_whose_padding_arrives_while_its_call_waits_is_passed_whole_in_one_call() {
    let (held, front, _running, mut handshake, hello) = front_with_a_previous_key(CONFIG).await;
    let arrivals = listen(&front);
    let (mut first_handshake, first_hello) = writer_hello_at(
        jiff::Timestamp::constant(1_799_999_999, 500_000_000),
        taipe_wire::OsRandom,
    );
    let mut first = arrivals.arrive(1);
    write(&mut first, &first_hello).await;
    assert_eq!(held.asked().await, [0, 1]);
    let mut stream = arrivals.arrive(2);
    write(&mut stream, &hello[..NOISE_HELLO]).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    write(&mut stream, &hello[NOISE_HELLO..]).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    held.go.send(()).unwrap();
    replied(&mut first_handshake, &mut first).await;
    assert_eq!(held.asked().await, [0, 1]);
    held.go.send(()).unwrap();
    replied(&mut handshake, &mut stream).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    assert!(held.seen.try_recv().is_err(), "one call for each hello");
}

#[compio::test]
async fn a_byte_past_the_padding_its_key_holder_named_leaves_a_hello_unanswered() {
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(2),
            handshake_timeout_max: Duration::from_secs(2),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (held, front, _running, _, hello) = front_with_a_previous_key(config).await;
    let mut stream = listen(&front).arrive(1);
    write(&mut stream, &hello[..NOISE_HELLO]).await;
    assert_eq!(held.asked().await, [0, 1]);
    held.go.send(()).unwrap();
    compio::time::sleep(Duration::from_millis(100)).await;
    write(&mut stream, &[&hello[NOISE_HELLO..], b"x"].concat()).await;
    assert_eq!(read_to_end(&mut stream).await, b"");
    assert!(held.seen.try_recv().is_err(), "no second call");
}

#[compio::test]
async fn a_hello_whose_padding_never_arrives_is_closed_at_the_deadline_unanswered() {
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(1),
            handshake_timeout_max: Duration::from_secs(1),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (held, front, _running, _, hello) = front_with_a_previous_key(config).await;
    let mut stream = listen(&front).arrive(1);
    write(&mut stream, &hello[..hello.len() - 1]).await;
    assert_eq!(held.asked().await, [0, 1]);
    held.go.send(()).unwrap();
    assert_eq!(read_to_end(&mut stream).await, b"");
    assert!(held.seen.try_recv().is_err(), "no second call");
}

#[compio::test]
async fn a_hello_its_key_holder_fails_to_answer_gets_no_reply() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let _ = taipe_ipc::serve::<KeyHolder>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |_, _| Err(taipe_ipc::Error::Closed),
        );
    });
    let (key_holder, driver) =
        Client::<KeyHolder>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    compio::runtime::spawn(driver).detach();
    let acl = acl_server(&registry()).await;
    let (front, _running) =
        front_holding(BRIEF_HANDSHAKES, vec![public(SERVER)], key_holder, acl).await;
    let mut stream = listen(&front).arrive(1);
    let (_, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    write(&mut stream, &hello).await;
    assert_eq!(read_to_end(&mut stream).await, b"");
}

#[compio::test]
async fn a_hello_whose_ticket_its_acl_server_fails_to_answer_gets_no_reply() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let _ = taipe_ipc::serve::<Acl>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |_, _| Err(taipe_ipc::Error::Closed),
        );
    });
    let (acl, driver) =
        Client::<Acl>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    compio::runtime::spawn(driver).detach();
    let (stream, _served) = worker();
    let (worker, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    let key_holder = key_holder(CONFIG.limits()).await;
    let front = Rc::new(
        Front::new(
            BRIEF_HANDSHAKES,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            worker,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(MemoryMetrics::new()),
        )
        .unwrap(),
    );
    let mut stream = listen(&front).arrive(1);
    let (_, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    write(&mut stream, &hello).await;
    assert_eq!(read_to_end(&mut stream).await, b"");
}

#[compio::test]
async fn a_connection_reset_during_its_handshake_gives_up_its_handshake() {
    let config = Config {
        accepting: Accepting {
            max_handshakes_per_source: NonZeroUsize::new(1).unwrap(),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let listener = compio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = Rc::clone(&front);
    compio::runtime::spawn(async move { running.run(listener, std::future::pending()).await })
        .detach();
    let mut reset = compio::net::TcpStream::connect(address).await.unwrap();
    let BufResult(written, _) = reset.write_all(b"the start of a hello").await;
    written.unwrap();
    compio::time::sleep(Duration::from_millis(100)).await;
    rustix::net::sockopt::set_socket_linger(&reset, Some(Duration::ZERO)).unwrap();
    drop(reset);
    let deadline = SystemClock.now() + Duration::from_secs(5);
    loop {
        let mut stream = compio::net::TcpStream::connect(address).await.unwrap();
        let (_, hello) = ClientHandshake::<wire::Limits>::start(
            &[private_of(WRITER); 32],
            &public(SERVER),
            jiff::Timestamp::now(),
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap();
        let BufResult(written, _) = stream.write_all(hello).await;
        written.unwrap();
        let BufResult(read, _) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        if read.unwrap() > 0 {
            return;
        }
        assert!(
            SystemClock.now() < deadline,
            "the reset connection still holds its source's one handshake"
        );
        compio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Starts a client of `WRITER`, and returns it with its hello.
fn writer_hello() -> (ClientHandshake<wire::Limits>, Vec<u8>) {
    writer_hello_at(jiff::Timestamp::now(), taipe_wire::OsRandom)
}

/// Starts a client of `WRITER` at `now` drawing from `random`, and returns
/// it with its hello.
fn writer_hello_at(
    now: jiff::Timestamp,
    random: impl taipe_wire::Random + Send + Sync + 'static,
) -> (ClientHandshake<wire::Limits>, Vec<u8>) {
    ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        now,
        std::sync::Arc::new(random),
    )
    .unwrap()
}

#[compio::test]
async fn hellos_whose_connections_left_while_they_waited_cost_the_key_holder_nothing() {
    let held = Held::start(vec![[SERVER; 32]]).await;
    let acl = acl_server(&registry()).await;
    let (front, _running) =
        front_holding(CONFIG, vec![public(SERVER)], held.client.clone(), acl).await;
    let arrivals = listen(&front);
    let mut first = arrivals.arrive(1);
    write(&mut first, &writer_hello().1).await;
    held.asked().await;
    drop(first);
    for _ in 0..5 {
        let mut abandoned = arrivals.arrive(1);
        write(&mut abandoned, &writer_hello().1).await;
        compio::time::sleep(Duration::from_millis(20)).await;
        drop(abandoned);
    }
    let (mut handshake, hello) = writer_hello();
    let mut live = arrivals.arrive(1);
    write(&mut live, &hello).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    assert!(held.seen.try_recv().is_err(), "one call at a time");
    held.go.send(()).unwrap();
    held.asked().await;
    held.go.send(()).unwrap();
    replied(&mut handshake, &mut live).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        held.seen.try_recv().is_err(),
        "no call for a hello whose connection left"
    );
}

#[compio::test]
async fn a_byte_after_a_hello_while_its_ticket_is_admitted_leaves_it_unanswered() {
    let held = HeldAcl::start().await;
    let acl = held.client.clone();
    let key_holder = key_holder(CONFIG.limits()).await;
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(2),
            handshake_timeout_max: Duration::from_secs(2),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _running) = front_holding(config, vec![public(SERVER)], key_holder, acl).await;
    let mut stream = listen(&front).arrive(1);
    let log = Log::start();
    write(&mut stream, &writer_hello().1).await;
    held.asked().await;
    write(&mut stream, b"x").await;
    compio::time::sleep(Duration::from_millis(200)).await;
    held.go.send(()).unwrap();
    assert_eq!(read_to_end(&mut stream).await, b"");
    let logged = log.take();
    assert!(
        logged.contains("bytes arrived after a hello, before its reply source=192.0.2.1"),
        "{logged}"
    );
}

#[compio::test]
async fn a_refused_hello_reports_its_source() {
    let mut reg = registry();
    apply(&mut reg, Change::RevokeIdentity { id: WRITER });
    let acl = acl_server(&reg).await;
    let key_holder = key_holder(CONFIG.limits()).await;
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_millis(300),
            handshake_timeout_max: Duration::from_millis(300),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let (front, _running) = front_holding(config, vec![public(SERVER)], key_holder, acl).await;
    let mut stream = listen(&front).arrive(7);
    let log = Log::start();
    write(&mut stream, &writer_hello().1).await;
    assert_eq!(read_to_end(&mut stream).await, b"");
    let logged = log.take();
    assert!(
        logged.contains("hello refused source=192.0.2.7"),
        "{logged}"
    );
}

/// A front on a worker and `held`, whose replies announce `CONFIG`'s limits.
async fn front_on(held: &HeldAcl) -> (Rc<Front>, Running) {
    let key_holder = key_holder(CONFIG.limits()).await;
    let config = Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(2),
            handshake_timeout_max: Duration::from_secs(2),
            ..ACCEPTING
        },
        ..CONFIG
    };
    front_holding(
        config,
        vec![public(SERVER)],
        key_holder,
        held.client.clone(),
    )
    .await
}

#[compio::test]
async fn the_acl_server_is_told_of_each_connection_that_closes_but_not_of_a_busy_one() {
    let held = HeldAcl::capped(acl::Caps {
        connections: NonZeroUsize::MIN,
        per_identity: NonZeroUsize::MIN,
    })
    .await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut first, admitted) = join(connect(&arrivals, WRITER), held.answered()).await;
    let (mut busy, _) = join(connect(&arrivals, OTHER_WRITER), held.answered()).await;
    assert!(matches!(
        busy.event().await,
        Some(Event::End(Reason::Busy { .. }))
    ));
    assert_eq!(busy.event().await, None);
    first.client.finish();
    first.flush().await;
    assert_eq!(first.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(closed(&held.answered().await), admitting(&admitted));
}

#[compio::test]
async fn a_hello_whose_client_left_while_its_ticket_was_admitted_fences_and_is_closed() {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut older, older_admitted) = join(connect(&arrivals, WRITER), held.answered()).await;
    let at = jiff::Timestamp::now();
    let (_, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        at,
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let mut left = arrivals.arrive(1);
    write(&mut left, &hello).await;
    let left_admitted = held.asked().await;
    drop(left);
    compio::time::sleep(Duration::from_millis(200)).await;
    held.go.send(()).unwrap();
    assert_eq!(older.event().await, Some(Event::Fenced { hello: at }));
    assert_eq!(older.event().await, None);
    let mut reported = vec![
        closed(&held.answered().await),
        closed(&held.answered().await),
    ];
    reported.sort();
    let mut wanted = vec![admitting(&older_admitted), admitting(&left_admitted)];
    wanted.sort();
    assert_eq!(reported, wanted);

    let earlier = at - jiff::SignedDuration::from_nanos(1);
    let (mut collector, _) = join(
        shake_at(arrivals.arrive(1), WRITER, earlier),
        held.answered(),
    )
    .await;
    let id = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    held.answered().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[compio::test]
async fn a_hello_left_unanswered_for_a_byte_after_it_still_fences() {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut older, older_admitted) = join(connect(&arrivals, WRITER), held.answered()).await;
    let mut newer = arrivals.arrive(1);
    write(&mut newer, &writer_hello().1).await;
    let newer_admitted = held.asked().await;
    write(&mut newer, b"x").await;
    compio::time::sleep(Duration::from_millis(200)).await;
    held.go.send(()).unwrap();
    assert!(matches!(older.event().await, Some(Event::Fenced { .. })));
    let mut reported = vec![
        closed(&held.answered().await),
        closed(&held.answered().await),
    ];
    reported.sort();
    let mut wanted = vec![admitting(&older_admitted), admitting(&newer_admitted)];
    wanted.sort();
    assert_eq!(reported, wanted);
    assert_eq!(read_to_end(&mut newer).await, b"");
}

#[compio::test]
async fn an_older_hello_after_a_newer_connection_is_told_to_come_back() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);
    let at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(1);
    let mut newer = shake_at(arrivals.arrive(1), WRITER, at).await;
    let earlier = at - jiff::SignedDuration::from_millis(1);
    let mut older = shake_at(arrivals.arrive(1), WRITER, earlier).await;
    assert!(matches!(
        older.event().await,
        Some(Event::End(Reason::Busy { .. }))
    ));
    let id = newer.client.head(b"/a").unwrap();
    newer.flush().await;
    assert_eq!(
        newer.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[compio::test]
async fn past_as_many_fenced_connections_draining_as_it_serves_a_fenced_one_is_cut_short() {
    let (release, gate) = std::sync::mpsc::channel();
    let mut logs = Gated {
        logs: MemoryLogs::default(),
        gate: Some(gate),
    };
    logs.logs.create(TOPIC);
    let (stream, served) = worker_with(logs);
    let config = Config {
        max_connections: NonZeroUsize::MIN,
        ..CONFIG
    };
    let (front, _running) = front_of(config, stream, served).await;
    let arrivals = listen(&front);
    let mut draining = connect(&arrivals, WRITER).await;
    let held = draining.client.head(b"/a").unwrap();
    draining.flush().await;
    compio::time::sleep(Duration::from_millis(100)).await;
    let mut cut = connect(&arrivals, WRITER).await;
    cut.client.head(b"/b").unwrap();
    cut.flush().await;
    compio::time::sleep(Duration::from_millis(100)).await;
    let fencing = SystemClock.now();
    let mut last = connect(&arrivals, WRITER).await;
    assert_eq!(cut.event().await, None);
    assert!(
        (SystemClock.now() - fencing) < Duration::from_secs(2),
        "closed after {:?}",
        (SystemClock.now() - fencing)
    );

    release.send(()).unwrap();
    assert_eq!(
        draining.event().await,
        Some(Event::Head {
            id: held,
            answer: Ok(None)
        })
    );
    assert_eq!(
        draining.event().await,
        Some(Event::Fenced { hello: cut.hello })
    );
    assert_eq!(draining.event().await, None);
    serving(&front, 1).await;
    let next = connect(&arrivals, WRITER).await;
    assert_eq!(
        last.event().await,
        Some(Event::Fenced { hello: next.hello })
    );
    assert_eq!(last.event().await, None);
    serving(&front, 1).await;
}

#[compio::test]
async fn a_request_read_after_the_admit_fencing_its_connection_goes_unanswered_and_ends_it_as_fenced()
 {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut older, _) = join(connect(&arrivals, WRITER), held.answered()).await;
    let at = jiff::Timestamp::now();
    let (_, hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(WRITER); 32],
        &public(SERVER),
        at,
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let mut newer = arrivals.arrive(1);
    write(&mut newer, &hello).await;
    assert!(matches!(held.asked().await, acl::Request::Admit(_)));
    let id = older.client.head(b"/a").unwrap();
    older.flush().await;
    compio::time::sleep(Duration::from_millis(200)).await;
    held.go.send(()).unwrap();
    assert!(matches!(
        held.answered().await,
        acl::Request::Authorize(acl::Authorize { id: 0, .. })
    ));
    assert_eq!(id, 0);
    assert_eq!(older.event().await, Some(Event::Fenced { hello: at }));
}

#[compio::test]
async fn a_request_whose_mac_fails_goes_unanswered_and_ends_the_connection_as_broken() {
    let (front, _registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    collector.client = IngestClient::new(
        collector.limits,
        auth::ConnectionKeys {
            request: auth::RequestKey::new(Zeroizing::new([0; auth::RequestKey::LEN])),
            response: auth::ResponseKey::new(Zeroizing::new([0; auth::ResponseKey::LEN])),
        },
    );
    collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_request_the_acl_server_refuses_goes_unanswered_and_ends_the_connection_as_broken() {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut collector, admitted) = join(connect(&arrivals, WRITER), held.answered()).await;
    let forgotten = held.client.call(acl::Closed {
        connection: admitting(&admitted),
    });
    held.answered().await;
    forgotten.await.unwrap();
    collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert!(matches!(
        held.answered().await,
        acl::Request::Authorize(acl::Authorize { id: 0, .. })
    ));
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_head_of_a_topic_the_worker_has_no_log_of_is_denied_and_ends_the_connection() {
    let (front, _registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, OTHER_TOPIC_WRITER).await;
    let id = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn an_append_whose_mac_fails_goes_unanswered_and_ends_the_connection_as_broken() {
    let (front, _registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    collector.client = IngestClient::new(
        collector.limits,
        auth::ConnectionKeys {
            request: auth::RequestKey::new(Zeroizing::new([0; auth::RequestKey::LEN])),
            response: auth::ResponseKey::new(Zeroizing::new([0; auth::ResponseKey::LEN])),
        },
    );
    collector
        .client
        .append(b"/a", &after(log::Head::empty(0), "one\n"))
        .unwrap();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_request_the_acl_server_leaves_unanswered_is_unavailable_and_ends_the_connection() {
    let held = HeldAcl::start().await;
    let (front, _running) = front_on(&held).await;
    let arrivals = listen(&front);
    let (mut collector, _) = join(connect(&arrivals, WRITER), held.answered()).await;
    drop(held.go);
    let id = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Err(Failure::Unavailable)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
}

/// Starts an ingest ACL server reading `registry()` that issues vouchers
/// already expired.
async fn expiring_acl() -> Client<Acl> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let registry = registry();
    let started = jiff::Timestamp::now();
    thread::spawn(move || {
        let mut reader = registry.reader();
        let config = acl::Config {
            capabilities: vec![Capability::Write],
            ..acl::Config::default()
        };
        let tickets = support::tickets(auth::Listener::Ingest, public(SERVER));
        let caps = caps(&CONFIG);
        let mut server = acl::Server::new(
            &mut reader,
            config,
            tickets,
            support::vouchers(),
            caps,
            started,
            &taipe_core::clock::SystemClock,
        );
        let _ = taipe_ipc::serve::<Acl>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| match request {
                acl::Request::Authorize(authorize) => reply.answer(authorize, |authorize| {
                    let voucher = server.authorize_at(&authorize, SystemClock.now())?;
                    Ok(keys::voucher_key().issue(auth::Authorized {
                        expiry: 0,
                        ..voucher.authorized
                    }))
                }),
                request => acl::dispatch(&mut server, request, reply),
            },
        );
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

#[compio::test]
async fn a_request_whose_voucher_expired_is_unavailable_and_the_connection_stays_open() {
    let key_holder = key_holder(CONFIG.limits()).await;
    let (front, _running) = front_holding(
        CONFIG,
        vec![public(SERVER)],
        key_holder,
        expiring_acl().await,
    )
    .await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let id = collector.client.head(b"/a").unwrap();
    collector.client.finish();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Err(Failure::Unavailable)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn an_append_that_does_not_chain_to_its_after_is_answered_corrupt() {
    let (front, _registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let mut corrupt = after(log::Head::empty(0), "one\n");
    corrupt.after = log::Digest::of(b"another chain");
    let id = collector.client.append(b"/a", &corrupt).unwrap();
    collector.flush().await;
    let Some(Event::Append {
        id: answered,
        answer: Err(AppendFailure::Corrupt(found)),
    }) = collector.event().await
    else {
        panic!("not corrupt");
    };
    assert_eq!((answered, found.claimed), (id, corrupt.after));
}

#[compio::test]
async fn a_request_its_worker_leaves_unanswered_is_unavailable_and_ends_the_connection() {
    for append in [false, true] {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let served = thread::spawn(move || {
            let _ = taipe_ipc::serve::<Ingest>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                |_, _| Err(taipe_ipc::Error::Closed),
            );
            MemoryLogs::default()
        });
        let (front, _running) = front_over(UnixStream::from_std(ours).unwrap(), served).await;
        let arrivals = listen(&front);
        let mut collector = connect(&arrivals, WRITER).await;
        let id = if append {
            let one = after(log::Head::empty(0), "one\n");
            collector.client.append(b"/a", &one).unwrap()
        } else {
            collector.client.head(b"/a").unwrap()
        };
        collector.flush().await;
        let answered = collector.event().await;
        if append {
            assert_eq!(
                answered,
                Some(Event::Append {
                    id,
                    answer: Err(AppendFailure::Failure(Failure::Unavailable))
                })
            );
        } else {
            assert_eq!(
                answered,
                Some(Event::Head {
                    id,
                    answer: Err(Failure::Unavailable)
                })
            );
        }
        assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
    }
}

/// Returns `answer` as a worker gives it to the request `forwarded`
/// carries, MAC'd for its client.
fn given(answer: wire::Answer, forwarded: &auth::Forwarded) -> ingest::Answered {
    let authorized = forwarded.voucher.authorized;
    let key = keys::connection_key_root().response_key(authorized.connection);
    ingest::Answered::Authenticated(answer.authenticate(&key, authorized.id, &authorized.hash))
}

/// Starts a worker that answers each head with no head and the appends with
/// `appends` in turn, `None` for `UNAVAILABLE`, and sends the test each
/// request it is asked.
fn scripted_worker(
    mut appends: Vec<Option<Appended>>,
) -> (
    UnixStream,
    Served,
    std::sync::mpsc::Receiver<ingest::Request>,
) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (asked, asks) = std::sync::mpsc::channel();
    appends.reverse();
    let served = thread::spawn(move || {
        let _ = taipe_ipc::serve::<Ingest>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| {
                let _ = asked.send(request.clone());
                match request {
                    ingest::Request::Head(head) => reply.answer(head, |head| {
                        Ok(given(wire::Answer::Head(None), &head.forwarded))
                    }),
                    ingest::Request::Append(append) => {
                        let answer = appends.pop().expect("an answer for each append");
                        reply.answer(append, |append| {
                            let answered = match answer {
                                Some(appended) => {
                                    given(wire::Answer::Appended(appended), &append.forwarded)
                                }
                                None => ingest::Answered::Unavailable,
                            };
                            Ok(ingest::Stored {
                                answered,
                                trainable: None,
                            })
                        })
                    }
                    request @ (ingest::Request::Deny(_) | ingest::Request::Fence(_)) => {
                        panic!("{request:?} is not asked")
                    }
                    ingest::Request::Train(train) => {
                        reply.answer(train, |_| Err(ingest::TrainError::NotDue))
                    }
                }
            },
        );
        MemoryLogs::default()
    });
    (UnixStream::from_std(ours).unwrap(), served, asks)
}

#[compio::test]
async fn an_append_its_worker_cannot_store_is_unavailable_and_the_connection_stays_open() {
    let (stream, served, _asks) = scripted_worker(vec![None, None]);
    let (front, _running) = front_over(stream, served).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    let one = after(log::Head::empty(0), "one\n");
    let ids = [
        collector.client.append(b"/a", &one).unwrap(),
        collector.client.append(b"/a", &one).unwrap(),
    ];
    collector.client.finish();
    collector.flush().await;
    for id in ids {
        assert_eq!(
            collector.event().await,
            Some(Event::Append {
                id,
                answer: Err(AppendFailure::Failure(Failure::Unavailable))
            })
        );
    }
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
}

/// Starts an ingest ACL server reading `registry()` that refuses every head
/// with id 0.
async fn refusing_acl() -> Client<Acl> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let registry = registry();
    let started = jiff::Timestamp::now();
    thread::spawn(move || {
        let mut reader = registry.reader();
        let config = acl::Config {
            capabilities: vec![Capability::Write],
            ..acl::Config::default()
        };
        let tickets = support::tickets(auth::Listener::Ingest, public(SERVER));
        let mut server = acl::Server::new(
            &mut reader,
            config,
            tickets,
            support::vouchers(),
            caps(&CONFIG),
            started,
            &taipe_core::clock::SystemClock,
        );
        let _ = taipe_ipc::serve::<Acl>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| match request {
                acl::Request::Authorize(authorize)
                    if authorize.id == 0 && authorize.method == auth::Method::Head =>
                {
                    reply.answer(authorize, |_| Err(acl::Unauthorized::Refused))
                }
                request => acl::dispatch(&mut server, request, reply),
            },
        );
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

#[compio::test]
async fn requests_read_after_one_the_acl_server_refuses_are_not_sent_to_the_worker() {
    let committed = Appended::Committed(log::Head::empty(0));
    let (stream, served, asks) = scripted_worker(vec![Some(committed)]);
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let _running = Running {
        served,
        driver: compio::runtime::spawn(driver),
    };
    let key_holder = key_holder(CONFIG.limits()).await;
    let acl = refusing_acl().await;
    let front = Rc::new(
        Front::new(
            CONFIG,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            client,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(MemoryMetrics::new()),
        )
        .unwrap(),
    );
    let arrivals = listen(&front);
    let mut refused = connect(&arrivals, WRITER).await;
    refused.client.head(b"/a").unwrap();
    refused.client.head(b"/a").unwrap();
    refused.flush().await;
    assert_eq!(refused.event().await, Some(Event::End(Reason::Protocol)));

    let mut collector = connect(&arrivals, WRITER).await;
    let one = after(log::Head::empty(0), "one\n");
    let id = collector.client.append(b"/a", &one).unwrap();
    collector.flush().await;
    assert!(matches!(
        collector.event().await,
        Some(Event::Append { id: answered, answer: Ok(_) }) if answered == id
    ));
    let asked: Vec<_> = asks.try_iter().collect();
    assert!(
        matches!(asked[..], [ingest::Request::Append(_)]),
        "{asked:?}"
    );
}

#[compio::test]
async fn requests_read_after_one_its_acl_server_denies_go_unanswered_and_the_connection_ends_done()
{
    let (front, mut registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let denied = collector.client.head(b"/a").unwrap();
    collector.client.head(b"/b").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: denied,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
}

#[compio::test]
async fn requests_read_after_one_its_worker_denies_go_unanswered_and_the_connection_ends_done() {
    let (front, _registry, _running) = front().await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, OTHER_TOPIC_WRITER).await;
    let denied = collector.client.head(b"/a").unwrap();
    collector.client.head(b"/b").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: denied,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
}

/// What a test's worker does with a `Deny` or a `Fence`.
#[derive(Clone, Copy)]
enum Unhelpful {
    /// Answers `None`, as for a voucher that does not verify.
    Rejects,
    /// Hangs up, so that the front's channel to it fails.
    HangsUp,
}

/// Starts a worker that answers each head with no head and does `unhelpful`
/// with each `Deny` and `Fence`.
fn unhelpful_worker(unhelpful: Unhelpful) -> (UnixStream, Served) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || {
        let _ = taipe_ipc::serve::<Ingest>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| match (request, unhelpful) {
                (ingest::Request::Head(head), _) => reply.answer(head, |head| {
                    Ok(given(wire::Answer::Head(None), &head.forwarded))
                }),
                (ingest::Request::Deny(deny), Unhelpful::Rejects) => reply.answer(deny, |_| None),
                (ingest::Request::Fence(fence), Unhelpful::Rejects) => {
                    reply.answer(fence, |_| None)
                }
                (ingest::Request::Deny(_) | ingest::Request::Fence(_), Unhelpful::HangsUp) => {
                    Err(taipe_ipc::Error::Closed)
                }
                (request, _) => panic!("{request:?} is not asked"),
            },
        );
        MemoryLogs::default()
    });
    (UnixStream::from_std(ours).unwrap(), served)
}

/// Returns a front on a worker that does `unhelpful` with each `Deny` and
/// `Fence`, and on an ACL server reading `registry`.
async fn unhelpful_front(unhelpful: Unhelpful, registry: &MemoryRegistry) -> (Rc<Front>, Running) {
    let (stream, served) = unhelpful_worker(unhelpful);
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let running = Running {
        served,
        driver: compio::runtime::spawn(driver),
    };
    let key_holder = key_holder(CONFIG.limits()).await;
    let acl = acl_server_with(registry, caps(&CONFIG)).await;
    let front = Front::new(
        CONFIG,
        support::TTL,
        vec![public(SERVER)],
        key_holder,
        acl,
        client,
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(MemoryMetrics::new()),
    )
    .unwrap();
    (Rc::new(front), running)
}

#[compio::test]
async fn a_fenced_connection_its_worker_gives_no_end_for_is_cut_short_without_one() {
    for unhelpful in [Unhelpful::Rejects, Unhelpful::HangsUp] {
        let (front, _running) = unhelpful_front(unhelpful, &registry()).await;
        let arrivals = listen(&front);
        let mut older = connect(&arrivals, WRITER).await;
        let log = Log::start();
        let _newer = connect(&arrivals, WRITER).await;
        assert_eq!(older.event().await, None);
        let logged = log.take();
        if let Unhelpful::HangsUp = unhelpful {
            assert!(
                logged.contains("WARN")
                    && logged.contains("the ingest worker did not answer a fence"),
                "{logged}"
            );
        }
    }
}

#[compio::test]
async fn a_denied_request_its_worker_rejects_goes_unanswered_and_ends_the_connection_as_broken() {
    let mut registry = registry();
    let (front, _running) = unhelpful_front(Unhelpful::Rejects, &registry).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_denied_request_its_worker_does_not_answer_is_unavailable_and_the_front_shuts_down() {
    let mut registry = registry();
    let (front, _running) = unhelpful_front(Unhelpful::HangsUp, &registry).await;
    let arrivals = listen(&front);
    let mut collector = connect(&arrivals, WRITER).await;
    apply(&mut registry, Change::RevokeIdentity { id: WRITER });
    let id = collector.client.head(b"/a").unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Err(Failure::Unavailable)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
}

#[compio::test]
async fn a_cut_short_fenced_connection_whose_worker_answers_in_time_ends_with_its_end_fenced() {
    let config = Config {
        max_connections: NonZeroUsize::MIN,
        ..CONFIG
    };
    let metrics = Rc::new(MemoryMetrics::new());
    let (front, _registry, _running) = front_recording(config, Rc::clone(&metrics)).await;
    let arrivals = listen(&front);
    let mut draining = connect_stalled(&arrivals, WRITER).await;
    draining.flush().await;
    within_limit(async {
        while metrics.counter(table::INGEST_REQUESTS) < FILLING {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    let mut cut = connect(&arrivals, WRITER).await;
    compio::time::sleep(Duration::from_millis(100)).await;
    let log = Log::start();
    let last = connect(&arrivals, WRITER).await;
    assert_eq!(cut.event().await, Some(Event::Fenced { hello: last.hello }));
    assert_eq!(cut.event().await, None);
    serving(&front, 2).await;
    let logged = log.take();
    assert!(logged.contains("fenced connection cut short"), "{logged}");
    assert!(
        logged.contains("connection closed") && logged.contains("reason=\"fenced\""),
        "{logged}"
    );

    for id in 0..FILLING {
        assert_eq!(
            draining.event().await,
            Some(Event::Head {
                id,
                answer: Ok(None)
            })
        );
    }
    assert_eq!(
        draining.event().await,
        Some(Event::Fenced { hello: cut.hello })
    );
}

/// Starts a worker that answers a head of `/denied` `DENIED`, as for a
/// topic it has no log of, and every other head with no head, and sends the
/// test the path of each head it is asked.
fn denying_worker() -> (UnixStream, Served, std::sync::mpsc::Receiver<Bytes>) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (asked, asks) = std::sync::mpsc::channel();
    let served = thread::spawn(move || {
        let keys = support::worker_keys();
        let _ = taipe_ipc::serve::<Ingest>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| {
                let ingest::Request::Head(head) = request else {
                    panic!("{request:?} is not asked");
                };
                let path = wire::open_head(&keys, &head.forwarded, 0).unwrap();
                let denied = path == b"/denied"[..];
                let _ = asked.send(path);
                reply.answer(head, |head| {
                    if !denied {
                        return Ok(given(wire::Answer::Head(None), &head.forwarded));
                    }
                    let authorized = head.forwarded.voucher.authorized;
                    let key = keys::connection_key_root().response_key(authorized.connection);
                    let denied =
                        wire::Answer::Denied.authenticate(&key, authorized.id, &authorized.hash);
                    Ok(ingest::Answered::Denied(denied))
                })
            },
        );
        MemoryLogs::default()
    });
    (UnixStream::from_std(ours).unwrap(), served, asks)
}

/// Starts an ingest ACL server reading `registry()` that holds its answer
/// to the `Authorize` of request `held` until the test sends on the
/// returned sender, and tells the test when it is asked it.
async fn holding_acl(
    held: u64,
) -> (
    Client<Acl>,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (asked_tx, asked) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel();
    let registry = registry();
    let started = jiff::Timestamp::now();
    thread::spawn(move || {
        let mut reader = registry.reader();
        let config = acl::Config {
            capabilities: vec![Capability::Write],
            ..acl::Config::default()
        };
        let tickets = support::tickets(auth::Listener::Ingest, public(SERVER));
        let mut server = acl::Server::new(
            &mut reader,
            config,
            tickets,
            support::vouchers(),
            caps(&CONFIG),
            started,
            &taipe_core::clock::SystemClock,
        );
        let _ = taipe_ipc::serve::<Acl>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| {
                if let acl::Request::Authorize(acl::Authorize { id, .. }) = &request
                    && *id == held
                    && (asked_tx.send(()).is_err() || go_rx.recv().is_err())
                {
                    return Err(taipe_ipc::Error::Closed);
                }
                acl::dispatch(&mut server, request, reply)
            },
        );
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    (client, asked, go)
}

#[compio::test]
async fn a_request_vouched_for_after_its_workers_own_denial_is_not_run_and_goes_unanswered() {
    let (acl, held, release) = holding_acl(FILLING + 1).await;
    let (stream, served, asks) = denying_worker();
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let _running = Running {
        served,
        driver: compio::runtime::spawn(driver),
    };
    let key_holder = key_holder(CONFIG.limits()).await;
    let front = Rc::new(
        Front::new(
            CONFIG,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            client,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(MemoryMetrics::new()),
        )
        .unwrap(),
    );
    let arrivals = listen(&front);
    let mut collector = connect_stalled(&arrivals, WRITER).await;
    collector.client.head(b"/denied").unwrap();
    collector.client.head(b"/later").unwrap();
    collector.flush().await;

    received(&held).await;
    while received(&asks).await != b"/denied"[..] {}
    compio::time::sleep(Duration::from_millis(200)).await;
    release.send(()).unwrap();
    compio::time::sleep(Duration::from_millis(200)).await;
    let later: Vec<Bytes> = asks.try_iter().collect();
    assert_eq!(later, Vec::<Bytes>::new());

    for id in 0..FILLING {
        assert_eq!(
            collector.event().await,
            Some(Event::Head {
                id,
                answer: Ok(None)
            })
        );
    }
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: FILLING,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
}

fn connection_field(line: &str) -> &str {
    let value = line
        .split_whitespace()
        .find_map(|token| token.strip_prefix("connection="))
        .unwrap_or_else(|| panic!("missing connection field in {line}"));
    assert_eq!(value.len(), 32, "expected 32 hex chars in {line}");
    assert!(
        value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "expected lowercase hex in {line}"
    );
    value
}

fn assert_info_lifecycle_pair(logged: &str, identity: IdentityId, source: &str, reason: &str) {
    let established: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("INFO") && line.contains("connection established"))
        .collect();
    let closed: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("INFO") && line.contains("connection closed"))
        .collect();
    assert_eq!(established.len(), 1, "{logged}");
    assert_eq!(closed.len(), 1, "{logged}");
    let est = established[0];
    let cls = closed[0];
    assert!(
        est.contains(&format!("identity={identity} source={source}")),
        "{est}"
    );
    assert!(!est.contains("suppressed="), "{est}");
    assert!(
        cls.contains(&format!("identity={identity} source={source}")),
        "{cls}"
    );
    assert_eq!(connection_field(est), connection_field(cls), "{logged}");
    assert!(cls.contains(&format!("reason=\"{reason}\"")), "{cls}");
    assert!(cls.contains("duration_ms="), "{cls}");
    assert!(!cls.contains("suppressed="), "{cls}");
}

#[compio::test]
async fn ingest_front_reports_connection_established_and_closed_reasons_at_info() {
    let (front, _, _running) = front().await;
    let arrivals = listen(&front);

    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "done");

    let log = Log::start();
    let collector = connect(&arrivals, WRITER).await;
    drop(collector);
    serving(&front, 0).await;
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "eof");

    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    let mut bad = Vec::new();
    taipe_wire::message::write_message(
        &mut bad,
        &taipe_proto::ingest::v1::IngestClientMessage { body: None },
    )
    .unwrap();
    collector.send(&bad).await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "protocol");

    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    let mut frame = Vec::new();
    collector.transport.seal(b"bytes", &mut frame).unwrap();
    *frame.last_mut().unwrap() ^= 1;
    let BufResult(written, _) = collector.stream.write_all(frame).await;
    written.unwrap();
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "failed");

    let log = Log::start();
    let now = jiff::Timestamp::now();
    let mut first = shake_at(arrivals.arrive(1), WRITER, now).await;
    let mut second = shake_at(
        arrivals.arrive(2),
        WRITER,
        now + jiff::SignedDuration::from_secs(1),
    )
    .await;
    assert_eq!(
        first.event().await,
        Some(Event::Fenced {
            hello: second.hello
        })
    );
    assert_eq!(first.event().await, None);
    serving(&front, 1).await;
    let fenced_log = log.take();
    let closed_fenced: Vec<_> = fenced_log
        .lines()
        .filter(|line| line.contains("INFO") && line.contains("connection closed"))
        .collect();
    assert_eq!(closed_fenced.len(), 1, "{fenced_log}");
    assert!(
        closed_fenced[0].contains(&format!("identity={WRITER} source=192.0.2.1"))
            && closed_fenced[0].contains("reason=\"fenced\"")
            && closed_fenced[0].contains("duration_ms="),
        "{fenced_log}"
    );
    let established_first = fenced_log
        .lines()
        .find(|line| {
            line.contains("INFO")
                && line.contains("connection established")
                && line.contains("source=192.0.2.1")
        })
        .unwrap_or_else(|| panic!("{fenced_log}"));
    assert_eq!(
        connection_field(established_first),
        connection_field(closed_fenced[0]),
        "{fenced_log}"
    );
    second.client.finish();
    second.flush().await;
    assert_eq!(second.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(second.event().await, None);
    serving(&front, 0).await;

    let (stream, served) = worker();
    let (expiring_front, _running) = front_lasting(CONFIG, BRIEF_TTL, stream, served).await;
    let expiring_arrivals = listen(&expiring_front);
    let log = Log::start();
    let mut expiring = connect(&expiring_arrivals, WRITER).await;
    assert_eq!(expiring.event().await, Some(Event::End(Reason::Expired)));
    assert_eq!(expiring.event().await, None);
    serving(&expiring_front, 0).await;
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "expired");
}

#[compio::test]
async fn ingest_front_reports_connection_closed_on_shutdown_and_drain_abort() {
    let (front, _, _running) = front().await;
    let (arrivals, stop, running) = listen_until(&front);
    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    stop.send(()).unwrap();
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
    assert_eq!(collector.event().await, None);
    within_limit(running).await.unwrap();
    assert_info_lifecycle_pair(&log.take(), WRITER, "192.0.2.1", "shutdown");

    let config = Config {
        accepting: Accepting {
            drain_timeout: Duration::from_millis(200),
            ..ACCEPTING
        },
        ..CONFIG
    };
    let front = stalled_front(config, Rc::new(MemoryMetrics::new())).await;
    let (arrivals, stop, running) = listen_until(&front);
    let log = Log::start();
    let mut collector = shake(arrivals.arrive(1), WRITER).await;
    collector.client.head(b"/never").unwrap();
    collector.flush().await;
    settle().await;
    stop.send(()).unwrap();
    within_limit(running).await.unwrap();
    let logged = log.take();
    assert!(
        logged.contains("dropping connections still open after the drain timeout"),
        "{logged}"
    );
    assert_info_lifecycle_pair(&logged, WRITER, "192.0.2.1", "shutdown");
}

#[compio::test]
async fn ingest_front_rate_limits_connection_reports_and_resets_suppressed() {
    struct Manual(std::cell::Cell<taipe_core::clock::Instant>);
    impl taipe_core::clock::Clock for Manual {
        fn now(&self) -> taipe_core::clock::Instant {
            self.0.get()
        }
        fn wall(&self) -> jiff::Timestamp {
            SystemClock.wall()
        }
    }

    let clock = Rc::new(Manual(std::cell::Cell::new(SystemClock.now())));
    let registry = registry();
    let acl = acl_server_with(&registry, caps(&CONFIG)).await;
    let (stream, served) = worker();
    let (client, driver) = Client::<Ingest>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    let _running = Running {
        served,
        driver: compio::runtime::spawn(driver),
    };
    let key_holder = key_holder(CONFIG.limits()).await;
    let front = Rc::new(
        Front::new(
            CONFIG,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            client,
            Rc::new(taipe_wire::OsRandom),
            Rc::clone(&clock) as Rc<dyn taipe_core::clock::Clock>,
            Rc::new(MemoryMetrics::new()),
        )
        .unwrap(),
    );
    let arrivals = listen(&front);

    let log = Log::start();
    for _ in 0..11 {
        let mut collector = connect(&arrivals, WRITER).await;
        collector.client.finish();
        collector.flush().await;
        assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
        assert_eq!(collector.event().await, None);
        serving(&front, 0).await;
    }
    let burst_log = log.take();
    let est_count = burst_log
        .lines()
        .filter(|line| line.contains("INFO") && line.contains("connection established"))
        .count();
    let cls_count = burst_log
        .lines()
        .filter(|line| line.contains("INFO") && line.contains("connection closed"))
        .count();
    assert_eq!(est_count, 10, "{burst_log}");
    assert_eq!(cls_count, 10, "{burst_log}");
    assert!(!burst_log.contains("suppressed="), "{burst_log}");

    clock.0.set(clock.0.get() + Duration::from_secs(2));
    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    clock.0.set(clock.0.get() + Duration::from_millis(50));
    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
    let after = log.take();
    let est = after
        .lines()
        .find(|line| line.contains("INFO") && line.contains("connection established"))
        .unwrap_or_else(|| panic!("{after}"));
    let cls = after
        .lines()
        .find(|line| line.contains("INFO") && line.contains("connection closed"))
        .unwrap_or_else(|| panic!("{after}"));
    assert!(est.contains("suppressed=2"), "{est}");
    assert!(cls.contains("reason=\"done\""), "{cls}");
    assert!(cls.contains("duration_ms=50"), "{cls}");
    assert!(!cls.contains("suppressed="), "{cls}");

    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    clock.0.set(clock.0.get() + Duration::from_secs(1));
    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
    let close_after_suppress = log.take();
    assert!(
        !close_after_suppress.contains("connection established"),
        "{close_after_suppress}"
    );
    let cls = close_after_suppress
        .lines()
        .find(|line| line.contains("INFO") && line.contains("connection closed"))
        .unwrap_or_else(|| panic!("{close_after_suppress}"));
    assert!(cls.contains("reason=\"done\""), "{cls}");
    assert!(cls.contains("duration_ms=1000"), "{cls}");
    assert!(cls.contains("suppressed=1"), "{cls}");

    clock.0.set(clock.0.get() + Duration::from_secs(1));
    let log = Log::start();
    let mut collector = connect(&arrivals, WRITER).await;
    let reset_est = log.take();
    let est = reset_est
        .lines()
        .find(|line| line.contains("INFO") && line.contains("connection established"))
        .unwrap_or_else(|| panic!("{reset_est}"));
    assert!(!est.contains("suppressed="), "{est}");
    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);
    serving(&front, 0).await;
}

#[compio::test]
async fn pre_established_connections_never_report_established_or_closed() {
    let config = Config {
        max_connections: NonZeroUsize::MIN,
        accepting: Accepting {
            max_handshakes_per_source: NonZeroUsize::MIN,
            ..BRIEF_HANDSHAKES.accepting
        },
        ..CONFIG
    };
    let (front, _, _running) = front_with(config).await;
    let arrivals = listen(&front);

    let _live = connect(&arrivals, WRITER).await;
    serving(&front, 1).await;

    let log = Log::start();

    drop(arrivals.arrive(10));
    settle().await;

    let mut bad = arrivals.arrive(11);
    let BufResult(written, _) = bad.write_all(vec![0u8; 1400]).await;
    written.unwrap();
    settle().await;
    drop(bad);
    settle().await;

    let held_handshake = arrivals.arrive(12);
    settle().await;
    let mut capped = arrivals.arrive(12);
    assert_eq!(read_to_end(&mut capped).await, Vec::<u8>::new());
    drop(held_handshake);
    settle().await;

    let (_, revoked_hello) = ClientHandshake::<wire::Limits>::start(
        &[private_of(REVOKED); 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let mut revoked = arrivals.arrive(13);
    let BufResult(written, _) = revoked.write_all(revoked_hello).await;
    written.unwrap();
    assert_eq!(read_to_end(&mut revoked).await, Vec::<u8>::new());

    let mut busy = shake(arrivals.arrive(14), OTHER_WRITER).await;
    assert!(matches!(
        busy.event().await,
        Some(Event::End(Reason::Busy { .. }))
    ));
    assert_eq!(busy.event().await, None);

    let logged = log.take();
    assert!(!logged.contains("connection established"), "{logged}");
    assert!(!logged.contains("connection closed"), "{logged}");
    assert!(!logged.contains("INFO"), "{logged}");
    assert!(
        logged.contains("too many handshakes from one source"),
        "{logged}"
    );
    assert!(logged.contains("hello refused"), "{logged}");
    assert!(logged.contains("connection turned away"), "{logged}");
}
