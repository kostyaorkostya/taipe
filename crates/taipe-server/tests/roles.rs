use std::cell::{Cell, RefCell};

use std::fs;
use std::io::{Read, Write};
use std::net::Ipv4Addr;
use std::num::NonZeroUsize;
use std::os::unix::net;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Clock as _;
use taipe_core::clock::Instant;
use taipe_metrics::MetricsRead as _;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::UnixStream;
use curve25519_dalek::MontgomeryPoint;
use taipe_core::clock::SystemClock;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{IndexRead, Indexer, Parsers, Step, Timestamp, Watch};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{
    self, Appended, Harness, IdentityId, Kept, LogRead, Lsn, ReadLimit, TopicId,
};
use taipe_core::registry::{
    Capabilities, Capability, Change, Operation, OperationId, PublicKey, RegistryWrite,
};
use taipe_core::search::{Counts, Interrupt, PlainSeal, Query, Search as _};
use taipe_ipc::frame::{FrameReader, write_frame, write_message};
use taipe_ipc::{CANCEL_SLOTS, Cancels, Client, IncarnationId, PollClient, Protocol, Stream};
use taipe_redact::{Rule, RuleError};
use taipe_roles::acl::{self, Acl, Unauthorized};
use taipe_roles::backup::Batching;
use taipe_roles::indexer::{Round, Scheduler, Unwatched};
use taipe_roles::ingest::backup::{Backup, Finish};
use taipe_roles::ingest::front::{self, Listener, Source};
use taipe_roles::ingest::{self as ingest_role, Append, BackupShare, Channels, Head, Ingest};
use taipe_roles::key_holder::{self, KeyHolder};
use taipe_roles::query::{self, Queries, Search, Show};
use taipe_server::{
    AclConfig, ChaosError, Checkpoints, ConfigError, FrontConfig, FrontError, IndexerConfig,
    IngestConfig, IngestFrontChannels, LogFormat, LogLevel, QueryConfig, QueryFrontChannels,
    RulesFileError, RunError, ServerConfig, indexer, ingest, ingest_front, ingest_restoring,
    query_front,
};
use taipe_sqlite::{
    SqliteIndexReader, SqliteIndexes, SqliteLogs, SqliteReader, SqliteRegistry,
    SqliteRegistryReader, create_index, index_path, is_restoring, log_path, mark_restoring,
};
use taipe_sys::SharedTable;
use taipe_wire::auth::{
    self, Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Method, Sent, Ticket, TicketKey,
    VoucherKey, WorkerKeys,
};
use taipe_wire::ingest::{self as wire, Event, IngestClient, IngestServer, Reason};
use taipe_wire::noise::{ClientHandshake, Established, Hello, Limits, ServerKey, Transport};
use taipe_wire::query::{
    Event as QueryEvent, Limits as QueryLimits, QueryClient, QueryServer, Reason as QueryReason,
    SearchArgs, ShowArgs,
};
use taipe_wire::query::{Failure as QueryFailure, Unauthenticated};
use tempfile::TempDir;
use zeroize::Zeroizing;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

/// The system's clocks, as a query worker shares them between its lanes.
fn shared_clock() -> std::sync::Arc<dyn taipe_core::clock::Clock + Send + Sync> {
    std::sync::Arc::new(taipe_core::clock::SystemClock)
}

fn lines(log: &mut dyn log::LogWrite, path: &str, lines: &[&str]) {
    let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
    push(log, &stream(1, path), "lines", &lines);
}

/// Metrics no test reads back.
fn unread_metrics() -> Arc<dyn taipe_metrics::MetricsWrite + Send + Sync> {
    Arc::new(taipe_metrics::MemoryMetrics::new())
}

/// A heartbeat no one times.
fn unbeaten() -> Arc<dyn taipe_roles::heartbeat::ProcessHeartbeat + Send + Sync> {
    Arc::new(())
}

fn lines_indexer() -> Indexer {
    Indexer::new(
        Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    )
}

fn ingest_config() -> taipe_roles::ingest::Config {
    taipe_roles::ingest::Config {
        rules: vec![Rule::new("test-token", "TOKEN[A-Z]{8,32}")],
        sync: Duration::from_millis(10),
        backup_share: taipe_roles::ingest::BackupShare::default(),
    }
}

fn ingest_worker_config(data: &Path) -> IngestConfig {
    IngestConfig {
        data: data.to_owned(),
        checkpoints: Checkpoints::default(),
        ingest: ingest_config(),
        line_ceiling: front::Config::default().line_ceiling.get(),
    }
}

fn ingest_on(
    config: IngestConfig,
    front: &mut net::UnixStream,
    backup: Option<&mut net::UnixStream>,
    keys: &WorkerKeys,
) -> Result<(), RunError> {
    let channels = Channels {
        front,
        backup: backup.map(|backup| (backup as &mut dyn Stream, MAX_FRAME)),
    };
    ingest(
        config,
        channels,
        keys,
        INCARNATION,
        MAX_FRAME,
        &SystemClock,
        Arc::new(SystemClock),
        &unread_metrics(),
        &taipe_metrics::NoopTopicMetrics,
        &unbeaten(),
        Duration::MAX,
    )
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
    let deadline = SystemClock.now() + Duration::from_secs(10);
    while SystemClock.now() < deadline {
        if done() {
            return true;
        }
        compio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// The connection the requests these tests forward by hand were sent on.
const CONNECTION: ConnectionId = ConnectionId([4; ConnectionId::LEN]);

/// The voucher key the ACL servers and workers of these tests share.
fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([6; VoucherKey::LEN]))
}

/// The connection-key root the key holders and workers of these tests
/// share.
fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([8; ConnectionKeyRoot::LEN]))
}

fn worker_keys() -> WorkerKeys {
    WorkerKeys::new(voucher_key(), root())
}

/// Returns `sent` as a front forwards it, with the voucher an ACL server
/// gives it as `identity`'s on `topic`.
fn vouched(sent: &Sent, identity: IdentityId, topic: TopicId) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity,
        topic,
        named: matches!(sent.method, Method::Search | Method::Show),
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry: u64::MAX,
    });
    Forwarded::new(voucher, sent.clone())
}

/// A request a collector sent on [`CONNECTION`], with both ends of its
/// connection, to read the worker's answer as the collector does.
struct IngestAsked {
    client: IngestClient,
    server: IngestServer,
    reply: wire::Reply,
}

impl IngestAsked {
    /// Returns the event the collector takes from what the worker
    /// `answered`.
    fn event(mut self, answered: taipe_roles::ingest::Answered) -> Event {
        match answered {
            taipe_roles::ingest::Answered::Authenticated(answer) => {
                self.server.answer(self.reply, answer);
            }
            taipe_roles::ingest::Answered::Denied(denied) => self.server.deny(self.reply, denied),
            taipe_roles::ingest::Answered::Unavailable => self.server.unavailable(self.reply),
        }
        let mut bytes = Vec::new();
        self.server.drain_output(&mut bytes);
        self.client.push(&bytes);
        self.client.next_event().unwrap().unwrap()
    }
}

/// Returns the one request `send` has a collector send on [`CONNECTION`],
/// as its front forwards it as `identity`'s on `topic`.
fn ingest_request(
    identity: IdentityId,
    topic: TopicId,
    send: impl FnOnce(&mut IngestClient),
) -> (Forwarded, IngestAsked) {
    let limits = front::Config::default().limits();
    let mut client = IngestClient::new(limits, root().keys(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = IngestServer::new(
        limits,
        wire::Budget::new(
            u64::MAX,
            Duration::from_secs(1),
            std::rc::Rc::new(taipe_wire::OsRandom),
        ),
    );
    server.push(&bytes);
    let request = server.next_request(SystemClock.now()).unwrap().unwrap();
    let forwarded = vouched(request.sent(), identity, topic);
    let (wire::Request::Head { reply, .. } | wire::Request::Append { reply, .. }) = request;
    let asked = IngestAsked {
        client,
        server,
        reply,
    };
    (forwarded, asked)
}

/// Returns the head request of the stream `stream(1, "a.jsonl")` names, as
/// its front forwards it for `topic`.
fn head_of(topic: TopicId) -> (Head, IngestAsked) {
    let (forwarded, asked) = ingest_request(IdentityId([1; 16]), topic, |client| {
        client.head(b"a.jsonl").unwrap();
    });
    (Head { forwarded }, asked)
}

/// A request a query CLI sent on [`CONNECTION`], with both ends of its
/// connection, to read the worker's answer as the CLI does.
struct QueryAsked {
    client: QueryClient,
    server: QueryServer,
    reply: taipe_wire::query::Reply,
}

impl QueryAsked {
    /// Returns the event the CLI takes from what the worker `answered`.
    fn event(mut self, answered: query::Answered) -> QueryEvent {
        match answered {
            query::Answered::Authenticated(answer) => self.server.answer(self.reply, answer),
            query::Answered::Unavailable => {
                self.server.fail(self.reply, Unauthenticated::Unavailable);
            }
            query::Answered::Deadline => self.server.fail(self.reply, Unauthenticated::Deadline),
        }
        let mut bytes = Vec::new();
        self.server.drain_output(&mut bytes);
        self.client.push(&bytes);
        self.client.next_event().unwrap().unwrap()
    }
}

/// Returns the one request `send` has a query CLI send on [`CONNECTION`],
/// as its front forwards it on `topic`.
fn query_request(topic: TopicId, send: impl FnOnce(&mut QueryClient)) -> (Forwarded, QueryAsked) {
    let limits = query::front::Config::default().limits();
    let mut client = QueryClient::new(limits, root().keys(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = QueryServer::new(limits);
    server.push(&bytes);
    let request = server.next_request().unwrap().unwrap();
    let forwarded = vouched(request.sent(), IdentityId([9; 16]), topic);
    let (taipe_wire::query::Request::Search { reply, .. }
    | taipe_wire::query::Request::Show { reply, .. }
    | taipe_wire::query::Request::List { reply, .. }) = request;
    let asked = QueryAsked {
        client,
        server,
        reply,
    };
    (forwarded, asked)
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
        line_ceiling: front::Config::default().line_ceiling.get(),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || ingest_on(config, &mut theirs, None, &worker_keys()));
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let append = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code-cli"),
        vec![log::Line::Whole("one\n".into())],
    );
    let (forwarded, asked) = ingest_request(IdentityId([1; 16]), TOPIC, |client| {
        client.append(b"a.jsonl", &append).unwrap();
    });
    let stored = client.call(Append { forwarded }).await.unwrap().unwrap();
    assert!(matches!(
        asked.event(stored.answered),
        Event::Append {
            answer: Ok(Appended::Committed(_)),
            ..
        }
    ));
    let path = log_path(data.path(), TOPIC);
    let deadline = SystemClock.now() + Duration::from_secs(10);
    while wal_len(&path) > 0 && SystemClock.now() < deadline {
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

/// Bounds a call or a join that a test waits on.
const WAIT: Duration = Duration::from_secs(10);

#[test]
fn the_backup_server_greets_the_ingest_worker_and_holds_its_end_until_it_stops() {
    let data = TempDir::new().unwrap();
    let listener = net::UnixListener::bind(data.path().join("backup.sock")).unwrap();
    let (mut ours, theirs) = net::UnixStream::pair().unwrap();
    let (mut stopper, stop) = net::UnixStream::pair().unwrap();
    let at = data.path().to_owned();
    let served = thread::spawn(move || {
        let worker = PollClient::<Backup>::new(theirs, None, INCARNATION, MAX_FRAME).unwrap();
        taipe_server::backup(
            &at,
            &listener,
            worker,
            1 << 20,
            Batching::default(),
            stop,
            &SystemClock,
            &unbeaten(),
            Duration::MAX,
        )
    });

    let mut expected = Vec::new();
    write_frame(&mut expected, MAX_FRAME, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(Backup::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    ours.set_read_timeout(Some(WAIT)).unwrap();
    let mut hello = vec![0; expected.len()];
    ours.read_exact(&mut hello).unwrap();
    assert_eq!(hello, expected);
    ours.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let held = ours.read(&mut [0; 1]).unwrap_err();
    assert_eq!(held.kind(), std::io::ErrorKind::WouldBlock, "{held}");

    ours.write_all(&expected).unwrap();
    stopper.write_all(&[0]).unwrap();
    ours.set_read_timeout(Some(WAIT)).unwrap();
    assert_eq!(
        ours.read(&mut [0; 1]).unwrap(),
        0,
        "the backup server hangs up"
    );
    let deadline = SystemClock.now() + WAIT;
    while !served.is_finished() {
        assert!(
            SystemClock.now() < deadline,
            "the backup server did not stop"
        );
        thread::sleep(Duration::from_millis(10));
    }
    served.join().unwrap().unwrap();
    assert_eq!(
        ours.read(&mut [0; 1]).unwrap(),
        0,
        "the backup server read the hello before it closed"
    );
}

/// A clock that steps 1 µs at each reading and, at each, notes which of
/// `peers` the answers that arrived since the last reading went to, with
/// the time the server charged for each. A server reads its clock after it
/// writes each answer, so the notes are in the order it answered; of the
/// readings since the previous answer's, the first starts the next call's
/// charge and the rest fall within it.
struct AnsweredOrder {
    at: Cell<Instant>,
    peers: [net::UnixStream; 2],
    frames: RefCell<[FrameReader; 2]>,
    greeted: Cell<[bool; 2]>,
    readings: Cell<u64>,
    order: Arc<Mutex<Vec<(usize, Duration)>>>,
}

impl taipe_core::clock::Clock for AnsweredOrder {
    fn wall(&self) -> jiff::Timestamp {
        taipe_core::clock::Clock::wall(&taipe_core::clock::SystemClock)
    }

    fn now(&self) -> Instant {
        let mut frames = self.frames.borrow_mut();
        let mut greeted = self.greeted.get();
        for peer in 0..2 {
            let mut chunk = [0; 4096];
            while let Ok(read) = (&self.peers[peer]).read(&mut chunk) {
                if read == 0 {
                    break;
                }
                frames[peer].push(&chunk[..read]);
            }
            while frames[peer].next_frame().unwrap().is_some() {
                if greeted[peer] {
                    let charged = self.readings.replace(0).saturating_sub(2);
                    let charged = Duration::from_micros(charged);
                    self.order.lock().unwrap().push((peer, charged));
                } else {
                    greeted[peer] = true;
                }
            }
        }
        self.greeted.set(greeted);
        self.readings.set(self.readings.get() + 1);
        let at = self.at.get() + Duration::from_micros(1);
        self.at.set(at);
        at
    }
}

#[test]
fn ingest_gives_the_backup_server_its_share_of_the_worker_while_both_wait() {
    const CALLS: u64 = 40;
    let data = TempDir::new().unwrap();
    register(data.path(), TOPIC);
    let mut config = ingest_worker_config(data.path());
    config.ingest.backup_share = BackupShare::try_from(0.25).unwrap();
    let (mut front_ours, mut front_theirs) = net::UnixStream::pair().unwrap();
    let (mut backup_ours, mut backup_theirs) = net::UnixStream::pair().unwrap();
    let hello = |protocol: &str| {
        let mut hello = Vec::new();
        write_frame(&mut hello, MAX_FRAME, |out| {
            out.extend_from_slice(&INCARNATION.0);
            out.extend_from_slice(protocol.as_bytes());
            Ok(())
        })
        .unwrap();
        hello
    };
    let mut front_calls = hello(Ingest::NAME);
    let mut backup_calls = hello(Backup::NAME);
    let (head, _) = head_of(TOPIC);
    let finish = Finish {
        operation: OperationId([9; 16]),
    };
    for id in 0..CALLS {
        let call = (id, None::<u64>, ingest_role::Request::Head(head.clone()));
        write_message(&mut front_calls, MAX_FRAME, &call).unwrap();
        let call = (
            id,
            None::<u64>,
            ingest_role::backup::Request::Finish(finish),
        );
        write_message(&mut backup_calls, MAX_FRAME, &call).unwrap();
    }
    front_ours.write_all(&front_calls).unwrap();
    backup_ours.write_all(&backup_calls).unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let peers = [
        front_ours.try_clone().unwrap(),
        backup_ours.try_clone().unwrap(),
    ];
    for peer in &peers {
        peer.set_nonblocking(true).unwrap();
    }
    let noted = Arc::clone(&order);
    let server = thread::spawn(move || {
        let clock = AnsweredOrder {
            at: Cell::new(SystemClock.now()),
            peers,
            frames: RefCell::new([FrameReader::new(MAX_FRAME), FrameReader::new(MAX_FRAME)]),
            greeted: Cell::new([false; 2]),
            readings: Cell::new(0),
            order: noted,
        };
        ingest(
            config,
            Channels {
                front: &mut front_theirs,
                backup: Some((&mut backup_theirs, MAX_FRAME)),
            },
            &worker_keys(),
            INCARNATION,
            MAX_FRAME,
            &clock,
            Arc::new(SystemClock),
            &unread_metrics(),
            &taipe_metrics::NoopTopicMetrics,
            &unbeaten(),
            Duration::MAX,
        )
    });

    let deadline = SystemClock.now() + WAIT;
    while order.lock().unwrap().len() < 32 {
        assert!(SystemClock.now() < deadline, "{:?}", order.lock().unwrap());
        thread::sleep(Duration::from_millis(10));
    }
    let order = order.lock().unwrap().clone();
    let after_hellos = &order[1..32];
    let ran = |of: usize| -> Duration {
        after_hellos
            .iter()
            .filter(|&&(peer, _)| peer == of)
            .map(|&(_, charged)| charged)
            .sum()
    };
    let longest = after_hellos
        .iter()
        .map(|&(_, charged)| charged)
        .max()
        .unwrap();
    let (front, backup) = (ran(0), ran(1));
    assert!(
        front.abs_diff(backup * 3) <= longest * 3,
        "the front ran {front:?} to the backup server's {backup:?}: {order:?}"
    );
    front_ours.shutdown(std::net::Shutdown::Write).unwrap();
    while !server.is_finished() {
        assert!(SystemClock.now() < deadline, "the worker did not end");
        thread::sleep(Duration::from_millis(10));
    }
    server.join().unwrap().unwrap();
}

#[compio::test]
async fn ingest_serves_the_backup_server_beside_its_front_until_either_closes() {
    for front_first in [false, true] {
        let data = TempDir::new().unwrap();
        register(data.path(), TOPIC);
        let config = ingest_worker_config(data.path());
        let (front_ours, mut front_theirs) = net::UnixStream::pair().unwrap();
        let (backup_ours, mut backup_theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            ingest_on(
                config,
                &mut front_theirs,
                Some(&mut backup_theirs),
                &worker_keys(),
            )
        });
        let (front, front_driver) = Client::<Ingest>::connect(
            UnixStream::from_std(front_ours).unwrap(),
            INCARNATION,
            MAX_FRAME,
        )
        .await
        .unwrap();
        let front_driver = compio::runtime::spawn(front_driver);
        let (backup, backup_driver) = Client::<Backup>::connect(
            UnixStream::from_std(backup_ours).unwrap(),
            INCARNATION,
            MAX_FRAME,
        )
        .await
        .unwrap();
        let backup_driver = compio::runtime::spawn(backup_driver);

        let finished = compio::time::timeout(
            WAIT,
            backup.call(Finish {
                operation: OperationId([9; 16]),
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(finished, Ok(()));
        let (head, asked) = head_of(TOPIC);
        let answered = compio::time::timeout(WAIT, front.call(head))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            asked.event(answered),
            Event::Head { answer: Ok(_), .. }
        ));

        if front_first {
            drop(front);
            compio::time::timeout(WAIT, front_driver)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        } else {
            drop(backup);
            compio::time::timeout(WAIT, backup_driver)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        compio::time::timeout(WAIT, joined(server))
            .await
            .unwrap()
            .unwrap();
    }
}

/// The system's clock, counting how often it is read.
struct CountedClock(Arc<AtomicUsize>);

impl taipe_core::clock::Clock for CountedClock {
    fn wall(&self) -> jiff::Timestamp {
        taipe_core::clock::Clock::wall(&taipe_core::clock::SystemClock)
    }

    fn now(&self) -> Instant {
        self.0.fetch_add(1, Ordering::Relaxed);
        SystemClock.now()
    }
}

#[test]
fn the_restoring_ingest_worker_waits_for_its_next_tick() {
    let data = TempDir::new().unwrap();
    fs::create_dir(data.path().join("logs")).unwrap();
    let config = ingest_worker_config(data.path());
    let every = config.ingest.sync;
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let clock = CountedClock(Arc::clone(&reads));
    let began = SystemClock.now();
    let server = thread::spawn(move || {
        ingest_restoring(
            config,
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
            &clock,
            Arc::new(SystemClock),
            &unread_metrics(),
            &unbeaten(),
            Duration::MAX,
        )
    });
    thread::sleep(Duration::from_millis(300));
    let read = reads.load(Ordering::Relaxed);
    let idle = SystemClock.now() - began;
    let ticks_at_most = usize::try_from(idle.as_nanos() / every.as_nanos()).unwrap() + 2;
    drop(ours);
    let deadline = SystemClock.now() + WAIT;
    while !server.is_finished() {
        assert!(SystemClock.now() < deadline, "the worker did not end");
        thread::sleep(Duration::from_millis(10));
    }
    drop(server.join().unwrap());
    assert!(
        read <= 4 * ticks_at_most,
        "{read} readings of the clock in {idle:?} of ticks every {every:?}"
    );
}

#[compio::test]
async fn the_restoring_ingest_worker_answers_the_backup_server_by_the_registry_and_the_marker() {
    let data = TempDir::new().unwrap();
    fs::create_dir(data.path().join("logs")).unwrap();
    let restore = OperationId([9; 16]);
    let elsewhere = OperationId([7; 16]);
    mark_restoring(data.path()).unwrap();
    let mut registry = SqliteRegistry::open(data.path()).unwrap();
    for (step, operation, finished, marked) in [
        ("no restore", restore, false, true),
        ("replay ended", restore, true, false),
        ("asked again", restore, true, false),
        ("another operation", elsewhere, false, false),
    ] {
        if step == "replay ended" {
            registry.begin(Operation::Restore { id: restore }).unwrap();
            registry.end_replay().unwrap();
        }
        let config = ingest_worker_config(data.path());
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            ingest_restoring(
                config,
                &mut theirs,
                INCARNATION,
                MAX_FRAME,
                &SystemClock,
                Arc::new(SystemClock),
                &unread_metrics(),
                &unbeaten(),
                Duration::MAX,
            )
        });
        let (backup, driver) =
            Client::<Backup>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);
        let answer = compio::time::timeout(WAIT, backup.call(Finish { operation }))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer.is_ok(), finished, "{step}: {answer:?}");
        assert_eq!(is_restoring(data.path()).unwrap(), marked, "{step}");
        drop(backup);
        compio::time::timeout(WAIT, driver)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        compio::time::timeout(WAIT, joined(server))
            .await
            .unwrap()
            .unwrap();
    }
}

#[compio::test]
async fn ingest_creates_and_removes_logs_as_the_registry_says() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let config = ingest_worker_config(data.path());
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || ingest_on(config, &mut theirs, None, &worker_keys()));
    let (client, driver) =
        Client::<Ingest>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);
    let path = log_path(data.path(), TOPIC);
    assert!(eventually(|| path.is_file()).await);

    let (head, asked) = head_of(OTHER);
    let unknown = client.call(head).await.unwrap().unwrap();
    assert!(matches!(
        asked.event(unknown),
        Event::Head {
            answer: Err(wire::Failure::Denied),
            ..
        }
    ));
    registry
        .apply(
            Change::CreateTopic {
                id: OTHER,
                name: "other".into(),
            },
            Timestamp(1),
        )
        .unwrap();
    let (head, asked) = head_of(OTHER);
    let found = client.call(head).await.unwrap().unwrap();
    assert!(matches!(
        asked.event(found),
        Event::Head {
            answer: Ok(None),
            ..
        }
    ));

    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(2))
        .unwrap();
    assert!(eventually(|| !path.exists()).await);
    let (head, asked) = head_of(TOPIC);
    let refused = client.call(head).await.unwrap().unwrap();
    assert!(matches!(
        asked.event(refused),
        Event::Head {
            answer: Err(wire::Failure::Denied),
            ..
        }
    ));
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
    let mut index = create_index(data.path(), TOPIC, 1 << 20).unwrap();
    let indexer = lines_indexer();
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    drop((log, index));

    let config = query_config(data.path());
    let (ours, theirs) = query_channels(2);
    let server = thread::spawn(move || {
        taipe_server::query(
            &config,
            theirs,
            &worker_keys(),
            &PlainSeal,
            INCARNATION,
            MAX_FRAME,
            &shared_clock(),
            &unread_metrics(),
            &(Arc::new(taipe_metrics::NoopTopicMetrics)
                as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>),
            unbeaten(),
            std::time::Duration::MAX,
        )
    });
    let mut clients = Vec::new();
    let mut drivers = Vec::new();
    for (stream, cancels) in ours {
        let (client, driver) =
            Client::<Queries>::connect_cancellable(stream, cancels, INCARNATION, MAX_FRAME)
                .await
                .unwrap();
        clients.push(client);
        drivers.push(compio::runtime::spawn(driver));
    }
    let [client, other_lane] = &clients[..] else {
        panic!("two channels");
    };

    let search = |topic| {
        let (forwarded, asked) = query_request(topic, |client| {
            let search = SearchArgs {
                query: Query {
                    terms: vec!["alpha7".to_owned()],
                    ..Query::default()
                },
            };
            client.search(Some(topic), &search).unwrap();
        });
        (Search { forwarded }, asked)
    };
    let (request, asked) = search(TOPIC);
    let answered = other_lane.call(request).await.unwrap().unwrap();
    let QueryEvent::Search {
        answer: Ok(page), ..
    } = asked.event(answered)
    else {
        panic!("a page");
    };
    let (forwarded, asked) = query_request(TOPIC, |client| {
        let show = ShowArgs {
            entry: page.hits[0].reference.0.clone(),
            before: 1,
            after: 1,
            from: None,
        };
        client.show(Some(TOPIC), &show).unwrap();
    });
    let answered = client.call(Show { forwarded }).await.unwrap().unwrap();
    let QueryEvent::Show {
        answer: Ok(shown), ..
    } = asked.event(answered)
    else {
        panic!("the entries shown");
    };
    assert_eq!(shown.entries.len(), 3);
    let (request, asked) = search(OTHER);
    let answered = client.call(request).await.unwrap().unwrap();
    assert!(matches!(
        asked.event(answered),
        QueryEvent::Search {
            answer: Err(QueryFailure::Unavailable),
            ..
        }
    ));

    drop(clients);
    for driver in drivers {
        driver.await.unwrap().unwrap();
    }
    server.join().unwrap().unwrap();
}

/// Returns both ends of `n` channels to the query worker, each with a
/// cancels table both ends map: the front's, then the worker's.
#[expect(clippy::type_complexity, reason = "one test helper")]
fn query_channels(n: usize) -> (Vec<(UnixStream, Cancels)>, Vec<(net::UnixStream, Cancels)>) {
    (0..n)
        .map(|_| {
            let (ours, theirs) = net::UnixStream::pair().unwrap();
            let table = SharedTable::create(CANCEL_SLOTS).unwrap();
            let map = || Cancels::new(SharedTable::map(&table, CANCEL_SLOTS).unwrap());
            (
                (UnixStream::from_std(ours).unwrap(), map()),
                (theirs, map()),
            )
        })
        .unzip()
}

/// Runs rounds until no topic has work.
fn settle(scheduler: &mut Scheduler<'_>, topics: &mut SqliteIndexes) {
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
    let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
    let metrics = taipe_metrics::MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        lines_indexer(),
        Box::new(taipe_core::clock::SystemClock),
        Duration::ZERO,
        &metrics,
        &taipe_metrics::NoopTopicMetrics,
    );

    settle(&mut scheduler, &mut topics);
    assert!(!scheduler.round(&mut topics, &Unwatched).worked);
    lines(log, "a", &["second line"]);
    assert!(scheduler.round(&mut topics, &Unwatched).worked);
    settle(&mut scheduler, &mut topics);
    drop(topics);

    let index = SqliteIndexReader::open(index_path(data.path(), TOPIC), 1 << 20).unwrap();
    assert_eq!(index.position().unwrap().lsn, Lsn(2));
}

#[test]
fn sqlite_indexes_go_once_their_logs_are_removed() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    lines(logs.create(TOPIC).unwrap(), "a", &["first line"]);
    lines(logs.create(OTHER).unwrap(), "a", &["other line"]);
    let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
    let metrics = taipe_metrics::MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        lines_indexer(),
        Box::new(taipe_core::clock::SystemClock),
        Duration::ZERO,
        &metrics,
        &taipe_metrics::NoopTopicMetrics,
    );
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
    let synced = worker.sync(&());
    assert!(synced.failed.is_empty(), "{:?}", synced.failed);
    assert!(!staged.exists());
}

#[test]
fn an_index_removal_cut_short_is_finished_by_the_next_discovery() {
    let data = TempDir::new().unwrap();
    let mut logs = SqliteLogs::new(data.path());
    lines(logs.create(TOPIC).unwrap(), "a", &["line"]);
    let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
    let metrics = taipe_metrics::MemoryMetrics::new();
    let mut scheduler = Scheduler::new(
        lines_indexer(),
        Box::new(taipe_core::clock::SystemClock),
        Duration::ZERO,
        &metrics,
        &taipe_metrics::NoopTopicMetrics,
    );
    settle(&mut scheduler, &mut topics);
    drop(topics);
    log::Logs::remove(&mut logs, TOPIC).unwrap();
    let staged = interrupt_removal(&index_path(data.path(), TOPIC));

    let mut topics = SqliteIndexes::new(data.path(), 1 << 20);
    let metrics = taipe_metrics::MemoryMetrics::new();
    let round = Scheduler::new(
        lines_indexer(),
        Box::new(taipe_core::clock::SystemClock),
        Duration::ZERO,
        &metrics,
        &taipe_metrics::NoopTopicMetrics,
    )
    .discover(&mut topics);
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
    let config = IndexerConfig {
        data: data.path().to_owned(),
        checkpoints: Checkpoints {
            every: Duration::from_millis(1),
            ..Checkpoints::default()
        },
        indexer: taipe_roles::indexer::Config {
            poll: Duration::from_millis(1),
            ..taipe_roles::indexer::Config::default()
        },
        line_ceiling: 1 << 20,
    };
    let metrics = Arc::new(taipe_metrics::MemoryMetrics::new());
    let checkpointed = || {
        let timed = metrics.histogram(taipe_metrics::table::STORAGE_CHECKPOINT_DURATION);
        timed.buckets.iter().sum::<u64>() + timed.above > 0
    };
    let checks = Cell::new(0);
    let deadline = SystemClock.now() + WAIT;
    indexer(
        &config,
        &Unwatched,
        &|| {
            checks.set(checks.get() + 1);
            checks.get() > 20 && checkpointed() || SystemClock.now() > deadline
        },
        Arc::new(taipe_core::clock::SystemClock),
        &(Arc::clone(&metrics) as Arc<dyn taipe_metrics::MetricsWrite + Send + Sync>),
        &taipe_metrics::NoopTopicMetrics,
    )
    .unwrap();
    assert!(checkpointed());
    assert_eq!(metrics.counter(taipe_metrics::table::INDEX_ENTRIES), 1);
    assert_eq!(metrics.gauge(taipe_metrics::table::INDEX_ENTRIES_BEHIND), 0);

    let index = SqliteIndexReader::open(index_path(data.path(), TOPIC), 1 << 20).unwrap();
    let page = index
        .search(
            &Query {
                terms: vec!["needle".to_owned()],
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(page.hits.len(), 1);
}

#[test]
fn a_sync_interval_of_zero_is_refused() {
    let config = server_config(&format!("{LEAST}sync = \"0s\"\n")).unwrap();
    assert!(matches!(config.validate(), Err(ConfigError::ZeroSync)));
}

/// The least a configuration file holds.
const LEAST: &str = r#"
data = "/var/lib/taipe"
key = "server.key"

[ingest.worker]
rules = []
"#;

fn server_config(text: &str) -> Result<ServerConfig, toml::de::Error> {
    toml::from_str(text)
}

#[test]
fn a_config_file_needs_only_the_data_the_key_and_the_rules() {
    let config = server_config(LEAST).unwrap();
    assert_eq!(config.key, PathBuf::from("server.key"));
    assert_eq!(config.log.format, LogFormat::Auto);
    assert!(config.listen.ingest.is_none() && config.listen.query.is_none());
    assert_eq!(config.query.worker.lanes.get(), 2);
    assert_eq!(config.query.front.max_in_flight.get(), 2);
    assert_eq!(config.checkpoints.every, Duration::from_secs(1));
    assert_eq!(config.ingest.worker.sync, Duration::from_secs(1));
    assert_eq!(config.ingest.worker.backup_share, BackupShare::default());
    let indexer = config.into_indexer();
    assert_eq!(indexer.data, PathBuf::from("/var/lib/taipe"));
    assert_eq!(indexer.indexer.poll, Duration::from_millis(250));

    for missing in ["data", "key"] {
        let text = LEAST
            .lines()
            .filter(|line| !line.starts_with(missing))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(server_config(&text).is_err(), "{missing}");
    }
}

#[test]
fn a_config_file_with_neither_rules_nor_a_rules_file_is_refused() {
    let config = server_config(&LEAST.replace("rules = []\n", "")).unwrap();
    let error = config.validate().unwrap_err();
    assert!(matches!(error, ConfigError::NoRules), "{error}");
}

#[test]
fn a_rule_of_the_configuration_that_is_refused_refuses_it_naming_the_key() {
    let short = "rules = [{ id = \"short\", regex = \"OWNab\" }]\n";
    let config = server_config(&LEAST.replace("rules = []\n", short)).unwrap();
    let error = config.validate().unwrap_err();
    assert!(
        matches!(&error, ConfigError::Rule(RuleError::TooShort { id }) if id == "short"),
        "{error}"
    );
    assert!(
        error.to_string().starts_with("ingest.worker.rules: "),
        "{error}"
    );
}

/// Writes `file` to `rules.toml` in `dir`, and returns a configuration
/// naming it as `ingest.worker.rules_file`, with `rules` besides, and the
/// path of a configuration file in `dir`.
fn with_rules_file(dir: &Path, file: &[u8], rules: &str) -> (ServerConfig, PathBuf) {
    fs::write(dir.join("rules.toml"), file).unwrap();
    let text = LEAST.replace(
        "rules = []\n",
        &format!("rules_file = \"rules.toml\"\n{rules}"),
    );
    (server_config(&text).unwrap(), dir.join("server.toml"))
}

const FILE_RULE: &str = "[[rules]]\nid = \"file-token\"\nregex = \"FILE[A-Z]{8,32}\"\n";

fn file_rule() -> Rule {
    Rule::new("file-token", "FILE[A-Z]{8,32}")
}

#[test]
fn a_rules_file_alone_is_read_as_written_and_its_rules_put_first() {
    let dir = TempDir::new().unwrap();
    let (config, path) = with_rules_file(dir.path(), FILE_RULE.as_bytes(), "");
    config.validate().unwrap();
    let text = config.read_rules_file(&path).unwrap();
    assert_eq!(text.as_deref(), Some(FILE_RULE));
    let worker = config.into_ingest_worker(vec![file_rule()]);
    assert_eq!(worker.ingest.rules, [file_rule()]);
}

#[test]
fn the_rules_file_s_rules_come_before_the_configuration_s() {
    let dir = TempDir::new().unwrap();
    let own = "rules = [{ id = \"own-token\", regex = \"OWN[A-Z]{8,32}\" }]\n";
    let (config, path) = with_rules_file(dir.path(), FILE_RULE.as_bytes(), own);
    config.validate().unwrap();
    assert_eq!(
        config.read_rules_file(&path).unwrap().as_deref(),
        Some(FILE_RULE)
    );
    let worker = config.into_ingest_worker(vec![file_rule()]);
    assert_eq!(
        worker.ingest.rules,
        [file_rule(), Rule::new("own-token", "OWN[A-Z]{8,32}")]
    );
}

#[test]
fn a_config_file_without_a_rules_file_reads_none() {
    let config = server_config(LEAST).unwrap();
    let read = config.read_rules_file(Path::new("/nonexistent/server.toml"));
    assert_eq!(read.unwrap(), None);
}

#[test]
fn a_rules_file_that_cannot_be_read_or_parsed_is_refused_naming_it() {
    let dir = TempDir::new().unwrap();
    let named = dir.path().join("rules.toml").display().to_string();
    let (config, path) = with_rules_file(dir.path(), b"", "");
    fs::remove_file(dir.path().join("rules.toml")).unwrap();
    let error = config.read_rules_file(&path).unwrap_err();
    assert!(matches!(error, RulesFileError::Read { .. }), "{error}");
    assert!(
        error
            .to_string()
            .starts_with(&format!("cannot read {named}: ")),
        "{error}"
    );

    let malformed: [&[u8]; 5] = [
        b"rules =\n",
        b"",
        b"rules = []\nallowlist = []\n",
        b"[[rules]]\nid = \"tok\"\nregex = 'tok_[a-z]{8}'\nkeywords = [\"tok_\"]\n",
        b"rules = []\n\xff\n",
    ];
    for file in malformed {
        let (config, path) = with_rules_file(dir.path(), file, "");
        let error = config.read_rules_file(&path).unwrap_err();
        assert!(error.to_string().contains(&named), "{file:?}: {error}");
    }
}

#[test]
fn a_rule_of_the_rules_file_is_admitted_as_one_of_the_configuration_is() {
    let dir = TempDir::new().unwrap();
    let named = dir.path().join("rules.toml").display().to_string();
    let short = b"[[rules]]\nid = \"short\"\nregex = \"FILEab\"\n";
    let (config, path) = with_rules_file(dir.path(), short, "");
    let error = config.read_rules_file(&path).unwrap_err();
    assert!(
        matches!(
            &error,
            RulesFileError::Rule { error: RuleError::TooShort { id }, .. } if id == "short"
        ),
        "{error}"
    );
    assert!(error.to_string().starts_with(&named), "{error}");

    let twice = "rules = [{ id = \"file-token\", regex = \"OWN[A-Z]{8,32}\" }]\n";
    let (config, path) = with_rules_file(dir.path(), FILE_RULE.as_bytes(), twice);
    config.validate().unwrap();
    let error = config.read_rules_file(&path).unwrap_err();
    assert!(
        matches!(
            &error,
            RulesFileError::Rule { error: RuleError::Duplicate { id }, .. } if id == "file-token"
        ),
        "{error}"
    );
}

#[test]
fn the_starting_rules_load_through_an_absolute_rules_file() {
    let starting = Path::new(env!("CARGO_MANIFEST_DIR")).join("../taipe-redact/rules.toml");
    let text = LEAST.replace(
        "rules = []\n",
        &format!("rules_file = \"{}\"\n", starting.display()),
    );
    let config = server_config(&text).unwrap();
    config.validate().unwrap();
    let read = config.read_rules_file(Path::new("/nonexistent/server.toml"));
    assert_eq!(read.unwrap(), Some(fs::read_to_string(&starting).unwrap()));
}

#[test]
fn the_packaged_configuration_takes_the_installed_rules_file_alone() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let packaged = manifest.join("../../packaging/systemd/server.toml");
    let mut config = server_config(&fs::read_to_string(&packaged).unwrap()).unwrap();
    config.validate().unwrap();
    assert!(config.ingest.worker.rules.is_none());
    assert_eq!(
        config.ingest.worker.rules_file.as_deref(),
        Some(Path::new("/usr/share/taipe/rules.toml"))
    );

    let starting = manifest.join("../taipe-redact/rules.toml");
    config.ingest.worker.rules_file = Some(starting.clone());
    let read = config.read_rules_file(&packaged);
    assert_eq!(read.unwrap(), Some(fs::read_to_string(&starting).unwrap()));
}

#[test]
fn each_process_takes_its_section_of_the_config_file() {
    let text = format!(
        r#"{LEAST}
[[ingest.worker.rules]]
id = "test-token"
regex = "TOKEN[A-Z]{{8,32}}"

[log]
format = "json"
level = "debug"

[listen]
ingest = "127.0.0.1:7400"
query = "[::1]:7401"
admin = "/run/taipe/admin.sock"

[checkpoints]
every = "250ms"

[ingest.front.accepting]
max_handshakes = 8
drain_timeout = "3s"

[query.worker]
lanes = 3

[query.front]
search_budget = "7s"

[query.acl]
freshness = "30s"
"#
    )
    .replace("rules = []\n", "");
    let config = server_config(&text).unwrap();
    assert_eq!(config.log.level, LogLevel::Debug);
    assert_eq!(config.listen.query.unwrap().port(), 7401);
    assert_eq!(
        config.listen.admin.as_deref(),
        Some(Path::new("/run/taipe/admin.sock"))
    );
    assert_eq!(config.ingest.front.accepting.max_handshakes.get(), 8);
    assert_eq!(
        config.ingest.front.accepting.drain_timeout,
        Duration::from_secs(3)
    );
    assert_eq!(config.query.worker.lanes.get(), 3);
    assert_eq!(config.query.front.search_budget, Duration::from_secs(7));

    let worker = server_config(&text).unwrap().into_ingest_worker(Vec::new());
    assert_eq!(worker.ingest.rules.len(), 1);
    assert_eq!(worker.checkpoints.every, Duration::from_millis(250));
    let ingest_acl = server_config(&text).unwrap().into_ingest_acl();
    assert_eq!(ingest_acl.acl.capabilities, [Capability::Write]);
    let query_acl = server_config(&text).unwrap().into_query_acl();
    assert_eq!(
        query_acl.acl.capabilities,
        [Capability::Read, Capability::Search, Capability::List]
    );
    assert_eq!(query_acl.acl.freshness, Duration::from_secs(30));
    assert_eq!(query_acl.search, Duration::from_secs(7));
    let ingest_acl = server_config(&text).unwrap().into_ingest_acl();
    assert_eq!(ingest_acl.search, Duration::from_secs(7));
}

#[test]
fn a_search_budget_has_no_maximum_to_name() {
    let error = server_config(&format!(
        "{LEAST}[query.front]\nmax_search_budget = \"5s\"\n"
    ))
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("unknown field `max_search_budget`"),
        "{error}"
    );
}

#[test]
fn each_acl_server_caps_connections_as_its_fronts_section_says() {
    let defaults = server_config(LEAST).unwrap();
    let ingest = defaults.into_ingest_acl().caps;
    assert_eq!(
        (ingest.connections.get(), ingest.per_identity.get()),
        (4096, 1)
    );
    let query = server_config(LEAST).unwrap().into_query_acl().caps;
    assert_eq!(
        (query.connections.get(), query.per_identity.get()),
        (128, 32)
    );

    let text = format!(
        "{LEAST}[ingest.front]\nmax_connections = 8\nmax_connections_per_identity = 2\n\
         [query.front]\nmax_connections = 9\nmax_connections_per_identity = 3\n"
    );
    let ingest = server_config(&text).unwrap().into_ingest_acl().caps;
    assert_eq!(
        (ingest.connections.get(), ingest.per_identity.get()),
        (8, 2)
    );
    let query = server_config(&text).unwrap().into_query_acl().caps;
    assert_eq!((query.connections.get(), query.per_identity.get()), (9, 3));
    let none = format!("{LEAST}[ingest.front]\nmax_connections_per_identity = 0\n");
    let error = server_config(&none).unwrap_err().to_string();
    assert!(error.contains("max_connections_per_identity"), "{error}");
}

#[test]
fn an_ingest_cap_per_identity_whose_fences_cannot_fit_a_channel_frame_is_refused() {
    let validated = |ceiling: u64, per_identity: usize, connections: usize| {
        server_config(&format!(
            "{LEAST}[ingest.front]\nline_ceiling = {ceiling}\n\
             max_connections_per_identity = {per_identity}\nmax_connections = {connections}\n"
        ))
        .unwrap()
        .validate()
    };
    let fitting = |frame: usize| (frame - 39) / 58;
    let many = 1 << 20;
    let channel = fitting(1 << 20);
    assert!(validated(1 << 20, channel, many).is_ok());
    let error = validated(1 << 20, channel + 1, many)
        .unwrap_err()
        .to_string();
    for named in [
        "max_connections_per_identity",
        "max_connections ",
        &channel.to_string(),
    ] {
        assert!(error.contains(named), "{error}");
    }
    let ceiling = wire::MIN_LINE_CEILING;
    let small = fitting(2 * 4352 + (64 << 10));
    assert!(validated(ceiling, small, many).is_ok());
    assert!(validated(ceiling, small + 1, many).is_err());
    assert!(validated(ceiling, many, small).is_ok());
    assert!(validated(ceiling, many, small + 1).is_err());
}

#[test]
fn a_heartbeat_timeout_must_leave_an_idle_indexer_time_to_beat() {
    let config = |poll: &str, timeout: &str| {
        server_config(&format!(
            "{LEAST}[indexer]\npoll = \"{poll}\"\n[starter]\nsuspect_timeout = \"100ms\"\n\
             heartbeat_timeout = \"{timeout}\"\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(config("500ms", "1s").is_ok());
    assert!(config("3s", "1s").is_err());
    assert!(config("600ms", "1s").is_err());
    assert!(config("0s", "0s").is_err());
    assert!(server_config(LEAST).unwrap().validate().is_ok());
}

#[test]
fn a_suspect_timeout_is_at_most_the_heartbeat_timeout() {
    let config = |suspect: &str, heartbeat: &str| {
        server_config(&format!(
            "{LEAST}[starter]\nsuspect_timeout = \"{suspect}\"\nheartbeat_timeout = \"{heartbeat}\"\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(config("30s", "10m").is_ok());
    assert!(config("10m", "10m").is_ok());
    assert!(matches!(
        config("11m", "10m"),
        Err(ConfigError::SuspectTimeout)
    ));
    assert!(matches!(
        config("0s", "10m"),
        Err(ConfigError::SuspectTimeout)
    ));
}

#[test]
fn chaos_cannot_weigh_a_verifier_left_off() {
    let config = |text: &str| server_config(&format!("{LEAST}{text}")).unwrap().validate();
    let weighed = "[chaos]\nmode = \"on\"\n[chaos.kill]\nverifier = 1\n";
    assert!(config(weighed).is_ok());
    assert!(matches!(
        config(&format!("{weighed}[verifier]\nenabled = false\n")),
        Err(ConfigError::ChaosWithoutVerifier)
    ));
    let off = weighed.replace("\"on\"", "\"off\"");
    assert!(config(&format!("{off}[verifier]\nenabled = false\n")).is_ok());
}

#[test]
fn a_verifier_waits_between_passes() {
    let config = |every: &str| {
        server_config(&format!("{LEAST}[verifier]\nevery = \"{every}\"\n"))
            .unwrap()
            .validate()
    };
    assert!(config("1s").is_ok());
    assert!(matches!(config("0s"), Err(ConfigError::VerifierEvery)));
}

#[test]
fn a_connection_ttl_is_half_an_hour_unless_set_and_at_least_two_minutes() {
    let defaults = server_config(LEAST).unwrap();
    let half_an_hour = Duration::from_mins(30);
    assert_eq!(defaults.ingest.connection_ttl, half_an_hour);
    assert_eq!(defaults.query.connection_ttl, half_an_hour);
    for service in ["ingest", "query"] {
        let config = |ttl: &str| {
            server_config(&format!("{LEAST}[{service}]\nconnection_ttl = \"{ttl}\"\n"))
                .unwrap()
                .validate()
        };
        assert!(config("2m").is_ok(), "{service}");
        let refused = config("119s");
        assert!(
            matches!(refused, Err(ConfigError::ConnectionTtl(named)) if named == service),
            "{service}"
        );
        let message = refused.unwrap_err().to_string();
        assert!(message.contains("at least 2m,"), "{message}");
    }
}

#[test]
fn each_key_holder_draws_from_its_services_ttl_and_head_vouchers_hold_the_drain_timeout() {
    let text = format!(
        "{LEAST}[ingest]\nconnection_ttl = \"3m\"\n[ingest.front.accepting]\n\
         drain_timeout = \"7s\"\n[query]\nconnection_ttl = \"4m\"\n"
    );
    let ttl = |config: ServerConfig, ingest: bool| {
        if ingest {
            config.into_ingest_key_holder().connection_ttl
        } else {
            config.into_query_key_holder().connection_ttl
        }
    };
    assert_eq!(
        ttl(server_config(&text).unwrap(), true),
        Duration::from_secs(180)
    );
    assert_eq!(
        ttl(server_config(&text).unwrap(), false),
        Duration::from_secs(240)
    );
    let drain = server_config(&text).unwrap().into_ingest_acl().drain;
    assert_eq!(drain, Duration::from_secs(7));
}

#[test]
fn each_front_is_handed_its_services_ttl() {
    let text =
        format!("{LEAST}[ingest]\nconnection_ttl = \"3m\"\n[query]\nconnection_ttl = \"4m\"\n");
    assert_eq!(
        server_config(&text)
            .unwrap()
            .into_ingest_front()
            .connection_ttl,
        Duration::from_secs(180)
    );
    assert_eq!(
        server_config(&text)
            .unwrap()
            .into_query_front()
            .connection_ttl,
        Duration::from_secs(240)
    );
}

#[test]
fn a_retry_after_below_twice_what_its_clients_wait_anyway_is_refused() {
    let config = |service: &str, wait: &str| {
        server_config(&format!(
            "{LEAST}[{service}.front]\nretry_after = \"{wait}\"\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(config("ingest", "2s").is_ok());
    let refused = config("ingest", "1999ms");
    assert!(matches!(
        refused,
        Err(ConfigError::IngestFront(
            front::ConfigError::RetryAfterTooShort
        ))
    ));
    let message = refused.unwrap_err().to_string();
    assert!(message.contains("at least 2s,"), "{message}");
    assert!(config("query", "1s").is_ok());
    let refused = config("query", "999ms");
    assert!(matches!(
        refused,
        Err(ConfigError::QueryFront(
            query::front::ConfigError::RetryAfterTooShort
        ))
    ));
    let message = refused.unwrap_err().to_string();
    assert!(message.contains("at least 1s,"), "{message}");
    let defaults = server_config(LEAST).unwrap();
    assert_eq!(defaults.ingest.front.retry_after, Duration::from_secs(5));
    assert_eq!(defaults.query.front.retry_after, Duration::from_secs(1));
}

#[test]
fn a_line_ceiling_below_the_floor_is_refused() {
    let config = |ceiling: u64| {
        server_config(&format!(
            "{LEAST}[ingest.front]\nline_ceiling = {ceiling}\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(matches!(
        config(4351),
        Err(ConfigError::IngestFront(
            front::ConfigError::CeilingTooSmall
        ))
    ));
    assert!(config(4352).is_ok());
}

fn query_config(data: &Path) -> QueryConfig {
    QueryConfig {
        data: data.to_owned(),
        line_ceiling: front::Config::default().line_ceiling.get(),
    }
}

#[test]
fn every_reader_and_parser_of_an_index_takes_the_ingest_front_s_line_ceiling() {
    let config =
        || server_config(&format!("{LEAST}[ingest.front]\nline_ceiling = 8192\n")).unwrap();
    assert_eq!(config().into_indexer().line_ceiling, 8192);
    assert_eq!(config().into_verifier().line_ceiling, 8192);
    assert_eq!(config().into_query_worker().line_ceiling, 8192);
}

#[test]
fn a_line_ceiling_leaves_every_entry_room_in_a_backup() {
    let config = |ceiling: u64| {
        server_config(&format!(
            "{LEAST}[ingest.front]\nline_ceiling = {ceiling}\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(config(1 << 20).is_ok());
    assert!(matches!(
        config(16 << 20),
        Err(ConfigError::LineCeilingPastBackups)
    ));
}

#[test]
fn the_calls_in_flight_to_the_ingest_worker_hold_two_batches_at_least() {
    let config = |batch: u64, in_flight: u64| {
        server_config(&format!(
            "{LEAST}[backup]\nbatch_bytes = {batch}\nin_flight_bytes = {in_flight}\n"
        ))
        .unwrap()
        .validate()
    };
    assert!(config(1, 2).is_ok());
    assert!(matches!(config(0, 2), Err(ConfigError::ZeroBatch)));
    assert!(matches!(
        config(1 << 32, 1 << 33),
        Err(ConfigError::BatchPastFrame)
    ));
    assert!(matches!(
        config(2, 3),
        Err(ConfigError::InFlightBelowTwoBatches)
    ));
    let defaults = server_config(LEAST).unwrap().backup;
    assert_eq!(
        (defaults.batch_bytes, defaults.in_flight_bytes),
        (1 << 20, 4 << 20)
    );
    assert!(
        server_config(&format!("{LEAST}[backup]\nincoming_bytes = 1\n")).is_err(),
        "the key is gone"
    );
}

#[test]
fn chaos_that_runs_needs_a_process_to_inject_a_fault_into() {
    let config = |chaos: &str| {
        server_config(&format!("{LEAST}[chaos]\n{chaos}"))
            .unwrap()
            .validate()
    };
    assert!(config("mode = \"off\"").is_ok());
    assert!(matches!(
        config("mode = \"on\""),
        Err(ConfigError::Chaos(ChaosError::Nothing))
    ));
    assert!(config("mode = \"on\"\n[chaos.kill]\nadmin = 1").is_ok());
}

#[test]
fn the_data_directory_is_absolute() {
    let relative = LEAST.replace("/var/lib/taipe", "var/lib/taipe");
    assert!(server_config(&relative).unwrap().validate().is_err());
}

#[test]
fn a_config_file_refuses_what_no_process_takes() {
    for extra in [
        "[query.front]\ndata = \"/x\"\n",
        "[query.front]\nmax_in_flight = 0\n",
        "[ingest.front]\nline_ceiling = 0\n",
        "[ingest.front]\nmax_handshakes = 8\n",
        "[ingest.acl]\ncapabilities = [\"read\"]\n",
        "[query.worker]\nlanes = 0\n",
        "[log]\nformat = \"syslog\"\n",
        "[checkpoints]\nevery = \"soon\"\n",
    ] {
        assert!(
            server_config(&format!("{LEAST}{extra}")).is_err(),
            "{extra}"
        );
    }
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
                write_topic: Some(TOPIC),
                allowances: std::collections::BTreeMap::new(),
                list: false,
            },
            Timestamp(0),
        )
        .unwrap();
    let config = acl_config(data.path(), auth::Listener::Ingest, vec![Capability::Write]);
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        taipe_server::acl(
            config,
            ticket_key(),
            voucher_key(),
            server_public(),
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &unbeaten(),
            std::time::Duration::MAX,
        )
    });
    let (client, driver) =
        Client::<Acl>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let hello = Hello {
        key,
        timestamp: jiff::Timestamp::now(),
        hash: [1; 32],
        server: server_public(),
    };
    let admit = acl::Admit {
        ticket: Ticket::seal(
            &ticket_key(),
            [1; Ticket::NONCE_LEN],
            ConnectionId([1; 16]),
            LIFETIME,
            auth::Listener::Ingest,
            SystemClock.now().as_nanos(),
            &hello,
        ),
    };
    assert!(matches!(
        client.call(admit.clone()).await.unwrap(),
        Ok(acl::Admitted::Accepted { identity, fences }) if identity == writer && fences.is_empty()
    ));
    assert!(matches!(
        client.call(admit.clone()).await.unwrap(),
        Err(acl::Refused)
    ));
    let closed = acl::Closed {
        connection: admit.ticket.connection,
    };
    client.call(closed).await.unwrap();
    assert!(matches!(
        client.call(admit).await.unwrap(),
        Err(acl::Refused)
    ));
    let hello = Hello {
        hash: [2; 32],
        ..hello
    };
    let connection = ConnectionId([2; 16]);
    let admit = acl::Admit {
        ticket: Ticket::seal(
            &ticket_key(),
            [2; Ticket::NONCE_LEN],
            connection,
            LIFETIME,
            auth::Listener::Ingest,
            SystemClock.now().as_nanos(),
            &hello,
        ),
    };
    assert!(matches!(
        client.call(admit).await.unwrap(),
        Ok(acl::Admitted::Accepted { .. })
    ));
    let write = |id| acl::Authorize {
        connection,
        method: Method::Append,
        id,
        hash: [3; 32],
        topic: None,
    };
    let voucher = client.call(write(0)).await.unwrap().unwrap();
    assert_eq!(
        (voucher.authorized.identity, voucher.authorized.topic),
        (writer, TOPIC)
    );
    registry
        .apply(Change::RevokeIdentity { id: writer }, Timestamp(1))
        .unwrap();
    assert!(matches!(
        client.call(write(1)).await.unwrap().unwrap_err(),
        Unauthorized::Denied(denied) if denied.id == 1
    ));

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

/// Runs an ACL server under `config` on `stream`, with the test keys and
/// no heartbeat.
fn acl_on(config: AclConfig, stream: &mut net::UnixStream) -> Result<(), taipe_ipc::Error> {
    taipe_server::acl(
        config,
        ticket_key(),
        voucher_key(),
        server_public(),
        stream,
        INCARNATION,
        MAX_FRAME,
        &taipe_core::clock::SystemClock,
        &unbeaten(),
        Duration::MAX,
    )
}

/// Returns how the tests' ACL servers on the control database under `data`
/// serve `listener`, admitting a hello of an identity that holds one of
/// `capabilities`.
fn acl_config(data: &Path, listener: auth::Listener, capabilities: Vec<Capability>) -> AclConfig {
    AclConfig {
        data: data.to_owned(),
        acl: acl::Config {
            capabilities,
            freshness: Duration::from_secs(120),
            recorded: 256,
        },
        listener,
        handshake_timeout: Duration::from_secs(90),
        caps: CAPS,
        search: Duration::from_secs(5),
        show: Duration::from_secs(1),
        drain: Duration::from_secs(10),
    }
}

/// The lifetime of the tests' connections, in nanoseconds: half an hour.
const LIFETIME: u64 = 1_800_000_000_000;

/// Caps on connections that the tests' ACL servers never reach.
const CAPS: acl::Caps = acl::Caps {
    connections: NonZeroUsize::new(64).unwrap(),
    per_identity: NonZeroUsize::new(64).unwrap(),
};

/// The ticket key the key holders and ACL servers of these tests share.
fn ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([5; TicketKey::LEN]))
}

fn server_key() -> ServerKey {
    ServerKey::new(Zeroizing::new([42; 32]))
}

fn server_public() -> [u8; 32] {
    *server_key().public()
}

/// Runs a key holder of `server_key()` on a thread, whose replies announce
/// `limits`, and returns the front's end of its channel and the thread,
/// which ends once the front closes that end.
fn key_holder<L: Limits + Send + 'static>(
    limits: L,
) -> (
    net::UnixStream,
    thread::JoinHandle<Result<(), taipe_ipc::Error>>,
) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || {
        let ttl = Duration::from_nanos(LIFETIME);
        key_holder::Server::new(
            server_key().into(),
            ticket_key(),
            root(),
            limits,
            ttl,
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap()
        .serve(
            &mut theirs,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &(),
            std::time::Duration::MAX,
        )
    });
    (ours, served)
}

/// Returns `front` with the connection TTL of [`key_holder`]'s lifetimes.
fn front_config<C>(front: C) -> FrontConfig<C> {
    FrontConfig {
        front,
        connection_ttl: Duration::from_nanos(LIFETIME),
    }
}

/// Connections handed to the front in place of a socket on the network.
#[derive(Clone, Default)]
struct Arrivals {
    queue: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<UnixStream>>>,
    waker: std::rc::Rc<std::cell::Cell<Option<std::task::Waker>>>,
}

impl Arrivals {
    /// Resolves once the front waits for a connection: by then it has
    /// connected its channels, so its ACL server has started.
    async fn listening(&self) {
        std::future::poll_fn(|cx| {
            if let Some(waker) = self.waker.take() {
                self.waker.set(Some(waker));
                std::task::Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
    }

    fn arrive(&self) -> UnixStream {
        let (ours, theirs) = net::UnixStream::pair().unwrap();
        self.queue
            .borrow_mut()
            .push_back(UnixStream::from_std(theirs).unwrap());
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        UnixStream::from_std(ours).unwrap()
    }
}

impl Listener for Arrivals {
    type Stream = UnixStream;

    fn accept(
        &self,
    ) -> impl std::future::Future<Output = std::io::Result<Option<(UnixStream, Source)>>> {
        std::future::poll_fn(|cx| {
            if let Some(stream) = self.queue.borrow_mut().pop_front() {
                std::task::Poll::Ready(Ok(Some((stream, Source::V4(Ipv4Addr::LOCALHOST)))))
            } else {
                self.waker.set(Some(cx.waker().clone()));
                std::task::Poll::Pending
            }
        })
    }
}

/// Moves bytes between a collector's `client` and the server over `stream`
/// until the client has an event, and returns it.
async fn event(
    client: &mut IngestClient,
    transport: &mut Transport,
    stream: &mut UnixStream,
) -> Option<Event> {
    let mut out = Vec::new();
    client.drain_output(&mut out);
    if !out.is_empty() {
        let mut frames = Vec::new();
        transport.seal(&out, &mut frames).unwrap();
        let BufResult(written, _) = stream.write_all(frames).await;
        written.unwrap();
    }
    loop {
        let mut data = Vec::new();
        transport.open(&mut data).unwrap();
        client.push(&data);
        if let Some(event) = client.next_event().unwrap() {
            return Some(event);
        }
        let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
        if read.unwrap() == 0 {
            return None;
        }
        transport.push(&chunk);
    }
}

/// A heartbeat that records what it is told.
#[derive(Default)]
struct Recorded(std::sync::Mutex<Vec<&'static str>>);

impl Recorded {
    fn told(&self) -> Vec<&'static str> {
        self.0.lock().unwrap().clone()
    }
}

impl taipe_core::Beat for Recorded {
    fn beat(&self) {
        self.0.lock().unwrap().push("beat");
    }
}

impl taipe_roles::heartbeat::ProcessHeartbeat for Recorded {
    fn serving(&self) {
        self.0.lock().unwrap().push("serving");
    }
}

#[compio::test]
async fn a_collector_appends_through_the_assembled_ingest_server() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let writer = IdentityId([7; 16]);
    let client_private = [7; 32];
    registry
        .apply(
            Change::AddIdentity {
                id: writer,
                name: "collector".into(),
                key: PublicKey(MontgomeryPoint::mul_base_clamped(client_private).to_bytes()),
                write_topic: Some(TOPIC),
                allowances: std::collections::BTreeMap::new(),
                list: false,
            },
            Timestamp(0),
        )
        .unwrap();

    let (worker_ours, mut worker_theirs) = net::UnixStream::pair().unwrap();
    let ingest_config = ingest_worker_config(data.path());
    let worker =
        thread::spawn(move || ingest_on(ingest_config, &mut worker_theirs, None, &worker_keys()));
    let (acl_ours, mut acl_theirs) = net::UnixStream::pair().unwrap();
    let acl_config = acl_config(data.path(), auth::Listener::Ingest, vec![Capability::Write]);
    let acl_server = thread::spawn(move || {
        taipe_server::acl(
            acl_config,
            ticket_key(),
            voucher_key(),
            server_public(),
            &mut acl_theirs,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &unbeaten(),
            std::time::Duration::MAX,
        )
    });
    let (key_holder_ours, key_holder) = key_holder(front::Config::default().limits());

    let server_public = server_public();
    let heartbeat = std::rc::Rc::new(Recorded::default());
    let arrivals = Arrivals::default();
    let (stop, stopped) = futures_channel::oneshot::channel::<()>();
    let channels = IngestFrontChannels {
        worker: UnixStream::from_std(worker_ours).unwrap(),
        acl: UnixStream::from_std(acl_ours).unwrap(),
        key_holder: UnixStream::from_std(key_holder_ours).unwrap(),
    };
    let front = compio::runtime::spawn(ingest_front(
        front_config(front::Config::default()),
        vec![server_public],
        arrivals.clone(),
        channels,
        INCARNATION,
        MAX_FRAME,
        async {
            let _ = stopped.await;
        },
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
        heartbeat.clone(),
        Duration::MAX,
    ));

    arrivals.listening().await;
    let mut stream = arrivals.arrive();
    let (mut handshake, hello) = ClientHandshake::<wire::Limits>::start(
        &client_private,
        &server_public,
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let BufResult(written, _) = stream.write_all(hello).await;
    written.unwrap();
    let Established {
        mut transport,
        limits,
        keys: key,
        ..
    } = loop {
        let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
        assert_ne!(read.unwrap(), 0, "the server answered the hello");
        handshake.push(&chunk);
        if let Some(finished) = handshake.finish().unwrap() {
            break finished;
        }
    };
    assert_eq!(heartbeat.told(), ["beat", "serving"]);
    let announced = front::Config::default();
    assert_eq!(
        limits,
        wire::Limits {
            line_ceiling: announced.line_ceiling.get(),
            max_in_flight: announced.max_in_flight.get(),
        }
    );
    let mut client = IngestClient::new(limits, key);
    let append = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code-cli"),
        vec![
            log::Line::Whole("{\"first\":1}\n".into()),
            log::Line::Whole("{\"second\":2}\n".into()),
        ],
    );
    let path = b"/logs/session.jsonl";
    let id = client.append(path, &append).unwrap();
    assert!(matches!(
        event(&mut client, &mut transport, &mut stream).await,
        Some(Event::Append {
            id: answered,
            answer: Ok(Appended::Committed(_))
        }) if answered == id
    ));
    client.finish();
    assert_eq!(
        event(&mut client, &mut transport, &mut stream).await,
        Some(Event::End(Reason::Done))
    );

    stop.send(()).unwrap();
    front.await.unwrap().unwrap();
    worker.join().unwrap().unwrap();
    acl_server.join().unwrap().unwrap();
    key_holder.join().unwrap().unwrap();
    let stored = SqliteReader::open(log_path(data.path(), TOPIC))
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap();
    let kept: Vec<Kept> = stored.iter().map(|entry| entry.kept.clone()).collect();
    assert_eq!(
        kept,
        [
            Kept::Whole("{\"first\":1}\n".into()),
            Kept::Whole("{\"second\":2}\n".into())
        ]
    );
    assert!(stored.iter().all(|entry| entry.stream.identity == writer
        && entry.stream.path == path[..]
        && entry.harness == Harness::from("claude-code-cli")));
}

/// Moves bytes between a query CLI's `client` and the server over `stream`
/// until the client has an event, and returns it.
async fn query_event(
    client: &mut QueryClient,
    transport: &mut Transport,
    stream: &mut UnixStream,
) -> Option<QueryEvent> {
    let mut out = Vec::new();
    client.drain_output(&mut out);
    if !out.is_empty() {
        let mut frames = Vec::new();
        transport.seal(&out, &mut frames).unwrap();
        let BufResult(written, _) = stream.write_all(frames).await;
        written.unwrap();
    }
    loop {
        let mut data = Vec::new();
        transport.open(&mut data).unwrap();
        client.push(&data);
        if let Some(event) = client.next_event().unwrap() {
            return Some(event);
        }
        let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
        if read.unwrap() == 0 {
            return None;
        }
        transport.push(&chunk);
    }
}

#[compio::test]
async fn a_cli_searches_and_shows_through_the_assembled_query_server() {
    let data = TempDir::new().unwrap();
    let mut registry = register(data.path(), TOPIC);
    let reader = IdentityId([9; 16]);
    let client_private = [9; 32];
    registry
        .apply(
            Change::AddIdentity {
                id: reader,
                name: "cli".into(),
                key: PublicKey(MontgomeryPoint::mul_base_clamped(client_private).to_bytes()),
                write_topic: None,
                allowances: [(TOPIC, Capabilities::ALL)].into(),
                list: false,
            },
            Timestamp(0),
        )
        .unwrap();
    lines(
        SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
        "a",
        &["alpha6", "alpha7", "alpha8"],
    );
    let log = SqliteReader::open(log_path(data.path(), TOPIC)).unwrap();
    let mut index = create_index(data.path(), TOPIC, 1 << 20).unwrap();
    let indexer = lines_indexer();
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    drop((log, index));

    let (workers, worker_ends) = query_channels(2);
    let config = query_config(data.path());
    let worker = thread::spawn(move || {
        taipe_server::query(
            &config,
            worker_ends,
            &worker_keys(),
            &PlainSeal,
            INCARNATION,
            MAX_FRAME,
            &shared_clock(),
            &unread_metrics(),
            &(Arc::new(taipe_metrics::NoopTopicMetrics)
                as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>),
            unbeaten(),
            std::time::Duration::MAX,
        )
    });
    let (acl_ours, mut acl_theirs) = net::UnixStream::pair().unwrap();
    let acl_config = acl_config(
        data.path(),
        auth::Listener::Query,
        vec![Capability::Read, Capability::Search, Capability::List],
    );
    let acl_server = thread::spawn(move || {
        taipe_server::acl(
            acl_config,
            ticket_key(),
            voucher_key(),
            server_public(),
            &mut acl_theirs,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            &unbeaten(),
            std::time::Duration::MAX,
        )
    });
    let (key_holder_ours, key_holder) = key_holder(query::front::Config::default().limits());

    let server_public = server_public();
    let heartbeat = std::rc::Rc::new(Recorded::default());
    let arrivals = Arrivals::default();
    let (stop, stopped) = futures_channel::oneshot::channel::<()>();
    let channels = QueryFrontChannels {
        workers,
        acl: UnixStream::from_std(acl_ours).unwrap(),
        key_holder: UnixStream::from_std(key_holder_ours).unwrap(),
    };
    let front = compio::runtime::spawn(query_front(
        front_config(query::front::Config::default()),
        vec![server_public],
        arrivals.clone(),
        channels,
        INCARNATION,
        MAX_FRAME,
        async {
            let _ = stopped.await;
        },
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
        heartbeat.clone(),
        Duration::MAX,
    ));

    arrivals.listening().await;
    let mut stream = arrivals.arrive();
    let (mut handshake, hello) = ClientHandshake::<QueryLimits>::start(
        &client_private,
        &server_public,
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let BufResult(written, _) = stream.write_all(hello).await;
    written.unwrap();
    let Established {
        mut transport,
        limits,
        keys: key,
        ..
    } = loop {
        let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
        assert_ne!(read.unwrap(), 0, "the server answered the hello");
        handshake.push(&chunk);
        if let Some(finished) = handshake.finish().unwrap() {
            break finished;
        }
    };
    assert_eq!(
        limits,
        QueryLimits {
            max_in_flight: query::front::Config::default().max_in_flight.get(),
        }
    );
    assert_eq!(heartbeat.told(), ["beat", "serving"]);
    let mut client = QueryClient::new(limits, key);
    let query = Query {
        terms: vec!["alpha7".to_owned()],
        ..Query::default()
    };
    client.search(Some(TOPIC), &SearchArgs { query }).unwrap();
    let Some(QueryEvent::Search {
        answer: Ok(page), ..
    }) = query_event(&mut client, &mut transport, &mut stream).await
    else {
        panic!("no page");
    };
    assert_eq!(page.hits.len(), 1);
    client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: page.hits[0].reference.0.clone(),
                before: 1,
                after: 1,
                from: None,
            },
        )
        .unwrap();
    let Some(QueryEvent::Show {
        answer: Ok(shown), ..
    }) = query_event(&mut client, &mut transport, &mut stream).await
    else {
        panic!("not shown");
    };
    let texts: Vec<_> = shown
        .entries
        .iter()
        .map(|entry| entry.docs[0].text.as_str())
        .collect();
    assert_eq!(texts, ["alpha6", "alpha7", "alpha8"]);
    let named: Vec<bool> = shown.entries.iter().map(|entry| entry.named).collect();
    assert_eq!(named, [false, true, false]);
    assert_eq!(shown.entries[1].reference, page.hits[0].reference);
    client.finish();
    assert_eq!(
        query_event(&mut client, &mut transport, &mut stream).await,
        Some(QueryEvent::End(QueryReason::Done))
    );

    stop.send(()).unwrap();
    front.await.unwrap().unwrap();
    worker.join().unwrap().unwrap();
    acl_server.join().unwrap().unwrap();
    key_holder.join().unwrap().unwrap();
}

/// Waits for `thread` without blocking the runtime, which may still have to
/// drop the tasks holding the channels the thread serves.
async fn joined<T>(thread: thread::JoinHandle<T>) -> T {
    while !thread.is_finished() {
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    thread.join().unwrap()
}

/// Runs the ingest front, or else the query front, with a worker and an ACL
/// server on threads and `key_holder` as its key holder's end of the
/// channel, until `stop` resolves, and returns how the front ended. With
/// `refused`, the front is configured as it refuses to be.
async fn front_beside(
    ingest_service: bool,
    refused: bool,
    key_holder: net::UnixStream,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), FrontError> {
    let data = TempDir::new().unwrap();
    register(data.path(), TOPIC);
    let (acl_ours, mut acl_theirs) = net::UnixStream::pair().unwrap();
    let acl_config = acl_config(data.path(), auth::Listener::Ingest, vec![Capability::Write]);
    let acl_server = thread::spawn(move || acl_on(acl_config, &mut acl_theirs));
    let acl = UnixStream::from_std(acl_ours).unwrap();
    let key_holder = UnixStream::from_std(key_holder).unwrap();
    let keys = vec![server_public()];
    let ended = if ingest_service {
        let (worker_ours, mut worker_theirs) = net::UnixStream::pair().unwrap();
        let config = ingest_worker_config(data.path());
        let checks = worker_keys();
        let worker = thread::spawn(move || ingest_on(config, &mut worker_theirs, None, &checks));
        let channels = IngestFrontChannels {
            worker: UnixStream::from_std(worker_ours).unwrap(),
            acl,
            key_holder,
        };
        let config = front::Config {
            memory_budget: if refused {
                0
            } else {
                front::Config::default().memory_budget
            },
            ..front::Config::default()
        };
        let ended = ingest_front(
            front_config(config),
            keys,
            Arrivals::default(),
            channels,
            INCARNATION,
            MAX_FRAME,
            stop,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
            std::rc::Rc::new(()),
            Duration::MAX,
        )
        .await;
        joined(worker).await.unwrap();
        ended
    } else {
        let (workers, worker_ends) = query_channels(1);
        let config = query_config(data.path());
        let worker = thread::spawn(move || {
            taipe_server::query(
                &config,
                worker_ends,
                &worker_keys(),
                &PlainSeal,
                INCARNATION,
                MAX_FRAME,
                &shared_clock(),
                &unread_metrics(),
                &(Arc::new(taipe_metrics::NoopTopicMetrics)
                    as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>),
                unbeaten(),
                std::time::Duration::MAX,
            )
        });
        let channels = QueryFrontChannels {
            workers,
            acl,
            key_holder,
        };
        let config = query::front::Config {
            show_budget: if refused {
                Duration::ZERO
            } else {
                query::front::Config::default().show_budget
            },
            ..query::front::Config::default()
        };
        let ended = query_front(
            front_config(config),
            keys,
            Arrivals::default(),
            channels,
            INCARNATION,
            MAX_FRAME,
            stop,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
            std::rc::Rc::new(()),
            Duration::MAX,
        )
        .await;
        joined(worker).await.unwrap();
        ended
    };
    joined(acl_server).await.unwrap();
    ended
}

#[compio::test]
async fn a_front_whose_key_holder_is_gone_does_not_run() {
    for ingest_service in [true, false] {
        let (ours, theirs) = net::UnixStream::pair().unwrap();
        drop(theirs);
        let ended = front_beside(ingest_service, false, ours, async {}).await;
        assert!(
            matches!(&ended, Err(FrontError::Channel(taipe_ipc::Error::Io(error)))
                if error.kind() == std::io::ErrorKind::BrokenPipe),
            "{ended:?}"
        );
    }
}

#[compio::test]
async fn a_front_whose_key_holder_left_after_greeting_it_fails() {
    for ingest_service in [true, false] {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let mut hello = Vec::new();
        write_frame(&mut hello, MAX_FRAME, |out| {
            out.extend_from_slice(&INCARNATION.0);
            out.extend_from_slice(KeyHolder::NAME.as_bytes());
            Ok(())
        })
        .unwrap();
        let greeted = thread::spawn(move || {
            theirs.write_all(&hello).unwrap();
            let read = theirs.read(&mut [0; 64]).unwrap();
            assert_ne!(read, 0, "the front greets its key holder");
        });
        let left = async {
            joined(greeted).await;
            // A front stopped before it reads the key holder's close ends cleanly instead.
            compio::time::sleep(Duration::from_millis(50)).await;
        };
        let ended = front_beside(ingest_service, false, ours, left).await;
        assert!(
            matches!(ended, Err(FrontError::Channel(taipe_ipc::Error::Closed))),
            "{ended:?}"
        );
    }
}

#[compio::test]
async fn a_front_configured_as_it_refuses_does_not_run() {
    for ingest_service in [true, false] {
        let (ours, served) = if ingest_service {
            key_holder(front::Config::default().limits())
        } else {
            key_holder(query::front::Config::default().limits())
        };
        let ended = front_beside(ingest_service, true, ours, async {}).await;
        assert!(
            matches!(
                ended,
                Err(FrontError::Config(_) | FrontError::QueryConfig(_))
            ),
            "{ended:?}"
        );
        joined(served).await.unwrap();
    }
}

/// Ready at its second poll, so that every other task ready to run goes first.
struct Yielded(bool);

impl std::future::Future for Yielded {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        context.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

#[compio::test]
async fn a_front_whose_worker_has_not_said_hello_neither_beats_nor_serves() {
    let (worker_ours, _silent) = net::UnixStream::pair().unwrap();
    let (acl_ours, _acl) = net::UnixStream::pair().unwrap();
    let (key_holder_ours, _key_holder) = net::UnixStream::pair().unwrap();
    let heartbeat = std::rc::Rc::new(Recorded::default());
    let channels = IngestFrontChannels {
        worker: UnixStream::from_std(worker_ours).unwrap(),
        acl: UnixStream::from_std(acl_ours).unwrap(),
        key_holder: UnixStream::from_std(key_holder_ours).unwrap(),
    };
    let front = compio::runtime::spawn(ingest_front(
        front_config(front::Config::default()),
        vec![server_public()],
        Arrivals::default(),
        channels,
        INCARNATION,
        MAX_FRAME,
        std::future::pending(),
        std::rc::Rc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
        std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
        heartbeat.clone(),
        Duration::ZERO,
    ));
    for _ in 0..100 {
        Yielded(false).await;
    }
    assert_eq!(heartbeat.told(), Vec::<&str>::new());
    drop(front);
}

/// A heartbeat that sends what it is told on a channel.
struct Relay(Mutex<std::sync::mpsc::Sender<&'static str>>);

impl Relay {
    fn tell(&self, told: &'static str) {
        let _ = self.0.lock().unwrap().send(told);
    }
}

impl taipe_core::Beat for Relay {
    fn beat(&self) {
        self.tell("beat");
    }
}

impl taipe_roles::heartbeat::ProcessHeartbeat for Relay {
    fn serving(&self) {
        self.tell("serving");
    }
}

#[compio::test]
async fn the_query_worker_serves_once_every_lane_is_in_its_loop_and_beats_while_idle() {
    let data = TempDir::new().unwrap();
    let config = query_config(data.path());
    let (clients, worker_ends) = query_channels(2);
    let (sent, telling) = std::sync::mpsc::channel();
    let told = Arc::new(Relay(Mutex::new(sent)));
    let worker = thread::spawn(move || {
        taipe_server::query(
            &config,
            worker_ends,
            &worker_keys(),
            &PlainSeal,
            INCARNATION,
            MAX_FRAME,
            &shared_clock(),
            &unread_metrics(),
            &(Arc::new(taipe_metrics::NoopTopicMetrics)
                as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>),
            told,
            Duration::ZERO,
        )
    });
    let mut told = Vec::new();
    while !told
        .iter()
        .skip_while(|&&told| told != "serving")
        .any(|&told| told == "beat")
    {
        assert!(told.len() < 1000, "no beat after serving: {told:?}");
        told.push(
            telling
                .recv_timeout(Duration::from_secs(30))
                .expect("the heartbeat was told nothing more"),
        );
    }
    drop(clients);
    let _ = worker.join().unwrap();
    told.extend(telling.try_iter());
    assert_eq!(told.iter().filter(|&&told| told == "serving").count(), 1);
}
