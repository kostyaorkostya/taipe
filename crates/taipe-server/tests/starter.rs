//! The server as it runs: the binary's starter and the processes it starts,
//! reached over TCP as a collector reaches them.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use curve25519_dalek::MontgomeryPoint;
use hex::FromHex;
use rustix::io::{FdFlags, fcntl_dupfd_cloexec, fcntl_setfd};
use rustix::process::{Pid, Signal, kill_process};
use taipe_core::index::Timestamp;
use taipe_core::log::{
    self, Appended, Harness, IdentityId, Kept, LogRead, Lsn, ReadLimit, TopicId,
};
use taipe_core::registry::{Capabilities, Change, PublicKey, RegistryWrite};
use taipe_sqlite::{SqliteReader, SqliteRegistry, log_path};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event as AdminEvent, Failure as AdminFailure,
    Reason as AdminReason,
};
use taipe_wire::ingest::{Event, IngestClient, Reason};
use taipe_wire::noise::{ClientHandshake, Transport};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");
const TOPIC: TopicId = TopicId([1; 16]);
const WRITER: IdentityId = IdentityId([7; 16]);
const WRITER_KEY: [u8; 32] = [7; 32];
const WITHIN: Duration = Duration::from_secs(20);
/// How long a collector waits for the reply to its hello.
const HANDSHAKE_WAIT: Duration = Duration::from_secs(1);

/// A server started from the binary, with what it reported so far.
struct Server {
    starter: Child,
    lines: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl Server {
    /// Returns the server's public key, as the ingest front reports it.
    fn public(&self) -> [u8; 32] {
        let deadline = Instant::now() + WITHIN;
        let hex = loop {
            let reported = self.lines.lock().unwrap().iter().find_map(|line| {
                let serving =
                    line["role"] == "ingest-front" && line["fields"]["message"] == "serving";
                serving.then(|| line["fields"]["public_key"].as_str().unwrap().to_owned())
            });
            if let Some(hex) = reported {
                break hex;
            }
            assert!(Instant::now() < deadline, "the ingest front never served");
            thread::sleep(Duration::from_millis(10));
        };
        <[u8; 32]>::from_hex(hex).unwrap()
    }

    /// Starts the server on `data`, with a fresh key, listening for
    /// collectors on a free port, configured with `extra` besides.
    fn start(data: &Path, extra: &str) -> Self {
        Self::start_with(data, extra, None)
    }

    /// Starts the server as [`Self::start`] does, but handing it `activated`,
    /// an ingest and a query listener, as systemfd hands sockets over,
    /// rather than configuring where to listen.
    fn start_with(data: &Path, extra: &str, activated: Option<[TcpListener; 2]>) -> Self {
        write_key(&data.join("server.key"));
        let mut command = Command::new(BIN);
        let listen = match &activated {
            None => format!(
                "[listen]\ningest = \"127.0.0.1:0\"\nquery = \"127.0.0.1:0\"\nadmin = \"{}\"\n",
                data.join("admin.sock").display()
            ),
            Some([ingest, query]) => {
                let first = ingest.as_raw_fd();
                assert_eq!(
                    query.as_raw_fd(),
                    first + 1,
                    "systemfd passes them in a row"
                );
                for listener in [ingest, query] {
                    fcntl_setfd(listener, FdFlags::empty()).unwrap();
                }
                command
                    .env("LISTEN_FDS", "2")
                    .env("LISTEN_FDS_FIRST_FD", first.to_string());
                String::new()
            }
        };
        let config = data.join("server.toml");
        std::fs::write(
            &config,
            format!(
                "data = \"{}\"\nkey = \"server.key\"\n\n[log]\nformat = \"json\"\n\n\
                 {listen}\n[ingest.worker]\nrules = []\nsync = \"10ms\"\n{extra}",
                data.join("data").display()
            ),
        )
        .unwrap();
        // As on a host of two NUMA nodes, where mimalloc asks the kernel
        // which CPU each new thread runs on, sandboxed or not.
        command.env("MIMALLOC_USE_NUMA_NODES", "2");
        let mut starter = command
            .args(["run", "--config"])
            .arg(&config)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(activated);
        let lines = Arc::new(Mutex::new(Vec::new()));
        let stderr = starter.stderr.take().unwrap();
        let collected = Arc::clone(&lines);
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let line = line.unwrap();
                let parsed = serde_json::from_str(&line)
                    .unwrap_or_else(|error| panic!("{error}: not JSON: {line}"));
                collected.lock().unwrap().push(parsed);
            }
        });
        Self { starter, lines }
    }

    /// Returns the address the server listens on for `service`, `ingest` or
    /// `query`, as the starter reports it as it starts.
    fn address(&self, service: &str) -> SocketAddr {
        let starting = self.reported("starting", 1);
        starting[0]["fields"][service]
            .as_str()
            .and_then(|at| at.parse().ok())
            .unwrap_or_else(|| panic!("no {service} address in {}", starting[0]))
    }

    /// Returns the reports whose message is `message`, once there are at
    /// least `count`.
    fn reported(&self, message: &str, count: usize) -> Vec<serde_json::Value> {
        let deadline = Instant::now() + WITHIN;
        loop {
            let found: Vec<serde_json::Value> = self
                .lines
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line["fields"]["message"] == message)
                .cloned()
                .collect();
            if found.len() >= count {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "no {count} reports of {message:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Returns the pid of the latest process spawned as `role`.
    fn pid_of(&self, role: &str) -> i32 {
        let deadline = Instant::now() + WITHIN;
        loop {
            let latest = self.lines.lock().unwrap().iter().rev().find_map(|line| {
                let spawned =
                    line["fields"]["message"] == "spawned" && line["fields"]["role"] == role;
                spawned.then(|| line["fields"]["pid"].as_i64().unwrap())
            });
            if let Some(pid) = latest {
                return i32::try_from(pid).unwrap();
            }
            assert!(Instant::now() < deadline, "no {role} was spawned");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait(mut self) -> ExitStatus {
        let deadline = Instant::now() + WITHIN;
        loop {
            if let Some(status) = self.starter.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the starter did not stop");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    /// Kills a starter a failed test left running; its processes follow it.
    fn drop(&mut self) {
        let _ = self.starter.kill();
        let _ = self.starter.wait();
    }
}

fn signal(pid: i32, signal: Signal) {
    kill_process(Pid::from_raw(pid).unwrap(), signal).unwrap();
}

fn register(data: &Path) {
    let mut registry = SqliteRegistry::open(data.join("data")).unwrap();
    let created = Change::CreateTopic {
        id: TOPIC,
        name: "topic".into(),
    };
    registry.apply(created, Timestamp(0)).unwrap();
    let writer = Change::AddIdentity {
        id: WRITER,
        name: "collector".into(),
        key: PublicKey(MontgomeryPoint::mul_base_clamped(WRITER_KEY).to_bytes()),
        capabilities: Capabilities {
            write: true,
            ..Capabilities::default()
        },
        topic: Some(TOPIC),
    };
    registry.apply(writer, Timestamp(0)).unwrap();
}

/// A collector's connection, past its handshake.
struct Collector {
    client: IngestClient,
    transport: Transport,
    stream: TcpStream,
}

impl Collector {
    /// Connects to `server` as the identity of [`WRITER_KEY`], retrying
    /// while it is not serving yet.
    async fn connect(server: &Server) -> Self {
        Self::connect_as(server, &WRITER_KEY).await
    }

    /// Connects to `server` as the identity of `key`, retrying while it is
    /// not serving yet.
    async fn connect_as(server: &Server, key: &[u8; 32]) -> Self {
        let deadline = Instant::now() + WITHIN;
        loop {
            if let Some(collector) = Self::try_connect(server, key).await {
                return collector;
            }
            assert!(
                Instant::now() < deadline,
                "the server never answered; it reported {:#?}",
                server.lines.lock().unwrap()
            );
            compio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Connects once. A hello the server does not answer, such as one an
    /// ACL server that started after it was made refuses, gets no reply at
    /// all, so a collector gives up on it after a while and sends a new one.
    async fn try_connect(server: &Server, key: &[u8; 32]) -> Option<Self> {
        compio::time::timeout(HANDSHAKE_WAIT, Self::handshake(server, key))
            .await
            .ok()
            .flatten()
    }

    async fn handshake(server: &Server, key: &[u8; 32]) -> Option<Self> {
        let mut stream = TcpStream::connect(server.address("ingest")).await.ok()?;
        let (mut handshake, hello) = ClientHandshake::start(
            taipe_wire::ingest::SERVICE,
            key,
            &server.public(),
            jiff::Timestamp::now(),
        )
        .unwrap();
        let BufResult(written, _) = stream.write_all(hello).await;
        written.ok()?;
        let transport = loop {
            let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
            if read.ok()? == 0 {
                return None;
            }
            handshake.push(&chunk);
            if let Some(transport) = handshake.finish().ok()? {
                break transport;
            }
        };
        let mut collector = Self {
            client: IngestClient::new(),
            transport,
            stream,
        };
        match collector.event().await? {
            Event::Hello(_) => Some(collector),
            _ => None,
        }
    }

    async fn event(&mut self) -> Option<Event> {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        if !out.is_empty() {
            let mut frames = Vec::new();
            self.transport.seal(&out, &mut frames).unwrap();
            let BufResult(written, _) = self.stream.write_all(frames).await;
            written.ok()?;
        }
        loop {
            let mut data = Vec::new();
            self.transport.open(&mut data).ok()?;
            self.client.push(&data);
            if let Some(event) = self.client.next_event().unwrap() {
                return Some(event);
            }
            let BufResult(read, chunk) = self.stream.read(Vec::with_capacity(1 << 16)).await;
            if read.ok()? == 0 {
                return None;
            }
            self.transport.push(&chunk);
        }
    }

    /// Appends `line` after `head` and returns the new head.
    async fn append(&mut self, head: log::Head, line: &str) -> log::Head {
        let append = log::Append::continuing(
            head,
            Harness::from("claude-code"),
            vec![log::Line::Whole(line.to_owned().into())],
        );
        let id = self.client.append(Path::new("/s.jsonl"), &append).unwrap();
        match self.event().await {
            Some(Event::Append {
                id: answered,
                answer: Ok(Appended::Committed(head)),
            }) if answered == id => head,
            other => panic!("{other:?}"),
        }
    }

    async fn finish(mut self) {
        self.client.finish();
        assert_eq!(self.event().await, Some(Event::End(Reason::Done)));
    }
}

#[compio::test]
async fn the_server_stores_appends_restarts_a_failed_group_and_stops_in_order() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "");

    let mut collector = Collector::connect(&server).await;
    let head = collector
        .append(log::Head::empty(0), "{\"first\":1}\n")
        .await;
    collector.finish().await;

    let worker = server.pid_of("ingest-worker");
    signal(worker, Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "ingest");
    server.reported("spawned", 11);
    assert_ne!(server.pid_of("ingest-worker"), worker);

    let mut collector = Collector::connect(&server).await;
    collector.append(head, "{\"second\":2}\n").await;
    collector.finish().await;

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    let lines = lines.lock().unwrap();
    let exits: Vec<&str> = lines
        .iter()
        .skip_while(|line| line["fields"]["message"] != "stopping")
        .filter(|line| line["fields"]["message"] == "exited")
        .map(|line| line["fields"]["role"].as_str().unwrap())
        .collect();
    assert_eq!(exits.len(), 8, "{exits:?}");
    assert_eq!(exits.last(), Some(&"indexer"));
    let refused: Vec<&serde_json::Value> = lines
        .iter()
        .filter(|line| {
            line["fields"]["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("killed for a system call"))
        })
        .collect();
    assert!(refused.is_empty(), "{refused:?}");

    let stored = SqliteReader::open(log_path(&dir.path().join("data"), TOPIC))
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
}

/// Writes a server key to `path` as an operator does:
/// `head -c32 /dev/urandom > server.key`, readable by its owner alone.
fn write_key(path: &Path) {
    let mut key = [0; 32];
    getrandom::fill(&mut key).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(&key).unwrap();
}

/// Returns what each descriptor of process `pid` names, as `readlink`
/// shows it, such as `socket:[123]` or a path.
fn descriptors(pid: i32) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .map(|target| target.display().to_string())
        .collect()
}

/// Returns the socket inode of the TCP listener on `address`, from
/// `/proc/net/tcp`.
fn listener_inode(address: SocketAddr) -> String {
    let tcp = std::fs::read_to_string("/proc/net/tcp").unwrap();
    let local = format!("0100007F:{:04X}", address.port());
    let line = tcp
        .lines()
        .find(|line| {
            line.split_whitespace().nth(1) == Some(&local)
                && line.split_whitespace().nth(3) == Some("0A")
        })
        .unwrap_or_else(|| panic!("no listener on {address}"));
    format!("socket:[{}]", line.split_whitespace().nth(9).unwrap())
}

/// Returns two listeners on free ports whose descriptors follow each other,
/// as systemfd hands sockets over: copies of them high in the descriptor
/// table, where the two numbers are free.
fn consecutive_listeners() -> [TcpListener; 2] {
    let listeners = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    for base in (900..1000).step_by(2) {
        let [first, second] = &listeners;
        let first = fcntl_dupfd_cloexec(first, base).unwrap();
        let second = fcntl_dupfd_cloexec(second, base + 1).unwrap();
        if (first.as_raw_fd(), second.as_raw_fd()) == (base, base + 1) {
            return [TcpListener::from(first), TcpListener::from(second)];
        }
    }
    panic!("no two free descriptors in a row");
}

#[compio::test]
async fn sockets_handed_over_as_systemfd_does_are_served() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let handed = consecutive_listeners();
    let ingest = handed[0].local_addr().unwrap();
    let server = Server::start_with(dir.path(), "", Some(handed));
    assert_eq!(
        server.address("ingest"),
        ingest,
        "the starter serves the socket it was handed"
    );
    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"handed\":1}\n")
        .await;
    collector.finish().await;
}

#[test]
fn each_process_holds_only_what_it_was_handed() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    server.reported("spawned", 7);
    let key = dir.path().join("server.key").display().to_string();
    let ingest = listener_inode(server.address("ingest"));
    let query = listener_inode(server.address("query"));
    let deadline = Instant::now() + WITHIN;
    for role in [
        "ingest-worker",
        "ingest-acl",
        "ingest-front",
        "query-worker",
        "query-acl",
        "query-front",
        "indexer",
        "admin",
    ] {
        let pid = server.pid_of(role);
        loop {
            let held = descriptors(pid);
            let holds_key = held.contains(&key);
            let listening = (held.contains(&ingest), held.contains(&query));
            let expected = match role {
                "ingest-front" => (true, false),
                "query-front" => (false, true),
                _ => (false, false),
            };
            if !holds_key && listening == expected {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{role} holds {held:?}, the key {key}, listeners {ingest} {query}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[test]
fn every_process_narrows_itself_before_it_runs() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let sandboxed = server.reported("sandboxed", 8);
    let landlock = std::fs::read_to_string("/sys/kernel/security/lsm")
        .is_ok_and(|lsm| lsm.split(',').any(|name| name.trim() == "landlock"));
    for line in &sandboxed {
        let enforced = &line["fields"]["landlock"];
        assert_eq!(enforced != "not", landlock, "{line}");
    }
    for role in [
        "ingest-worker",
        "ingest-acl",
        "ingest-front",
        "query-worker",
        "query-acl",
        "query-front",
        "indexer",
        "admin",
    ] {
        assert!(sandboxed.iter().any(|line| line["role"] == role), "{role}");
        let status =
            std::fs::read_to_string(format!("/proc/{}/status", server.pid_of(role))).unwrap();
        assert!(status.contains("\nNoNewPrivs:\t1\n"), "{role}: {status}");
        assert!(status.contains("\nSeccomp:\t2\n"), "{role}: {status}");
    }
}

#[test]
fn an_indexer_that_stops_beating_is_killed_and_started_again() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(
        dir.path(),
        "\n[starter]\nparse_timeout = \"1s\"\nheartbeat_timeout = \"1s\"\n",
    );
    let indexer = server.pid_of("indexer");
    let frozen = Instant::now();
    signal(indexer, Signal::STOP);
    server.reported("the indexer stopped beating, killing it", 1);
    assert!(frozen.elapsed() >= Duration::from_millis(900));
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "indexer");
    server.reported("spawned", 9);
    assert_ne!(server.pid_of("indexer"), indexer);
    thread::sleep(Duration::from_millis(1500));
    let kills = server.reported("the indexer stopped beating, killing it", 1);
    assert_eq!(
        kills.len(),
        1,
        "killed once, and the indexer started after it, which beats, left alone"
    );

    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());
}

#[test]
fn a_second_stop_signal_kills_what_is_left_at_once() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let mut server = Server::start(dir.path(), "");
    let front = server.pid_of("ingest-front");
    signal(front, Signal::STOP);
    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    server.reported("stopping", 1);
    thread::sleep(Duration::from_millis(300));
    assert!(
        server.starter.try_wait().unwrap().is_none(),
        "a front that cannot drain holds the stop"
    );
    let asked = Instant::now();
    signal(starter, Signal::TERM);
    server.reported("asked again to stop, killing the processes", 1);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    assert!(asked.elapsed() < Duration::from_secs(5));
    let killed = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line["fields"]["message"] == "killed by a signal")
        .count();
    assert!(killed >= 1);
}

#[test]
fn the_starter_kills_what_has_not_stopped_by_the_deadline() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(
        dir.path(),
        "\n[ingest.front.accepting]\ndrain_timeout = \"1s\"\n\
         \n[query.front.accepting]\ndrain_timeout = \"1s\"\n",
    );
    signal(server.pid_of("ingest-front"), Signal::STOP);
    let stopped = Instant::now();
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    let kills = server.reported(
        "killing the processes still running past the stop timeout",
        1,
    );
    assert_eq!(kills.len(), 1);
    assert!(stopped.elapsed() >= Duration::from_secs(10));
    assert!(server.wait().success());
}

/// Sends `request` on the admin socket at `socket` and returns its answer,
/// connecting again while the admin server is not serving yet.
fn admin(socket: &Path, request: AdminRequest) -> Result<AdminAnswer, AdminFailure> {
    let deadline = Instant::now() + WITHIN;
    let mut stream = loop {
        match std::os::unix::net::UnixStream::connect(socket) {
            Ok(stream) => break stream,
            Err(error) => {
                assert!(Instant::now() < deadline, "no admin socket: {error}");
                thread::sleep(Duration::from_millis(10));
            }
        }
    };
    stream.set_read_timeout(Some(WITHIN)).unwrap();
    let mut client = AdminClient::new();
    let id = client.send(request).unwrap();
    client.finish();
    let mut out = Vec::new();
    client.drain_output(&mut out);
    stream.write_all(&out).unwrap();
    let mut answer = None;
    let mut chunk = vec![0; 1 << 16];
    loop {
        while let Some(event) = client.next_event().unwrap() {
            match event {
                AdminEvent::Answer {
                    id: answered,
                    answer: given,
                } if answered == id => {
                    answer = Some(given);
                }
                AdminEvent::End(AdminReason::Done) => return answer.unwrap(),
                other => panic!("{other:?}"),
            }
        }
        let read = std::io::Read::read(&mut stream, &mut chunk).unwrap();
        assert_ne!(read, 0, "the admin server ended without an end");
        client.push(&chunk[..read]);
    }
}

#[test]
fn the_admin_socket_changes_the_registry_as_its_user() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let socket = dir.path().join("admin.sock");
    let server = Server::start(dir.path(), "");
    let created = admin(
        &socket,
        AdminRequest::CreateTopic {
            name: "work".into(),
        },
    );
    let Ok(AdminAnswer::Topic(topic)) = created else {
        panic!("{created:?}");
    };
    let mode = std::fs::metadata(&socket).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let issued = admin(
        &socket,
        AdminRequest::IssueIdentity {
            name: "laptop".into(),
            capabilities: Capabilities::WRITE,
            topic: Some("work".into()),
        },
    );
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(issued.server_key, server.public());
    assert_eq!(issued.identity.topic, Some(topic.id));

    let audit = admin(&socket, AdminRequest::ReadAudit { after: 0 });
    let Ok(AdminAnswer::Audit(audit)) = audit else {
        panic!("{audit:?}");
    };
    let uid = rustix::process::getuid().as_raw();
    assert_eq!(audit.items.len(), 2);
    assert!(audit.items.iter().all(|record| record.uid == Some(uid)));
    let stored = SqliteRegistry::open(dir.path().join("data"))
        .unwrap()
        .registry()
        .unwrap();
    assert_eq!(
        stored.live_topic("work").map(|topic| topic.id),
        Some(topic.id)
    );

    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    assert!(!socket.exists(), "the starter removes the socket it bound");
    assert!(
        lines
            .lock()
            .unwrap()
            .iter()
            .any(|line| line["fields"]["message"] == "exited" && line["fields"]["role"] == "admin")
    );
}

/// Runs `taipe-server admin` on the admin socket at `socket` with `args`,
/// and returns its standard output, failing the test if it fails.
fn cli(socket: &Path, args: &[&str]) -> String {
    let run = Command::new(BIN)
        .arg("admin")
        .arg("--socket")
        .arg(socket)
        .args(args)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    String::from_utf8(run.stdout).unwrap()
}

#[compio::test]
async fn an_identity_issued_with_the_admin_cli_appends_until_revoked() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    let deadline = Instant::now() + WITHIN;
    while !socket.exists() {
        assert!(Instant::now() < deadline, "no admin socket");
        thread::sleep(Duration::from_millis(10));
    }
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    let created = json(cli(&socket, &["topic", "create", "work"]));
    assert_eq!(created["name"], "work");
    assert_eq!(created["deleted"], false);
    let credential = json(cli(
        &socket,
        &[
            "identity", "issue", "laptop", "--caps", "write", "--topic", "work",
        ],
    ));
    assert_eq!(credential["identity"]["name"], "laptop");
    assert_eq!(credential["identity"]["topic_name"], "work");
    let key = |field: &str| <[u8; 32]>::from_hex(credential[field].as_str().unwrap()).unwrap();
    assert_eq!(key("server_key"), server.public());

    let private = key("private_key");
    let mut collector = Collector::connect_as(&server, &private).await;
    collector
        .append(log::Head::empty(0), "{\"issued\":1}\n")
        .await;
    collector.finish().await;

    cli(&socket, &["identity", "revoke", "laptop"]);
    assert!(
        Collector::try_connect(&server, &private).await.is_none(),
        "a revoked identity gets no handshake"
    );
    let listed = json(cli(&socket, &["identity", "list"]));
    assert_eq!(listed[0]["name"], "laptop");
    assert_eq!(listed[0]["revoked"], true);
    assert_eq!(listed[0]["topic_name"], "work");
    let audit = json(cli(&socket, &["audit"]));
    let kinds: Vec<&str> = audit
        .as_array()
        .unwrap()
        .iter()
        .map(|record| record["change"]["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["create_topic", "add_identity", "revoke_identity"]);
    let uid = rustix::process::getuid().as_raw();
    assert!(
        audit
            .as_array()
            .unwrap()
            .iter()
            .all(|record| record["uid"] == uid)
    );
}

#[test]
fn a_config_the_processes_would_refuse_stops_the_starter_at_once() {
    let dir = TempDir::new().unwrap();
    write_key(&dir.path().join("server.key"));
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        "data = \"/nonexistent\"\nkey = \"server.key\"\n\
         [listen]\ningest = \"127.0.0.1:0\"\nquery = \"127.0.0.1:0\"\n\
         [ingest.worker]\nrules = []\nsync = \"0s\"\n",
    )
    .unwrap();
    let run = Command::new(BIN)
        .args(["run", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(!run.status.success());
    let stderr = String::from_utf8_lossy(&run.stderr);
    let reports: Vec<serde_json::Value> = stderr
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("not JSON: {line}")))
        .collect();
    let failures: Vec<&serde_json::Value> = reports
        .iter()
        .filter(|report| report["fields"]["message"] == "the server did not start")
        .collect();
    assert_eq!(failures.len(), 1, "{stderr}");
    assert!(
        failures[0]["fields"]["error"]
            .as_str()
            .unwrap()
            .contains("ingest.worker.sync"),
        "{stderr}"
    );
}

/// Connects as [`taipe::TcpDial`] does, but waits a second at most for each
/// handshake: a hello from an identity the query ACL server has not loaded
/// yet goes unanswered, and the next one is answered once it has.
struct Polling(taipe::TcpDial);

impl taipe::Dial for Polling {
    type Stream = std::net::TcpStream;

    fn dial(
        &mut self,
        deadline: Instant,
    ) -> Result<taipe_client::Connection<std::net::TcpStream>, taipe_client::ConnectError> {
        self.0.dial(deadline.min(Instant::now() + HANDSHAKE_WAIT))
    }

    fn wait(&mut self, wait: std::time::Duration) {
        thread::sleep(wait.min(Duration::from_millis(100)));
    }

    fn server(&self) -> &str {
        self.0.server()
    }
}

/// Runs the query CLI with `args` and returns whether it succeeded, with
/// what it printed.
fn query_cli(dial: &mut Polling, args: &[&str]) -> (bool, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let request = taipe::args::parse("taipe", args)
        .unwrap()
        .command
        .request(jiff::Timestamp::now())
        .unwrap();
    let invocation = taipe::Invocation {
        program: "taipe".to_owned(),
        config: None,
    };
    let code = taipe::execute(request, &invocation, dial, &mut out, &mut err);
    (
        code == std::process::ExitCode::SUCCESS,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn prompt(uuid: &str, ts: &str, text: &str) -> String {
    format!(
        r#"{{"type":"user","uuid":"{uuid}","sessionId":"s-1","timestamp":"{ts}","version":"2.1.285","message":{{"role":"user","content":"{text}"}}}}"#
    ) + "\n"
}

#[compio::test]
async fn the_query_cli_searches_and_shows_what_a_collector_appended() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    let deadline = Instant::now() + WITHIN;
    while !socket.exists() {
        assert!(Instant::now() < deadline, "no admin socket");
        thread::sleep(Duration::from_millis(10));
    }
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    cli(&socket, &["topic", "create", "work"]);
    let writer = json(cli(
        &socket,
        &[
            "identity", "issue", "laptop", "--caps", "write", "--topic", "work",
        ],
    ));
    let reader = cli(
        &socket,
        &[
            "identity",
            "issue",
            "agent",
            "--caps",
            "read,search",
            "--topic",
            "work",
        ],
    );
    let credential = dir.path().join("agent.json");
    std::fs::write(&credential, reader).unwrap();

    let private = <[u8; 32]>::from_hex(writer["private_key"].as_str().unwrap()).unwrap();
    let mut collector = Collector::connect_as(&server, &private).await;
    let mut head = log::Head::empty(0);
    for (uuid, ts, text) in [
        ("u-1", "2026-11-09T10:00:00Z", "set up the build"),
        (
            "u-2",
            "2026-11-09T10:01:00Z",
            "zigbuild says connection refused",
        ),
        ("u-3", "2026-11-09T10:02:00Z", "try the other port"),
    ] {
        head = collector.append(head, &prompt(uuid, ts, text)).await;
    }
    collector.finish().await;

    let address = server.address("query");
    let mut dial = Polling(taipe::TcpDial {
        server: address.to_string(),
        addresses: vec![address],
        credential: taipe_client::Credential::load(&credential).unwrap(),
    });
    let deadline = Instant::now() + WITHIN;
    loop {
        let (ok, out, err) = query_cli(&mut dial, &["search", "other port"]);
        if ok && out.contains("other port") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the last line was never indexed: {out}{err}; the server reported {:#?}",
            server.lines.lock().unwrap()
        );
        thread::sleep(Duration::from_millis(100));
    }
    let (ok, found, err) = query_cli(&mut dial, &["search", "zigbuild", "refused"]);
    assert!(ok, "{err}");
    let first = found.lines().next().unwrap();
    assert!(
        first.contains("prompt  2026-11-09T10:01:00Z  session s-1"),
        "{found}"
    );
    assert!(
        found.contains("[[zigbuild]] says connection [[refused]]"),
        "{found}"
    );
    assert!(found.contains("-- 1 hit"), "{found}");

    let named = first.split(' ').next().unwrap();
    let (ok, shown, err) = query_cli(&mut dial, &["show", named, "-C", "1"]);
    assert!(ok, "{err}");
    let texts: Vec<&str> = shown
        .lines()
        .filter_map(|line| line.strip_prefix("        "))
        .collect();
    assert_eq!(
        texts,
        [
            "set up the build",
            "zigbuild says connection refused",
            "try the other port"
        ],
        "{shown}"
    );
    assert!(shown.contains(&format!("> {named}")), "{shown}");

    let (ok, session, err) = query_cli(&mut dial, &["session", "s-1", "--json"]);
    assert!(ok, "{err}");
    let session = json(session);
    let listed: Vec<&str> = session["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["snippet"]["text"].as_str().unwrap())
        .collect();
    assert_eq!(
        listed,
        [
            "set up the build",
            "zigbuild says connection refused",
            "try the other port"
        ]
    );
    let killed: Vec<_> = server
        .lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| {
            line["fields"]["message"]
                .as_str()
                .is_some_and(|message| message.starts_with("killed"))
        })
        .cloned()
        .collect();
    assert!(killed.is_empty(), "{killed:#?}");
}
