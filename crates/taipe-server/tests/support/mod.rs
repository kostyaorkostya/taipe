// Each test binary compiles this module and uses only part of it.
#![allow(dead_code)]

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{self, Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use curve25519_dalek::MontgomeryPoint;
use hex::FromHex;
use rustix::io::{FdFlags, fcntl_setfd};
use rustix::process::{Pid, Signal, getpid, kill_process, set_child_subreaper};
use taipe_backup::{Event as FileEvent, Kind, Reader, Writer};
use taipe_core::index::Timestamp;
use taipe_core::log::{self, Appended, Harness};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Change, PublicKey, RegistryWrite};
use taipe_proto::backup::v1::{Record, record};
use taipe_sqlite::{FORMAT, SqliteRegistry, format_path};
use taipe_wire::ingest::{self, Event, IngestClient, Reason};
use taipe_wire::noise::{ClientHandshake, Established, Transport};

pub const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");
pub const TOPIC: TopicId = TopicId([1; 16]);
pub const WRITER: IdentityId = IdentityId([7; 16]);
pub const WRITER_KEY: [u8; 32] = [7; 32];
pub const WITHIN: Duration = Duration::from_secs(20);
/// How long a collector waits for the reply to its hello.
pub const HANDSHAKE_WAIT: Duration = Duration::from_secs(1);

/// A server started from the binary, with what it reported so far.
pub struct Server {
    pub starter: Child,
    pub lines: Arc<Mutex<Vec<serde_json::Value>>>,
    _deadline: Deadline,
}

/// Kills the processes the test binary started, and theirs, and aborts it,
/// naming the test that made the deadline, if it is still held past
/// [`Deadline::AFTER`].
///
/// A thread of its own does it, outside the test's executor, so that it ends
/// a test spinning in a poll that never returns, or waiting on a starter
/// that restarts a process forever. The processes are killed first, since
/// the abort would leave them running, holding open whatever output of the
/// test binary they inherited. A process another test thread starts after
/// the last pass over them is left running.
pub struct Deadline {
    _held: Sender<()>,
}

impl Deadline {
    /// How long a test may hold a deadline: a bound on a hang of broken
    /// code, never a measure of working code, so far past the slowest
    /// passing test on a loaded runner.
    const AFTER: Duration = Duration::from_mins(5);

    pub fn start() -> Self {
        Self::within(Self::AFTER)
    }

    pub fn within(limit: Duration) -> Self {
        let test = thread::current().name().unwrap_or("a test").to_owned();
        let (held, watching) = mpsc::channel();
        thread::spawn(move || {
            if watching.recv_timeout(limit) == Err(RecvTimeoutError::Timeout) {
                // Not `eprintln!`: the test harness captures what it prints
                // on a test's threads and would lose it in the abort.
                let _ = writeln!(
                    std::io::stderr(),
                    "{test} ran past its deadline of {limit:?}"
                );
                Self::kill_descendants();
                process::abort();
            }
        });
        Self { _held: held }
    }

    /// How many passes [`Self::kill_descendants`] makes at most, 10 ms
    /// apart: far more than the depth of any tree of processes a test
    /// starts.
    const PASSES: usize = 100;

    /// Kills every live process below this one, pass after pass, until a
    /// pass finds none.
    ///
    /// As a child subreaper this process becomes the parent of each orphan
    /// below it, so that a process whose parent was killed is a child in
    /// the next pass. Made one only here: before, every worker a starter
    /// leaves would become a zombie child of the test binary rather than
    /// be gone, as the tests that check a worker is gone expect.
    fn kill_descendants() {
        let _ = set_child_subreaper(Some(getpid()));
        for _ in 0..Self::PASSES {
            if Self::kill_children() == 0 {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Kills every process whose parent is this one and that is not a
    /// zombie, returning how many.
    fn kill_children() -> usize {
        let me = process::id().to_string();
        let mut killed = 0;
        for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
                continue;
            };
            let Some((_, fields)) = stat.rsplit_once(") ") else {
                continue;
            };
            let mut fields = fields.split(' ');
            let (state, parent) = (fields.next(), fields.next());
            let pid = entry.file_name().to_str().and_then(|pid| pid.parse().ok());
            if parent == Some(me.as_str())
                && state != Some("Z")
                && let Some(pid) = pid.and_then(Pid::from_raw)
            {
                let _ = kill_process(pid, Signal::KILL);
                killed += 1;
            }
        }
        killed
    }
}

impl Server {
    /// Returns the server's public key, as the ingest front reports it.
    pub fn public(&self) -> [u8; 32] {
        let deadline = SystemClock.now() + WITHIN;
        let hex = loop {
            let reported = self.lines.lock().unwrap().iter().find_map(|line| {
                let serving =
                    line["role"] == "ingest-front" && line["fields"]["message"] == "serving";
                serving.then(|| line["fields"]["public_key"].as_str().unwrap().to_owned())
            });
            if let Some(hex) = reported {
                break hex;
            }
            assert!(
                SystemClock.now() < deadline,
                "the ingest front never served"
            );
            thread::sleep(Duration::from_millis(10));
        };
        <[u8; 32]>::from_hex(hex).unwrap()
    }

    /// Starts the server on `data`, with a fresh key, listening for
    /// collectors on a free port, configured with `extra` besides.
    pub fn start(data: &Path, extra: &str) -> Self {
        Self::start_with(data, extra, None)
    }

    /// Starts the server as [`Self::start`] does, reporting at `level`.
    pub fn start_at_level(data: &Path, level: &str, extra: &str) -> Self {
        let worker = format!("rules = []\n{extra}");
        Self::launch_with_level(data, "", "", &worker, None, false, &[], Some(level))
    }

    /// Starts the server as [`Self::start`] does, but handing it `activated`,
    /// listeners in the order socket activation names them, as systemfd
    /// hands sockets over, rather than configuring where to listen.
    pub fn start_with(data: &Path, extra: &str, activated: Option<Vec<OwnedFd>>) -> Self {
        Self::launch(data, "", extra, activated)
    }

    /// Starts the server as [`Self::start`] does, with a backup server on
    /// `backup.sock` beside the admin socket.
    pub fn start_with_backup(data: &Path, extra: &str) -> Self {
        Self::start_with_backup_and_environment(data, extra, &[])
    }

    /// Starts the server as [`Self::start_with_backup`] does, with the
    /// variables `environment` set.
    pub fn start_with_backup_and_environment(
        data: &Path,
        extra: &str,
        environment: &[(&str, &OsStr)],
    ) -> Self {
        let listen = format!("backup = \"{}\"\n", data.join("backup.sock").display());
        Self::launch_listening(data, "", &listen, extra, None, false, environment)
    }

    /// Starts the server as [`Self::start`] does, with a metrics server on
    /// `metrics.sock` beside the admin socket.
    pub fn start_with_metrics(data: &Path, extra: &str) -> Self {
        let listen = format!("metrics = \"{}\"\n", data.join("metrics.sock").display());
        Self::launch_listening(data, "", &listen, extra, None, false, &[])
    }

    /// Starts the server as [`Self::start_with_metrics`] does, telling
    /// systemd's notify `socket` of its readiness.
    pub fn start_notifying(data: &Path, extra: &str, socket: &Path) -> Self {
        let listen = format!("metrics = \"{}\"\n", data.join("metrics.sock").display());
        let notify = [("NOTIFY_SOCKET", socket.as_os_str())];
        Self::launch_listening(data, "", &listen, extra, None, false, &notify)
    }

    /// Starts the server as [`Self::start_notifying`] does, with a backup
    /// server on `backup.sock` and a web server on `web.sock` too.
    pub fn start_notifying_with_backup(data: &Path, extra: &str, socket: &Path) -> Self {
        let listen = format!(
            "metrics = \"{}\"\nbackup = \"{}\"\nweb = \"{}\"\n",
            data.join("metrics.sock").display(),
            data.join("backup.sock").display(),
            data.join("web.sock").display()
        );
        let notify = [("NOTIFY_SOCKET", socket.as_os_str())];
        Self::launch_listening(data, "", &listen, extra, None, false, &notify)
    }

    /// Starts the server as [`Self::start`] does, listening besides the
    /// admin socket as `listening` says, in the `listen` section.
    pub fn start_listening(data: &Path, listening: &str, extra: &str) -> Self {
        Self::launch_listening(data, "", listening, extra, None, false, &[])
    }

    /// Starts the server as [`Self::start_with_backup`] does, in restore
    /// mode.
    pub fn start_restoring(data: &Path, extra: &str) -> Self {
        let listen = format!("backup = \"{}\"\n", data.join("backup.sock").display());
        Self::start_restoring_listening(data, &listen, extra)
    }

    /// Starts the server in restore mode, listening besides the admin
    /// socket as `listening` says, in the `listen` section.
    pub fn start_restoring_listening(data: &Path, listening: &str, extra: &str) -> Self {
        Self::launch_listening(data, "", listening, extra, None, true, &[])
    }

    /// Starts the server as [`Self::start`] does, holding besides its fresh
    /// key the previous keys in the files `previous`, each written afresh
    /// beside the configuration.
    pub fn start_with_previous_keys(data: &Path, previous: &[&str]) -> Self {
        for name in previous {
            write_key(&data.join(name));
        }
        let names: Vec<String> = previous.iter().map(|name| format!("\"{name}\"")).collect();
        let top = format!("previous_keys = [{}]\n", names.join(", "));
        Self::launch(data, &top, "", None)
    }

    /// Starts the server as [`Self::start`] does, its rules those of the
    /// file `rules.toml` in `data`, written as `rules`, and no
    /// `ingest.worker.rules`.
    pub fn start_with_rules_file_alone(data: &Path, rules: &str) -> Self {
        std::fs::write(data.join("rules.toml"), rules).unwrap();
        Self::launch_configured(
            data,
            "",
            "",
            "rules_file = \"rules.toml\"\n",
            None,
            false,
            &[],
        )
    }

    fn launch(data: &Path, top: &str, extra: &str, activated: Option<Vec<OwnedFd>>) -> Self {
        Self::launch_listening(data, top, "", extra, activated, false, &[])
    }

    fn launch_listening(
        data: &Path,
        top: &str,
        listening: &str,
        extra: &str,
        activated: Option<Vec<OwnedFd>>,
        restore: bool,
        environment: &[(&str, &OsStr)],
    ) -> Self {
        let worker = format!("rules = []\n{extra}");
        Self::launch_configured(
            data,
            top,
            listening,
            &worker,
            activated,
            restore,
            environment,
        )
    }

    /// Starts the server with `worker` in the `ingest.worker` section, after
    /// its `sync`, and with the rest as [`Self::launch_listening`] has it.
    fn launch_configured(
        data: &Path,
        top: &str,
        listening: &str,
        worker: &str,
        activated: Option<Vec<OwnedFd>>,
        restore: bool,
        environment: &[(&str, &OsStr)],
    ) -> Self {
        Self::launch_with_level(
            data,
            top,
            listening,
            worker,
            activated,
            restore,
            environment,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn launch_with_level(
        data: &Path,
        top: &str,
        listening: &str,
        worker: &str,
        activated: Option<Vec<OwnedFd>>,
        restore: bool,
        environment: &[(&str, &OsStr)],
        level: Option<&str>,
    ) -> Self {
        let key = data.join("server.key");
        if !key.exists() {
            write_key(&key);
        }
        let mut command = Command::new(BIN);
        let listen = match &activated {
            None => format!(
                "[listen]\ningest = \"127.0.0.1:0\"\nquery = \"127.0.0.1:0\"\nadmin = \"{}\"\n\
                 {listening}",
                data.join("admin.sock").display()
            ),
            Some(handed) => {
                let first = handed[0].as_raw_fd();
                for (fd, listener) in (first..).zip(handed) {
                    assert_eq!(listener.as_raw_fd(), fd, "systemfd passes them in a row");
                    fcntl_setfd(listener, FdFlags::empty()).unwrap();
                }
                command
                    .env("LISTEN_FDS", handed.len().to_string())
                    .env("LISTEN_FDS_FIRST_FD", first.to_string());
                String::new()
            }
        };
        let level = level.map_or_else(String::new, |level| format!("level = \"{level}\"\n"));
        let config = data.join("server.toml");
        std::fs::write(
            &config,
            format!(
                "data = \"{}\"\nkey = \"server.key\"\n{top}\n[log]\nformat = \"json\"\n{level}\n\
                 {listen}\n[ingest.worker]\nsync = \"10ms\"\n{worker}",
                data.join("data").display()
            ),
        )
        .unwrap();
        // As on a host of two NUMA nodes, where mimalloc asks the kernel
        // which CPU each new thread runs on, sandboxed or not.
        command.env("MIMALLOC_USE_NUMA_NODES", "2");
        command.envs(environment.iter().copied());
        let mut starter = command
            .args(["run", "--config"])
            .arg(&config)
            .args(restore.then_some("--restore"))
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
        Self {
            _deadline: Deadline::start(),
            starter,
            lines,
        }
    }

    /// Returns the address the server listens on for `service`, `ingest` or
    /// `query`, as the starter reports it as it starts.
    pub fn address(&self, service: &str) -> SocketAddr {
        let starting = self.reported("starting", 1);
        starting[0]["fields"][service]
            .as_str()
            .and_then(|at| at.parse().ok())
            .unwrap_or_else(|| panic!("no {service} address in {}", starting[0]))
    }

    /// Returns the reports whose message is `message`, once there are at
    /// least `count`.
    pub fn reported(&self, message: &str, count: usize) -> Vec<serde_json::Value> {
        let deadline = SystemClock.now() + WITHIN;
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
                SystemClock.now() < deadline,
                "no {count} reports of {message:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits for a report of `message` and returns its `error` field.
    pub fn error_of(&self, message: &str) -> String {
        let reported = self.reported(message, 1);
        reported[0]["fields"]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("no error in {}", reported[0]))
            .to_owned()
    }

    /// Returns the environment of the latest process spawned as `role`,
    /// once it shows the `TAIPE_FDS` the starter hands it.
    ///
    /// The starter reports a process spawned while its exec may still be
    /// running, and until the exec has set up the new stack the process's
    /// `/proc/<pid>/environ` shows the starter's environment or none.
    pub fn environment(&self, role: &str) -> Vec<String> {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            let environ = std::fs::read(format!("/proc/{}/environ", self.pid_of(role))).unwrap();
            let environment: Vec<String> = environ
                .split(|&byte| byte == 0)
                .map(|var| String::from_utf8_lossy(var).into_owned())
                .collect();
            if environment.iter().any(|var| var.starts_with("TAIPE_FDS=")) {
                return environment;
            }
            assert!(SystemClock.now() < deadline, "{role} shows no environment");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Returns the pid of the latest process spawned as `role`.
    pub fn pid_of(&self, role: &str) -> i32 {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            let latest = self.lines.lock().unwrap().iter().rev().find_map(|line| {
                let spawned =
                    line["fields"]["message"] == "spawned" && line["fields"]["role"] == role;
                spawned.then(|| line["fields"]["pid"].as_i64().unwrap())
            });
            if let Some(pid) = latest {
                return i32::try_from(pid).unwrap();
            }
            assert!(SystemClock.now() < deadline, "no {role} was spawned");
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn wait(mut self) -> ExitStatus {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Some(status) = self.starter.try_wait().unwrap() {
                return status;
            }
            assert!(SystemClock.now() < deadline, "the starter did not stop");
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

pub fn register(data: &Path) {
    write_format(&data.join("data"));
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
        write_topic: Some(TOPIC),
        allowances: std::collections::BTreeMap::new(),
        list: false,
    };
    registry.apply(writer, Timestamp(0)).unwrap();
}

/// Writes this build's `format` into the data directory `data`, as the
/// starter does when it makes the trees.
pub fn write_format(data: &Path) {
    std::fs::create_dir_all(data).unwrap();
    std::fs::write(format_path(data), format!("{FORMAT}\n")).unwrap();
}

/// Writes a server key to `path` as an operator does:
/// `head -c32 /dev/urandom > server.key`, readable by its owner alone.
pub fn write_key(path: &Path) {
    let mut key = [0; 32];
    taipe_wire::Random::fill(&taipe_wire::OsRandom, &mut key).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(&key).unwrap();
}

/// A collector's connection, past its handshake.
pub struct Collector {
    pub client: IngestClient,
    pub transport: Transport,
    pub stream: TcpStream,
}

impl Collector {
    /// Connects to `server` as the identity of [`WRITER_KEY`], retrying
    /// while it is not serving yet.
    pub async fn connect(server: &Server) -> Self {
        Self::connect_as(server, &WRITER_KEY).await
    }

    /// Connects to `server` as the identity of `key`, retrying while it is
    /// not serving yet.
    pub async fn connect_as(server: &Server, key: &[u8; 32]) -> Self {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Some(collector) = Self::try_connect(server, key).await {
                return collector;
            }
            assert!(
                SystemClock.now() < deadline,
                "the server never answered; it reported {:#?}",
                server.lines.lock().unwrap()
            );
            compio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Connects once. A hello the server does not answer, such as one an
    /// ACL server that started after it was made refuses, gets no reply at
    /// all, so a collector gives up on it after a while and sends a new one.
    pub async fn try_connect(server: &Server, key: &[u8; 32]) -> Option<Self> {
        Self::try_connect_pinning(server, key, &server.public()).await
    }

    /// Connects once as [`Self::try_connect`] does, pinning `pinned` as the
    /// server's key.
    pub async fn try_connect_pinning(
        server: &Server,
        key: &[u8; 32],
        pinned: &[u8; 32],
    ) -> Option<Self> {
        compio::time::timeout(HANDSHAKE_WAIT, Self::handshake(server, key, pinned))
            .await
            .ok()
            .flatten()
    }

    pub async fn handshake(server: &Server, key: &[u8; 32], pinned: &[u8; 32]) -> Option<Self> {
        let mut stream = TcpStream::connect(server.address("ingest")).await.ok()?;
        let (mut handshake, hello) = ClientHandshake::<ingest::Limits>::start(
            key,
            pinned,
            jiff::Timestamp::now(),
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap();
        let BufResult(written, _) = stream.write_all(hello).await;
        written.ok()?;
        let Established {
            transport,
            limits,
            keys: key,
            ..
        } = loop {
            let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
            if read.ok()? == 0 {
                return None;
            }
            handshake.push(&chunk);
            if let Some(finished) = handshake.finish().ok()? {
                break finished;
            }
        };
        Some(Self {
            client: IngestClient::new(limits, key),
            transport,
            stream,
        })
    }

    pub async fn event(&mut self) -> Option<Event> {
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
    pub async fn append(&mut self, head: log::Head, line: &str) -> log::Head {
        let append = log::Append::continuing(
            head,
            Harness::from("claude-code-cli"),
            vec![log::Line::Whole(line.to_owned().into())],
        );
        let id = self.client.append(b"/s.jsonl", &append).unwrap();
        match self.event().await {
            Some(Event::Append {
                id: answered,
                answer: Ok(Appended::Committed(head)),
            }) if answered == id => head,
            other => panic!("{other:?}"),
        }
    }

    pub async fn finish(mut self) {
        self.client.finish();
        assert_eq!(self.event().await, Some(Event::End(Reason::Done)));
    }
}

/// Connects as [`taipe::TcpDial`] does, but waits a second at most for each
/// handshake: a hello from an identity the query ACL server has not loaded
/// yet goes unanswered, and the next one is answered once it has.
pub struct Polling {
    pub dial: taipe::TcpDial,
    /// The id of the first topic its identity is allowed, which each
    /// command names.
    pub topic: String,
}

impl Polling {
    /// Returns a dial as `dial`, whose credential, as `identity issue`
    /// printed it, is at `credential`.
    pub fn new(dial: taipe::TcpDial, credential: &Path) -> Self {
        let issued: serde_json::Value =
            serde_json::from_slice(&std::fs::read(credential).unwrap()).unwrap();
        let topic = issued["identity"]["allowances"][0]["topic"]
            .as_str()
            .unwrap()
            .to_owned();
        Self { dial, topic }
    }
}

impl taipe::Dial for Polling {
    type Stream = std::net::TcpStream;

    fn dial(
        &mut self,
        deadline: Instant,
    ) -> Result<taipe_client::Connection<std::net::TcpStream>, taipe_client::ConnectError> {
        self.dial
            .dial(deadline.min(self.dial.clock().now() + HANDSHAKE_WAIT))
    }

    fn wait(&mut self, wait: std::time::Duration) {
        thread::sleep(wait.min(Duration::from_millis(100)));
    }

    fn server(&self) -> &str {
        self.dial.server()
    }

    fn clock(&self) -> &dyn taipe_core::clock::Clock {
        self.dial.clock()
    }

    fn random(&self) -> &dyn taipe_wire::Random {
        self.dial.random()
    }
}

/// Runs the query CLI with `args`, after `--topic` and the topic of
/// `dial`'s identity unless they start with `--topic`, and returns whether
/// it succeeded, with what it printed.
pub fn query_cli(dial: &mut Polling, args: &[&str]) -> (bool, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let mut all = Vec::new();
    if args.first() != Some(&"--topic") {
        all.extend(["--topic", dial.topic.as_str()]);
    }
    all.extend(args);
    let parsed = taipe::args::parse("taipe", &all).unwrap();
    let invocation = taipe::Invocation {
        program: "taipe".to_owned(),
        config: None,
        topic: parsed.topic,
    };
    let request = parsed
        .command
        .request(jiff::Timestamp::now(), &invocation)
        .unwrap();
    let code = taipe::execute(request, &invocation, dial, &mut out, &mut err);
    (
        code == std::process::ExitCode::SUCCESS,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

/// Returns a line of a Claude Code session `s-1`, a prompt saying `text`.
pub fn prompt(uuid: &str, ts: &str, text: &str) -> String {
    format!(
        r#"{{"type":"user","uuid":"{uuid}","sessionId":"s-1","timestamp":"{ts}","version":"2.1.285","message":{{"role":"user","content":"{text}"}}}}"#
    ) + "\n"
}

pub fn admin(dir: &Path) -> Command {
    let mut command = Command::new(BIN);
    command
        .arg("admin")
        .arg("--socket")
        .arg(dir.join("admin.sock"))
        .arg("--backup-socket")
        .arg(dir.join("backup.sock"));
    command
}

pub fn ran(command: &mut Command) -> Output {
    command.stdin(Stdio::null()).output().unwrap()
}

pub fn succeeded(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub fn wait_for(mut done: impl FnMut() -> bool, what: &str) {
    let deadline = SystemClock.now() + WITHIN;
    while !done() {
        assert!(SystemClock.now() < deadline, "no {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until a server listens on the Unix socket at `path`. The socket
/// file exists from the bind, before the listen, and a connection in
/// between is refused.
pub fn wait_listening(path: &Path) {
    wait_for(
        || std::os::unix::net::UnixStream::connect(path).is_ok(),
        "server listening on the socket",
    );
}

/// Returns every record of the file at `path`, read strictly.
pub fn records(path: &Path) -> Vec<Record> {
    let mut reader = Reader::new();
    reader.push(&std::fs::read(path).unwrap());
    let mut records = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        let FileEvent::Record(record) = event else {
            panic!("{event:?}");
        };
        records.push(*record);
    }
    reader.finish().unwrap();
    records
}

/// Returns a line of about `len` letters no compressor shortens much,
/// different for each `seed`.
pub fn noise(seed: u64, len: usize) -> String {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'a' + u8::try_from(state % 26).unwrap())
        })
        .collect()
}

/// Writes `records` at `path` as a file of `kind`, with a header and a
/// trailer of the writer's own in place of theirs.
pub fn rewritten(path: &Path, kind: Kind, records: &[Record]) {
    let mut writer = Writer::new(kind).unwrap();
    for record in records {
        if !matches!(
            record.body,
            Some(record::Body::Header(_) | record::Body::Trailer(_))
        ) {
            writer.push(record).unwrap();
        }
    }
    writer.finish().unwrap();
    let mut out = Vec::new();
    writer.drain_output(&mut out);
    std::fs::write(path, out).unwrap();
}
