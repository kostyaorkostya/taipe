#![allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "a test")]

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};
use taipe_bench::{Driver, Mode, Planned};
use taipe_client::testing::{self, Request};
use taipe_client::{Connection, Credential};
use taipe_core::clock::{Clock, Instant, SystemClock};
use taipe_core::log::{self, Harness, TopicId};
use taipe_core::search::{Counts, Interrupt, Order, Page, PlainSeal, Query, Search};
use taipe_sqlite::{SqliteIndexReader, index_path};
use taipe_wire::noise::{ClientHandshake, Established, ServerKey, Transport};
use taipe_wire::query::{Event, Failure, Reason};
use taipe_wire::{OsRandom, Random, ingest};
use tempfile::TempDir;
use zeroize::Zeroizing;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-bench");
const WITHIN: Duration = Duration::from_secs(20);
/// How long a client here waits for the reply to its hello: a hello from an
/// identity the ACL server has not loaded yet goes unanswered, and the next
/// one is answered once it has.
const HANDSHAKE_WAIT: Duration = Duration::from_secs(1);
const LINE_CEILING: u64 = 1 << 20;
/// The most a test reads of a process's output.
const MOST: u64 = 64 << 20;

fn server_bin() -> PathBuf {
    let bin = Path::new(BIN).with_file_name("taipe-server");
    assert!(
        bin.exists(),
        "{} is missing: `cargo test --workspace` builds it",
        bin.display()
    );
    bin
}

/// A server started from its binary, with what it reported so far.
struct Server {
    starter: Child,
    lines: Arc<Mutex<Vec<Value>>>,
    reader: Option<JoinHandle<()>>,
}

impl Server {
    /// Starts the server on `dir`, with a fresh key, reporting at the debug
    /// level, listening on free ports, configured with `extra` besides.
    fn start(dir: &Path, extra: &str) -> Self {
        fs::create_dir(dir.join("data")).unwrap();
        let mut key = [0; 32];
        OsRandom.fill(&mut key).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dir.join("server.key"))
            .unwrap()
            .write_all(&key)
            .unwrap();
        let config = dir.join("server.toml");
        fs::write(
            &config,
            format!(
                "data = \"{}\"\nkey = \"server.key\"\n\n[log]\nformat = \"json\"\n\
                 level = \"debug\"\n\n[listen]\ningest = \"127.0.0.1:0\"\n\
                 query = \"127.0.0.1:0\"\nadmin = \"{}\"\n\n[ingest.worker]\nrules = []\n\
                 sync = \"10ms\"\n{extra}",
                dir.join("data").display(),
                dir.join("admin.sock").display()
            ),
        )
        .unwrap();
        let mut starter = Command::new(server_bin())
            .args(["run", "--config"])
            .arg(&config)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = starter.stderr.take().unwrap();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let collected = Arc::clone(&lines);
        let reader = thread::spawn(move || {
            for line in BufReader::new(stderr.take(MOST)).lines() {
                let line = line.unwrap();
                let parsed = serde_json::from_str(&line)
                    .unwrap_or_else(|error| panic!("{error}: not JSON: {line}"));
                collected.lock().unwrap().push(parsed);
            }
        });
        Self {
            starter,
            lines,
            reader: Some(reader),
        }
    }

    /// Returns the reports whose message is `message`, once there are at
    /// least `count`.
    fn reported(&self, message: &str, count: usize) -> Vec<Value> {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            let found = reports(&self.lines.lock().unwrap(), message);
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

    /// Returns the address the server listens on for `service`, as the
    /// starter reports it as it starts.
    fn address(&self, service: &str) -> SocketAddr {
        let starting = self.reported("starting", 1);
        starting[0]["fields"][service]
            .as_str()
            .and_then(|at| at.parse().ok())
            .unwrap_or_else(|| panic!("no {service} address in {}", starting[0]))
    }

    /// Stops the server cleanly and returns everything it reported.
    fn stop(mut self) -> Vec<Value> {
        let starter = i32::try_from(self.starter.id()).unwrap();
        kill_process(Pid::from_raw(starter).unwrap(), Signal::TERM).unwrap();
        let deadline = SystemClock.now() + WITHIN;
        let status = loop {
            if let Some(status) = self.starter.try_wait().unwrap() {
                break status;
            }
            assert!(SystemClock.now() < deadline, "the starter did not stop");
            thread::sleep(Duration::from_millis(10));
        };
        assert!(status.success(), "{status}");
        self.reader.take().unwrap().join().unwrap();
        self.lines.lock().unwrap().clone()
    }
}

impl Drop for Server {
    /// Kills a starter a failed test left running; its processes follow it.
    fn drop(&mut self) {
        let _ = self.starter.kill();
        let _ = self.starter.wait();
    }
}

fn reports(lines: &[Value], message: &str) -> Vec<Value> {
    lines
        .iter()
        .filter(|line| line["fields"]["message"] == message)
        .cloned()
        .collect()
}

/// Runs `command` and returns its exit status, its standard output and its
/// standard error, reading at most [`MOST`] bytes of each for a minute.
fn ran(command: &mut Command) -> (ExitStatus, String, String) {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (send, receive) = mpsc::channel();
    let streams: [(usize, Box<dyn Read + Send>); 2] = [
        (0, Box::new(child.stdout.take().unwrap())),
        (1, Box::new(child.stderr.take().unwrap())),
    ];
    for (at, stream) in streams {
        let send = send.clone();
        thread::spawn(move || {
            let mut text = String::new();
            let _ = stream.take(MOST).read_to_string(&mut text);
            let _ = send.send((at, text));
        });
    }
    let deadline = SystemClock.now() + Duration::from_mins(1);
    let mut texts = [String::new(), String::new()];
    for _ in 0..2 {
        let Ok((at, text)) = receive.recv_timeout(deadline - SystemClock.now()) else {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{command:?} did not exit within a minute");
        };
        texts[at] = text;
    }
    let [out, err] = texts;
    (child.wait().unwrap(), out, err)
}

/// A collector's connection, past its handshake, with blocking I/O.
struct Ingest {
    client: ingest::IngestClient,
    transport: Transport,
    stream: TcpStream,
}

impl Ingest {
    /// Connects to `address` as the identity of `key`, pinning `pinned`,
    /// retrying while the hello goes unanswered.
    fn connect(address: SocketAddr, key: &[u8; 32], pinned: &[u8; 32]) -> Self {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Some(ingest) = Self::try_connect(address, key, pinned) {
                return ingest;
            }
            assert!(SystemClock.now() < deadline, "the server never answered");
        }
    }

    fn try_connect(address: SocketAddr, key: &[u8; 32], pinned: &[u8; 32]) -> Option<Self> {
        let mut stream = TcpStream::connect(address).ok()?;
        stream.set_read_timeout(Some(HANDSHAKE_WAIT)).unwrap();
        let (mut handshake, hello) = ClientHandshake::<ingest::Limits>::start(
            key,
            pinned,
            jiff::Timestamp::now(),
            Arc::new(OsRandom),
        )
        .unwrap();
        stream.write_all(&hello).ok()?;
        let mut chunk = vec![0; 1 << 16];
        let Established {
            transport,
            limits,
            keys,
            ..
        } = loop {
            let read = stream.read(&mut chunk).ok()?;
            if read == 0 {
                return None;
            }
            handshake.push(&chunk[..read]);
            if let Some(finished) = handshake.finish().ok()? {
                break finished;
            }
        };
        stream.set_read_timeout(Some(WITHIN)).unwrap();
        Some(Self {
            client: ingest::IngestClient::new(limits, keys),
            transport,
            stream,
        })
    }

    fn event(&mut self) -> ingest::Event {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        if !out.is_empty() {
            let mut frames = Vec::new();
            self.transport.seal(&out, &mut frames).unwrap();
            self.stream.write_all(&frames).unwrap();
        }
        let mut chunk = vec![0; 1 << 16];
        loop {
            let mut data = Vec::new();
            self.transport.open(&mut data).unwrap();
            self.client.push(&data);
            if let Some(event) = self.client.next_event().unwrap() {
                return event;
            }
            let read = self.stream.read(&mut chunk).unwrap();
            assert!(read > 0, "the server closed the connection");
            self.transport.push(&chunk[..read]);
        }
    }

    /// Appends `line` after `head` and returns the new head.
    fn append(&mut self, head: log::Head, line: &str) -> log::Head {
        let append = log::Append::continuing(
            head,
            Harness::from("claude-code-cli"),
            vec![log::Line::Whole(line.to_owned().into())],
        );
        let id = self.client.append(b"/s.jsonl", &append).unwrap();
        match self.event() {
            ingest::Event::Append {
                id: answered,
                answer: Ok(log::Appended::Committed(head)),
            } if answered == id => head,
            other => panic!("{other:?}"),
        }
    }

    fn finish(mut self) {
        self.client.finish();
        assert_eq!(self.event(), ingest::Event::End(ingest::Reason::Done));
    }
}

/// Returns a line of a Claude Code session, a prompt saying `text`.
fn prompt(uuid: &str, ts: &str, text: &str) -> String {
    format!(
        r#"{{"type":"user","uuid":"{uuid}","sessionId":"s-1","timestamp":"{ts}","version":"2.1.285","message":{{"role":"user","content":"{text}"}}}}"#
    ) + "\n"
}

const TEXTS: [&str; 5] = [
    "the first needle in a haystack",
    "another needle in the hay",
    "a needle again here",
    "something else entirely",
    "zigbuild says connection refused",
];

/// The query set the tests search, by id, as lines of its file.
fn query_set() -> Vec<Value> {
    let line = |id: usize, terms: &[&str], exclude: &[&str], order: Order, limit: u16| {
        json!({
            "id": id, "terms": terms, "exclude": exclude, "order": order.name(),
            "limit": limit, "tags": ["span"], "hits": 0, "candidates": 0,
        })
    };
    vec![
        line(1, &["needle"], &[], Order::Relevance, 20),
        line(2, &["needle"], &[], Order::Relevance, 2),
        line(3, &["absentword"], &[], Order::Relevance, 20),
        line(4, &["needle"], &["again"], Order::Newest, 20),
        line(5, &["zigbuild", "refused"], &[], Order::Oldest, 20),
    ]
}

/// The searches of [`query_set`], by id.
fn searches() -> HashMap<usize, Query> {
    query_set()
        .iter()
        .map(|line| {
            let strings = |field: &str| -> Vec<String> {
                line[field]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|term| term.as_str().unwrap().to_owned())
                    .collect()
            };
            let query = Query {
                terms: strings("terms"),
                exclude: strings("exclude"),
                order: line["order"].as_str().unwrap().parse().unwrap(),
                limit: u16::try_from(line["limit"].as_u64().unwrap()).unwrap(),
                ..Query::default()
            };
            (
                usize::try_from(line["id"].as_u64().unwrap()).unwrap(),
                query,
            )
        })
        .collect()
}

fn write_lines(path: &Path, lines: &[Value]) {
    let mut text = String::new();
    for line in lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    fs::write(path, text).unwrap();
}

fn planned(at: f64, query: usize, connection: Mode) -> Planned {
    Planned {
        at,
        query,
        connection,
    }
}

/// A server holding [`TEXTS`], indexed, with an identity allowed to search
/// them.
struct Serving {
    dir: TempDir,
    server: Server,
    address: SocketAddr,
    /// The searching identity's credential, as `identity issue` printed it.
    credential: PathBuf,
    topic: TopicId,
}

impl Serving {
    /// Starts a server configured with `extra` besides, appends [`TEXTS`]
    /// to a topic through its ingest listener, and returns once a search of
    /// the last of them finds it, with the connection that search was made
    /// on, still open.
    fn start(extra: &str) -> (Self, Connection<TcpStream>) {
        let dir = TempDir::new().unwrap();
        let server = Server::start(dir.path(), extra);
        let socket = dir.path().join("admin.sock");
        let deadline = SystemClock.now() + WITHIN;
        while std::os::unix::net::UnixStream::connect(&socket).is_err() {
            assert!(SystemClock.now() < deadline, "no admin server listening");
            thread::sleep(Duration::from_millis(10));
        }
        let admin = |args: &[&str]| -> String {
            let (status, out, err) = ran(Command::new(server_bin())
                .arg("admin")
                .arg("--socket")
                .arg(&socket)
                .args(args));
            assert!(status.success(), "{err}");
            out
        };
        admin(&["topic", "create", "work"]);
        let writer: Value =
            serde_json::from_str(&admin(&["identity", "issue", "laptop", "--write", "work"]))
                .unwrap();
        let issued = admin(&["identity", "issue", "agent", "--allow", "work=read,search"]);
        let credential = dir.path().join("agent.json");
        fs::write(&credential, &issued).unwrap();
        let issued: Value = serde_json::from_str(&issued).unwrap();
        let mut topic = TopicId([0; 16]);
        let hex = issued["identity"]["allowances"][0]["topic"]
            .as_str()
            .unwrap();
        hex::decode_to_slice(hex, &mut topic.0).unwrap();

        let key = |field: &str| {
            let mut key = [0; 32];
            hex::decode_to_slice(writer[field].as_str().unwrap(), &mut key).unwrap();
            key
        };
        let mut ingest = Ingest::connect(
            server.address("ingest"),
            &key("private_key"),
            &key("server_key"),
        );
        let mut head = log::Head::empty(0);
        for (at, text) in (1..).zip(TEXTS) {
            let line = prompt(
                &format!("u-{at}"),
                &format!("2026-11-09T10:0{at}:00Z"),
                text,
            );
            head = ingest.append(head, &line);
        }
        ingest.finish();
        let address = server.address("query");
        let serving = Self {
            dir,
            server,
            address,
            credential,
            topic,
        };
        let ready = serving.ready("zigbuild");
        (serving, ready)
    }

    /// Returns a connection as the searching identity, once its hello is
    /// answered and a search for `term` on it finds a hit.
    fn ready(&self, term: &str) -> Connection<TcpStream> {
        let credential = Credential::load(&self.credential).unwrap();
        let deadline = SystemClock.now() + WITHIN;
        let mut connection = loop {
            let clock: Rc<dyn Clock> = Rc::new(SystemClock);
            let connected = Connection::connect(
                &[self.address],
                &credential,
                SystemClock.now() + HANDSHAKE_WAIT,
                Arc::new(OsRandom),
                clock,
            );
            match connected {
                Ok(connection) => break connection,
                Err(error) => assert!(SystemClock.now() < deadline, "{error}"),
            }
        };
        let search = taipe_wire::query::SearchArgs {
            query: Query {
                terms: vec![term.to_owned()],
                ..Query::default()
            },
        };
        loop {
            connection
                .client()
                .search(Some(self.topic), &search)
                .unwrap();
            let event = connection.next_event(SystemClock.now() + WITHIN).unwrap();
            if let Some(Event::Search {
                answer: Ok(page), ..
            }) = &event
                && !page.hits.is_empty()
            {
                return connection;
            }
            assert!(
                SystemClock.now() < deadline,
                "never found {term}: {event:?}"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Returns the hits on the first page of a search for `query` made on
    /// the server's index directly.
    fn direct(&self, query: &Query) -> usize {
        let index = index_path(&self.dir.path().join("data"), self.topic);
        SqliteIndexReader::open(index, LINE_CEILING)
            .unwrap()
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap()
            .hits
            .len()
    }

    fn driver(&self, pool: usize, clock: Arc<dyn Clock + Send + Sync>) -> Driver {
        Driver {
            addresses: vec![self.address],
            credential: Credential::load(&self.credential).unwrap(),
            topic: self.topic,
            pool: NonZeroUsize::new(pool).unwrap(),
            clock,
            random: Arc::new(OsRandom),
        }
    }
}

/// Carries out `plan` with `driver` and returns its records in the order
/// they were written.
fn drive(driver: &Driver, plan: &[Planned], searches: &HashMap<usize, Query>) -> Vec<Value> {
    drive_watched(driver, plan, searches, |_| {})
}

/// Carries out `plan` as [`drive`] does, calling `wrote` with the number of
/// records written so far each time the driver writes one.
fn drive_watched(
    driver: &Driver,
    plan: &[Planned],
    searches: &HashMap<usize, Query>,
    wrote: impl FnMut(usize) + Send,
) -> Vec<Value> {
    let mut out = Watched {
        bytes: Vec::new(),
        lines: 0,
        wrote,
    };
    driver.drive(plan, searches, &mut out).unwrap();
    records(&out.bytes)
}

/// A writer that keeps what it is given, and calls `wrote` with the number
/// of lines it holds after each write that ends one.
struct Watched<F> {
    bytes: Vec<u8>,
    lines: usize,
    wrote: F,
}

impl<F: FnMut(usize)> Write for Watched<F> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        if bytes.ends_with(b"\n") {
            self.lines += 1;
            (self.wrote)(self.lines);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn records(bytes: &[u8]) -> Vec<Value> {
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.is_empty() || text.ends_with('\n'), "{text}");
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn seconds(record: &Value, field: &str) -> f64 {
    record[field]
        .as_f64()
        .unwrap_or_else(|| panic!("no {field} in {record}"))
}

/// Returns `records` in the order of their sending.
fn by_sent(mut records: Vec<Value>) -> Vec<Value> {
    records.sort_by(|a, b| seconds(a, "sent").total_cmp(&seconds(b, "sent")));
    records
}

#[test]
fn a_plan_yields_a_record_a_line_with_the_hits_a_direct_search_finds() {
    let (serving, _ready) = Serving::start("");
    let query_file = serving.dir.path().join("queries.jsonl");
    write_lines(&query_file, &query_set());
    let searches = searches();
    assert_eq!(serving.direct(&searches[&1]), 3);
    let mut plan = Vec::new();
    for (query, at) in (1..=5).zip([0.01, 0.02, 0.03, 0.04, 0.05]) {
        plan.push(planned(at, query, Mode::Fresh));
        plan.push(planned(0.1 + at, query, Mode::Pooled));
    }
    plan.sort_by(|a, b| a.at.total_cmp(&b.at));
    let plan_file = serving.dir.path().join("plan.jsonl");
    let lines: Vec<Value> = plan
        .iter()
        .map(|p| serde_json::to_value(p).unwrap())
        .collect();
    write_lines(&plan_file, &lines);
    let out = serving.dir.path().join("requests.jsonl");
    let (status, stdout, stderr) = ran(Command::new(BIN)
        .arg("drive")
        .args([&plan_file, &query_file, &out])
        .args(["--server", &serving.address.to_string()])
        .arg("--credential")
        .arg(&serving.credential)
        .args(["--topic", &hex::encode(serving.topic.0), "--pool", "2"]));
    assert!(status.success(), "{stderr}");
    assert_eq!((stdout.as_str(), stderr.as_str()), ("", ""));
    assert_eq!(
        fs::metadata(&out).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let mut records = records(&fs::read(&out).unwrap());
    assert_eq!(records.len(), plan.len());
    records.sort_by_key(|record| record["line"].as_u64().unwrap());
    let mut handshakes = 0;
    for ((record, planned), line) in records.iter().zip(&plan).zip(1..) {
        assert_eq!(record["line"], line, "{record}");
        assert!(
            (seconds(record, "at") - planned.at).abs() < 1e-9,
            "{record}"
        );
        assert_eq!(record["query"], json!(planned.query), "{record}");
        assert_eq!(record["connection"], json!(planned.connection), "{record}");
        assert_eq!(record["outcome"], "answered", "{record}");
        assert_eq!(record["error"], Value::Null, "{record}");
        assert_eq!(
            record["hits"],
            json!(serving.direct(&searches[&planned.query])),
            "{record}"
        );
        let (sent, answered) = (seconds(record, "sent"), seconds(record, "answered"));
        assert!(sent >= planned.at - 1e-6, "{record}");
        if let Some(connected) = record["connected"].as_f64() {
            assert!(sent <= connected && connected <= answered, "{record}");
            handshakes += usize::from(planned.connection == Mode::Pooled);
        } else {
            assert_eq!(planned.connection, Mode::Pooled, "{record}");
            assert!(sent <= answered, "{record}");
        }
    }
    assert!((1..=2).contains(&handshakes), "{records:#?}");
    serving.server.stop();
}

#[test]
fn a_request_sent_late_keeps_its_planned_time() {
    struct Ahead {
        read: AtomicBool,
    }

    impl Clock for Ahead {
        fn now(&self) -> Instant {
            if self.read.swap(true, Ordering::SeqCst) {
                SystemClock.now() + Duration::from_secs(5)
            } else {
                SystemClock.now()
            }
        }

        fn wall(&self) -> jiff::Timestamp {
            SystemClock.wall()
        }
    }

    let (serving, _ready) = Serving::start("");
    let driver = serving.driver(
        1,
        Arc::new(Ahead {
            read: AtomicBool::new(false),
        }),
    );
    let plan = [
        planned(0.0, 1, Mode::Fresh),
        planned(0.0, 5, Mode::Pooled),
        planned(1.0, 3, Mode::Fresh),
    ];
    let records = drive(&driver, &plan, &searches());
    assert_eq!(records.len(), 3, "{records:#?}");
    for (planned, line) in plan.iter().zip(1..) {
        let record = records
            .iter()
            .find(|record| record["line"] == line)
            .unwrap();
        assert_eq!(record["query"], json!(planned.query), "{record}");
        assert_eq!(record["at"], json!(planned.at), "{record}");
        assert_eq!(record["outcome"], "answered", "{record}");
        assert!(seconds(record, "sent") >= 5.0, "{record}");
    }
    serving.server.stop();
}

#[test]
fn a_pooled_request_waits_for_a_free_connection_and_reuses_it() {
    let (serving, _ready) = Serving::start("");
    let driver = serving.driver(1, Arc::new(SystemClock));
    let plan = [planned(0.0, 1, Mode::Pooled), planned(0.0, 4, Mode::Pooled)];
    let records = by_sent(drive(&driver, &plan, &searches()));
    assert_eq!(records.len(), 2, "{records:#?}");
    for ((record, query), line) in records.iter().zip([1, 4]).zip(1..) {
        assert_eq!(record["line"], line, "{record}");
        assert_eq!(record["query"], query, "{record}");
        assert_eq!(record["at"], 0.0, "{record}");
        assert_eq!(record["outcome"], "answered", "{record}");
    }
    assert!(records[0]["connected"].is_f64(), "{records:#?}");
    assert_eq!(records[1]["connected"], Value::Null, "{records:#?}");
    assert!(
        seconds(&records[1], "sent") >= seconds(&records[0], "answered"),
        "{records:#?}"
    );
    serving.server.stop();
}

#[test]
fn a_server_turning_away_a_connection_as_busy_is_recorded_and_not_asked_again() {
    let (serving, holder) = Serving::start("[query.front]\nmax_connections_per_identity = 1\n");
    let turned_away = "connection turned away";
    assert_eq!(
        reports(&serving.server.lines.lock().unwrap(), turned_away).len(),
        0
    );
    let driver = serving.driver(1, Arc::new(SystemClock));
    let plan = [planned(0.0, 1, Mode::Fresh), planned(0.0, 1, Mode::Pooled)];
    let records = drive(&driver, &plan, &searches());
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "turned_away", "{record}");
        assert!(record["connected"].is_f64(), "{record}");
        assert!(record["answered"].is_f64(), "{record}");
        assert_eq!(record["hits"], Value::Null, "{record}");
    }
    drop(holder);
    let reported = serving.server.stop();
    assert_eq!(reports(&reported, turned_away).len(), 2);
}

#[test]
fn pooled_requests_after_the_servers_idle_timeout_are_all_answered() {
    let (serving, _ready) = Serving::start("[query.front]\nidle_timeout = \"1s\"\n");
    let driver = serving.driver(2, Arc::new(SystemClock));
    let plan = [
        planned(0.0, 1, Mode::Pooled),
        planned(0.0, 4, Mode::Pooled),
        planned(3.0, 5, Mode::Pooled),
        planned(3.0, 2, Mode::Pooled),
    ];
    let searches = searches();
    let records = drive(&driver, &plan, &searches);
    assert_eq!(records.len(), plan.len(), "{records:#?}");
    for record in &records {
        let line = usize::try_from(record["line"].as_u64().unwrap()).unwrap();
        let planned = &plan[line - 1];
        assert_eq!(record["outcome"], "answered", "{record}");
        assert_eq!(
            record["hits"],
            json!(serving.direct(&searches[&planned.query])),
            "{record}"
        );
    }
    serving.server.stop();
}

/// Serves a query listener on `listener` while `drive` runs, each
/// connection on a thread of its own as `serve` does, and returns what
/// `drive` returned with how many connections were made.
fn while_serving<T>(
    listener: &TcpListener,
    serve: impl Fn(TcpStream) + Sync,
    drive: impl FnOnce() -> T,
) -> (T, usize) {
    listener.set_nonblocking(true).unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let accepting = scope.spawn(|| {
            let deadline = SystemClock.now() + WITHIN;
            let mut accepted = 0;
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        accepted += 1;
                        let serve = &serve;
                        scope.spawn(move || serve(stream));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if done.load(Ordering::SeqCst) {
                            return accepted;
                        }
                        assert!(SystemClock.now() < deadline, "the driver never ended");
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("{error}"),
                }
            }
        });
        let driven = drive();
        done.store(true, Ordering::SeqCst);
        (driven, accepting.join().unwrap())
    })
}

fn fake_key() -> ServerKey {
    ServerKey::new(Zeroizing::new([5; 32]))
}

fn fake_driver(address: SocketAddr, pool: usize, clock: Arc<dyn Clock + Send + Sync>) -> Driver {
    Driver {
        addresses: vec![address],
        credential: Credential {
            private_key: Zeroizing::new([7; 32]),
            server_key: *fake_key().public(),
        },
        topic: TopicId([1; 16]),
        pool: NonZeroUsize::new(pool).unwrap(),
        clock,
        random: Arc::new(OsRandom),
    }
}

/// A driver with no address, whose every connection fails at once.
fn addressless_driver() -> Driver {
    Driver {
        addresses: Vec::new(),
        ..fake_driver(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            1,
            Arc::new(SystemClock),
        )
    }
}

/// The searches of the fake listener's tests: the term says how it
/// answers.
fn fake_searches() -> HashMap<usize, Query> {
    (1..)
        .zip(["busy", "late", "denied", "found"])
        .map(|(id, term)| {
            let query = Query {
                terms: vec![term.to_owned()],
                ..Query::default()
            };
            (id, query)
        })
        .collect()
}

/// Answers each search of a connection as its term says, counting it in
/// `served` first.
fn answer_by_term(stream: TcpStream, served: &AtomicUsize) {
    testing::serve(stream, &fake_key(), |request, queries| {
        let Request::Search { search, reply, .. } = request else {
            panic!("not a search");
        };
        served.fetch_add(1, Ordering::SeqCst);
        let answer = match search.query.terms[0].as_str() {
            "busy" => Err(Failure::Busy { retry_after_ms: 1 }),
            "late" => Err(Failure::Deadline),
            "denied" => Err(Failure::Denied),
            _ => Ok(Page {
                hits: Vec::new(),
                next: None,
            }),
        };
        reply.search(queries, answer);
    });
}

#[test]
fn a_refused_request_is_recorded_with_its_reason_and_not_sent_again() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let served = AtomicUsize::new(0);
    let plan = [
        planned(0.0, 1, Mode::Fresh),
        planned(0.0, 2, Mode::Pooled),
        planned(0.0, 3, Mode::Pooled),
    ];
    let (records, connections) = while_serving(
        &listener,
        |stream| answer_by_term(stream, &served),
        || drive(&driver, &plan, &fake_searches()),
    );
    assert_eq!(connections, 2);
    assert_eq!(served.load(Ordering::SeqCst), 3);
    assert_eq!(records.len(), 3, "{records:#?}");
    for (query, outcome) in [(1, "busy"), (2, "deadline"), (3, "denied")] {
        let record = records
            .iter()
            .find(|record| record["query"] == query)
            .unwrap();
        assert_eq!(record["outcome"], outcome, "{record}");
        assert!(record["answered"].is_f64(), "{record}");
        assert_eq!(record["hits"], Value::Null, "{record}");
        assert_eq!(record["error"], Value::Null, "{record}");
    }
}

/// The system's clock moved ahead by the nanoseconds in `by`.
struct Shifted {
    by: AtomicU64,
}

impl Shifted {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            by: AtomicU64::new(0),
        })
    }

    fn shift(&self, by: Duration) {
        self.by
            .fetch_add(u64::try_from(by.as_nanos()).unwrap(), Ordering::SeqCst);
    }
}

impl Clock for Shifted {
    fn now(&self) -> Instant {
        SystemClock.now() + Duration::from_nanos(self.by.load(Ordering::SeqCst))
    }

    fn wall(&self) -> jiff::Timestamp {
        SystemClock.wall()
    }
}

#[test]
fn a_hello_the_server_never_answers_is_recorded_as_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let silent = |mut stream: TcpStream| {
        let mut chunk = [0; 4096];
        while stream.read(&mut chunk).is_ok_and(|read| read > 0) {}
    };
    let plan = [planned(0.0, 4, Mode::Fresh)];
    let (records, connections) = while_serving(&listener, silent, || {
        drive(&driver, &plan, &fake_searches())
    });
    assert_eq!(connections, 1);
    assert_eq!(records.len(), 1, "{records:#?}");
    let record = &records[0];
    assert_eq!(record["outcome"], "closed", "{record}");
    assert_eq!(record["connected"], Value::Null, "{record}");
    assert_eq!(
        record["error"], "the server did not answer the hello in time",
        "{record}"
    );
}

/// The listener moves the driver's clock a second ahead between reading
/// the hello and replying, well inside the driver's ten seconds for the
/// handshake, so that the handshake takes a second by that clock.
#[test]
fn connected_is_when_the_handshake_was_done() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let clock = Shifted::new();
    let driver = fake_driver(
        listener.local_addr().unwrap(),
        1,
        Arc::clone(&clock) as Arc<dyn Clock + Send + Sync>,
    );
    let slow = |mut stream: TcpStream| {
        let answer = testing::hello(&mut stream, &fake_key()).unwrap();
        clock.shift(Duration::from_secs(1));
        let mut front = testing::Server::accept(stream, answer);
        let Some(Request::Search { reply, .. }) = front.request() else {
            panic!("no search");
        };
        let page = Page {
            hits: Vec::new(),
            next: None,
        };
        reply.search(&mut front.queries, Ok(page));
        front.flush().unwrap();
        front.drain();
    };
    let plan = [planned(0.0, 4, Mode::Fresh), planned(0.0, 4, Mode::Pooled)];
    let (records, connections) =
        while_serving(&listener, slow, || drive(&driver, &plan, &fake_searches()));
    assert_eq!(connections, 2);
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "answered", "{record}");
        let (sent, connected, answered) = (
            seconds(record, "sent"),
            seconds(record, "connected"),
            seconds(record, "answered"),
        );
        assert!(connected - sent >= 1.0, "{record}");
        assert!(answered >= connected, "{record}");
    }
}

#[test]
fn a_connection_closed_in_the_handshake_is_its_own_outcome() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let plan = [planned(0.0, 4, Mode::Fresh), planned(0.0, 4, Mode::Pooled)];
    let (records, connections) =
        while_serving(&listener, drop, || drive(&driver, &plan, &fake_searches()));
    assert_eq!(connections, 2);
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "closed", "{record}");
        assert_eq!(record["connected"], Value::Null, "{record}");
        assert_eq!(record["answered"], Value::Null, "{record}");
        assert!(record["error"].is_string(), "{record}");
    }
}

#[test]
fn a_connection_the_server_ends_before_answering_is_recorded_as_ended() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let plan = [planned(0.0, 4, Mode::Fresh)];
    let shut_down = |mut stream: TcpStream| {
        let answer = testing::hello(&mut stream, &fake_key()).unwrap();
        let mut server = testing::Server::accept(stream, answer);
        server.queries.close(Reason::Shutdown);
        server.flush().unwrap();
        server.drain();
    };
    let (records, connections) = while_serving(&listener, shut_down, || {
        drive(&driver, &plan, &fake_searches())
    });
    assert_eq!(connections, 1);
    assert_eq!(records.len(), 1, "{records:#?}");
    let record = &records[0];
    assert_eq!(record["outcome"], "ended", "{record}");
    assert!(record["connected"].is_f64(), "{record}");
    assert!(record["answered"].is_f64(), "{record}");
    assert_eq!(
        record["error"], "the server ended the connection: shutting down",
        "{record}"
    );
}

#[test]
fn a_server_no_one_can_connect_to_fails_each_request() {
    let driver = addressless_driver();
    let plan = [planned(0.0, 4, Mode::Fresh), planned(0.0, 4, Mode::Pooled)];
    let records = drive(&driver, &plan, &fake_searches());
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "failed", "{record}");
        assert_eq!(record["answered"], Value::Null, "{record}");
        assert!(
            record["error"]
                .as_str()
                .is_some_and(|error| error.starts_with("cannot connect")),
            "{record}"
        );
    }
}

#[test]
fn a_connection_that_fails_after_its_search_was_sent_fails_the_request() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let served = AtomicUsize::new(0);
    let dropped = |mut stream: TcpStream| {
        let answer = testing::hello(&mut stream, &fake_key()).unwrap();
        let mut front = testing::Server::accept(stream, answer);
        let Some(Request::Search { .. }) = front.request() else {
            panic!("no search");
        };
        served.fetch_add(1, Ordering::SeqCst);
    };
    let plan = [
        planned(0.0, 4, Mode::Fresh),
        planned(0.0, 4, Mode::Pooled),
        planned(0.0, 4, Mode::Pooled),
    ];
    let (records, connections) = while_serving(&listener, dropped, || {
        drive(&driver, &plan, &fake_searches())
    });
    assert_eq!(connections, 3);
    assert_eq!(served.load(Ordering::SeqCst), 3);
    assert_eq!(records.len(), 3, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "failed", "{record}");
        assert!(record["connected"].is_f64(), "{record}");
        assert_eq!(record["answered"], Value::Null, "{record}");
        assert!(
            record["error"]
                .as_str()
                .is_some_and(|error| !error.is_empty()),
            "{record}"
        );
    }
}

/// The listener moves the driver's clock past its wait for the answer once
/// the search arrives, then sends a byte, less than a frame, to end the
/// driver's read.
#[test]
fn an_answer_that_does_not_arrive_in_time_fails_the_request() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let clock = Shifted::new();
    let driver = fake_driver(
        listener.local_addr().unwrap(),
        1,
        Arc::clone(&clock) as Arc<dyn Clock + Send + Sync>,
    );
    let late = |stream: TcpStream| {
        let answer = testing::hello(&mut &stream, &fake_key()).unwrap();
        let mut server = testing::Server::accept(&stream, answer);
        let Some(Request::Search { .. }) = server.request() else {
            panic!("no search");
        };
        clock.shift(Duration::from_secs(31));
        (&stream).write_all(&[0]).unwrap();
        server.drain();
    };
    let plan = [planned(0.0, 4, Mode::Fresh)];
    let (records, connections) =
        while_serving(&listener, late, || drive(&driver, &plan, &fake_searches()));
    assert_eq!(connections, 1);
    assert_eq!(records.len(), 1, "{records:#?}");
    let record = &records[0];
    assert_eq!(record["outcome"], "failed", "{record}");
    assert!(record["connected"].is_f64(), "{record}");
    assert_eq!(record["answered"], Value::Null, "{record}");
    assert_eq!(
        record["error"], "the server did not answer in time",
        "{record}"
    );
}

/// A writer whose writes, or else whose flushes, fail.
struct Failing {
    write: bool,
}

impl Write for Failing {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.write {
            Err(std::io::Error::other("cannot write"))
        } else {
            Ok(bytes.len())
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::other("cannot flush"))
    }
}

#[test]
fn driving_returns_the_error_of_writing_a_record() {
    let driver = addressless_driver();
    let plan = [planned(0.0, 4, Mode::Fresh)];
    for (write, said) in [(true, "cannot write"), (false, "cannot flush")] {
        let failed = driver
            .drive(&plan, &fake_searches(), Failing { write })
            .unwrap_err();
        assert_eq!(failed.to_string(), said);
    }
}

#[test]
fn a_query_set_or_plan_the_driver_cannot_use_fails_the_run_before_writing() {
    let dir = TempDir::new().unwrap();
    let driver = addressless_driver();
    let plan = dir.path().join("plan.jsonl");
    write_lines(
        &plan,
        &[json!({"at": 0.0, "query": 9, "connection": "fresh"})],
    );
    let set = dir.path().join("queries.jsonl");
    let out = dir.path().join("requests.jsonl");

    let failed = driver.run(&plan, &set, &out).unwrap_err();
    assert_eq!(failed.kind(), std::io::ErrorKind::NotFound, "{failed}");
    assert!(
        failed
            .to_string()
            .starts_with(&format!("{}: ", set.display())),
        "{failed}"
    );
    assert!(!out.exists());

    write_lines(&set, &query_set());
    let said = "plan line 1: the query set holds no query 9";
    let failed = driver.run(&plan, &set, &out).unwrap_err();
    assert_eq!(failed.kind(), std::io::ErrorKind::InvalidInput, "{failed}");
    assert_eq!(failed.to_string(), said);
    assert!(!out.exists());

    let mut written = Vec::new();
    let failed = driver
        .drive(&[planned(0.0, 9, Mode::Fresh)], &searches(), &mut written)
        .unwrap_err();
    assert_eq!(failed.to_string(), said);
    assert_eq!(written, b"");
}

#[test]
fn the_server_reads_the_drivers_end_of_each_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let ended = AtomicUsize::new(0);
    let serve = |mut stream: TcpStream| {
        let answer = testing::hello(&mut stream, &fake_key()).unwrap();
        let mut front = testing::Server::accept(stream, answer);
        while let Some(request) = front.request() {
            let Request::Search { reply, .. } = request else {
                panic!("not a search");
            };
            let page = Page {
                hits: Vec::new(),
                next: None,
            };
            reply.search(&mut front.queries, Ok(page));
        }
        if front.queries.is_finished() {
            ended.fetch_add(1, Ordering::SeqCst);
        }
    };
    let plan = [planned(0.0, 4, Mode::Fresh), planned(0.0, 4, Mode::Pooled)];
    let (records, connections) =
        while_serving(&listener, serve, || drive(&driver, &plan, &fake_searches()));
    assert_eq!(connections, 2);
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "answered", "{record}");
    }
    assert_eq!(ended.load(Ordering::SeqCst), 2);
}

/// Returns whether the client of `stream` has not closed it yet, reading
/// and discarding what it sent.
fn still_open(stream: &TcpStream) -> bool {
    stream.set_nonblocking(true).unwrap();
    let mut chunk = [0; 4096];
    loop {
        match (&*stream).read(&mut chunk) {
            Ok(0) => return false,
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return true,
            Err(error) => panic!("{error}"),
        }
    }
}

#[test]
fn a_fresh_requests_record_is_written_before_its_connection_ends() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let (written, recorded) = mpsc::channel();
    let recorded = Mutex::new(recorded);
    let open_when_recorded = Mutex::new(None);
    let serve = |stream: TcpStream| {
        let answer = testing::hello(&mut &stream, &fake_key()).unwrap();
        let mut server = testing::Server::accept(&stream, answer);
        let Some(Request::Search { reply, .. }) = server.request() else {
            panic!("no search");
        };
        let page = Page {
            hits: Vec::new(),
            next: None,
        };
        reply.search(&mut server.queries, Ok(page));
        server.flush().unwrap();
        recorded.lock().unwrap().recv_timeout(WITHIN).unwrap();
        *open_when_recorded.lock().unwrap() = Some(still_open(&stream));
    };
    let plan = [planned(0.0, 4, Mode::Fresh)];
    let (records, connections) = while_serving(&listener, serve, || {
        drive_watched(&driver, &plan, &fake_searches(), |_| {
            written.send(()).unwrap();
        })
    });
    assert_eq!(connections, 1);
    assert_eq!(records.len(), 1, "{records:#?}");
    assert_eq!(records[0]["outcome"], "answered", "{records:#?}");
    assert_eq!(*open_when_recorded.lock().unwrap(), Some(true));
}

/// Answers the first search of a connection with an empty page, counting
/// it in `served`, then ends the connection for `ending` and reads what the
/// client sends until it leaves.
fn answer_once_then_end(mut stream: TcpStream, served: &AtomicUsize, ending: Reason) {
    let answer = testing::hello(&mut stream, &fake_key()).unwrap();
    let mut front = testing::Server::accept(stream, answer);
    let Some(Request::Search { reply, .. }) = front.request() else {
        panic!("no search");
    };
    served.fetch_add(1, Ordering::SeqCst);
    let page = Page {
        hits: Vec::new(),
        next: None,
    };
    reply.search(&mut front.queries, Ok(page));
    front.queries.close(ending);
    front.flush().unwrap();
    front.drain();
}

#[test]
fn a_pooled_request_on_a_connection_ended_idle_or_shutting_down_goes_out_on_a_new_one() {
    for reason in [Reason::Idle, Reason::Shutdown] {
        for pool in [1, 3] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let driver = fake_driver(listener.local_addr().unwrap(), pool, Arc::new(SystemClock));
            let served = AtomicUsize::new(0);
            let plan = [0; 6].map(|_| planned(0.0, 4, Mode::Pooled));
            let (records, connections) = while_serving(
                &listener,
                |stream| answer_once_then_end(stream, &served, reason),
                || drive(&driver, &plan, &fake_searches()),
            );
            let context = format!("{reason:?}, pool {pool}: {records:#?}");
            assert_eq!(served.load(Ordering::SeqCst), plan.len(), "{context}");
            assert_eq!(connections, plan.len(), "{context}");
            assert_eq!(records.len(), plan.len(), "{context}");
            for record in &records {
                assert_eq!(record["outcome"], "answered", "{context}");
                assert!(record["connected"].is_f64(), "{context}");
            }
        }
    }
}

#[test]
fn a_pooled_request_on_a_connection_ended_as_expired_is_not_sent_again() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let driver = fake_driver(listener.local_addr().unwrap(), 1, Arc::new(SystemClock));
    let served = AtomicUsize::new(0);
    let plan = [planned(0.0, 4, Mode::Pooled), planned(0.0, 4, Mode::Pooled)];
    let (records, connections) = while_serving(
        &listener,
        |stream| answer_once_then_end(stream, &served, Reason::Expired),
        || drive(&driver, &plan, &fake_searches()),
    );
    assert_eq!(served.load(Ordering::SeqCst), 1);
    assert_eq!(connections, 1);
    let records = by_sent(records);
    assert_eq!(records.len(), 2, "{records:#?}");
    assert_eq!(records[0]["outcome"], "answered", "{records:#?}");
    assert_eq!(records[1]["outcome"], "ended", "{records:#?}");
    assert_eq!(
        records[1]["error"], "the server ended the connection: the connection lifetime ended",
        "{records:#?}"
    );
    assert_eq!(records[1]["connected"], Value::Null, "{records:#?}");
}

/// The connection the first request opens holds back its end until the
/// second request, on the connection that replaced it, is read; the
/// driver must not have closed the first by then.
#[test]
fn a_pooled_connection_near_the_end_of_its_lifetime_is_replaced_without_waiting_for_its_end() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let clock = Shifted::new();
    let driver = fake_driver(
        listener.local_addr().unwrap(),
        1,
        Arc::clone(&clock) as Arc<dyn Clock + Send + Sync>,
    );
    let lifetime = Duration::from_nanos(testing::LIFETIME);
    let past_lifetime = |written| {
        if written == 1 {
            clock.by.store(
                u64::try_from(lifetime.as_nanos()).unwrap(),
                Ordering::SeqCst,
            );
        }
    };
    let accepted = AtomicUsize::new(0);
    let (replaced, replacing) = mpsc::channel();
    let replacing = Mutex::new(replacing);
    let replaced = Mutex::new(replaced);
    let open_when_replaced = Mutex::new(None);
    let page = || Page {
        hits: Vec::new(),
        next: None,
    };
    let serve = |stream: TcpStream| {
        if accepted.fetch_add(1, Ordering::SeqCst) == 0 {
            let answer = testing::hello(&mut &stream, &fake_key()).unwrap();
            let mut server = testing::Server::accept(&stream, answer);
            let Some(Request::Search { reply, .. }) = server.request() else {
                panic!("no search");
            };
            reply.search(&mut server.queries, Ok(page()));
            server.flush().unwrap();
            replacing.lock().unwrap().recv_timeout(WITHIN).unwrap();
            *open_when_replaced.lock().unwrap() = Some(still_open(&stream));
        } else {
            testing::serve(stream, &fake_key(), |request, queries| {
                let Request::Search { reply, .. } = request else {
                    panic!("not a search");
                };
                replaced.lock().unwrap().send(()).unwrap();
                reply.search(queries, Ok(page()));
            });
        }
    };
    let plan = [planned(0.0, 4, Mode::Pooled), planned(1.0, 4, Mode::Pooled)];
    let (records, connections) = while_serving(&listener, serve, || {
        drive_watched(&driver, &plan, &fake_searches(), past_lifetime)
    });
    assert_eq!(connections, 2);
    assert_eq!(*open_when_replaced.lock().unwrap(), Some(true));
    let records = by_sent(records);
    assert_eq!(records.len(), 2, "{records:#?}");
    for record in &records {
        assert_eq!(record["outcome"], "answered", "{record}");
        assert_eq!(record["hits"], 0, "{record}");
        assert!(record["connected"].is_f64(), "{record}");
    }
}

/// Runs `taipe-bench drive` on `plan` with a credential and a server that
/// are never used, and returns its exit status and standard error.
fn refused(dir: &Path, plan: &[Value], out: &Path) -> (ExitStatus, String) {
    let credential = dir.join("agent.json");
    let key = hex::encode([7; 32]);
    fs::write(
        &credential,
        json!({"private_key": key, "server_key": key}).to_string(),
    )
    .unwrap();
    refused_as(
        dir,
        plan,
        out,
        ("127.0.0.1:9", &credential, &hex::encode([1; 16])),
    )
}

/// Runs `taipe-bench drive` on `plan` as [`refused`] does, with the given
/// `--server`, `--credential` and `--topic`.
fn refused_as(
    dir: &Path,
    plan: &[Value],
    out: &Path,
    (server, credential, topic): (&str, &Path, &str),
) -> (ExitStatus, String) {
    let set = dir.join("queries.jsonl");
    write_lines(&set, &query_set());
    let plan_file = dir.join("plan.jsonl");
    write_lines(&plan_file, plan);
    let (status, _, stderr) = ran(Command::new(BIN)
        .arg("drive")
        .args([&plan_file, &set, &out.to_owned()])
        .args(["--server", server])
        .arg("--credential")
        .arg(credential)
        .args(["--topic", topic]));
    (status, stderr)
}

#[test]
fn the_binary_refuses_a_plan_it_cannot_carry_out_and_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let out = dir.path().join("requests.jsonl");
    let good = json!({"at": 0.5, "query": 1, "connection": "fresh"});
    for (plan, said) in [
        (
            vec![
                good.clone(),
                json!({"at": 0.5, "query": 9, "connection": "pooled"}),
            ],
            "plan line 2: the query set holds no query 9",
        ),
        (
            vec![json!({"at": -1.0, "query": 1, "connection": "fresh"})],
            "plan line 1: at -1: ",
        ),
        (
            vec![json!({"at": 0.5, "query": 1, "connection": "shared"})],
            "plan.jsonl: line 1: unknown variant `shared`",
        ),
    ] {
        let (status, stderr) = refused(dir.path(), &plan, &out);
        assert_eq!(status.code(), Some(1), "{stderr}");
        assert!(stderr.contains(said), "{said}: {stderr}");
        assert!(!out.exists());
    }
    fs::write(&out, "kept").unwrap();
    let (status, stderr) = refused(dir.path(), &[good], &out);
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(stderr.starts_with(&out.display().to_string()), "{stderr}");
    assert_eq!(fs::read_to_string(&out).unwrap(), "kept");
}

/// A `--server` without a port fails as a name that does not resolve does,
/// without a lookup.
#[test]
fn the_binary_refuses_a_topic_credential_or_server_it_cannot_use() {
    let dir = TempDir::new().unwrap();
    let out = dir.path().join("requests.jsonl");
    let plan = [json!({"at": 0.5, "query": 1, "connection": "fresh"})];
    let credential = dir.path().join("agent.json");
    let key = hex::encode([7; 32]);
    fs::write(
        &credential,
        json!({"private_key": key, "server_key": key}).to_string(),
    )
    .unwrap();
    let missing = dir.path().join("missing.json");
    let topic = hex::encode([1; 16]);
    for (options, said) in [
        (
            ("127.0.0.1:9", credential.as_path(), "0123"),
            "--topic 0123: not 32 hex digits".to_owned(),
        ),
        (
            ("127.0.0.1:9", missing.as_path(), topic.as_str()),
            format!("cannot read the credential {}: ", missing.display()),
        ),
        (
            ("127.0.0.1", credential.as_path(), topic.as_str()),
            "127.0.0.1: invalid socket address".to_owned(),
        ),
    ] {
        let (status, stderr) = refused_as(dir.path(), &plan, &out, options);
        assert_eq!(status.code(), Some(1), "{stderr}");
        assert!(stderr.starts_with(&said), "{said}: {stderr}");
        assert!(!out.exists());
    }
}
