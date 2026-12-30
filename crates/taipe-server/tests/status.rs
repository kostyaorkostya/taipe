//! `taipe-server status` over data directories made by hand and over a
//! server started from the binary.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write as _};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;

use curve25519_dalek::MontgomeryPoint;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid};
use serde_json::{Value, json};
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_core::index::Timestamp;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{Indexer, Parsers, Step, Watch};
use taipe_core::log::conformance::{APPENDED, push_at};
use taipe_core::log::{Harness, IdentityId, ReadLimit, StreamId, TopicId};
use taipe_core::registry::{Change, PublicKey, RegistryWrite};
use taipe_metrics::table::TABLE;
use taipe_metrics::{BuildInfo, MemoryMetrics, MetricsPages, MetricsRead, ScrapeServer};
use taipe_sqlite::{SqliteLogs, SqliteReader, SqliteRegistry, create_index, index_path, log_path};
use tempfile::TempDir;

mod support;

use support::{BIN, Server, TOPIC, WITHIN, register, wait_for};

const ALPHA: TopicId = TopicId([1; 16]);
const BETA: TopicId = TopicId([2; 16]);
const GAMMA: TopicId = TopicId([3; 16]);
const CEILING: u64 = 1 << 20;

/// The most a test reads of what `status` prints, far past any it prints
/// here.
const MOST: u64 = 16 << 20;

/// `status` started from the binary, killed and reaped if dropped before it
/// ends.
struct Running {
    child: Child,
    stdout: mpsc::Receiver<Vec<u8>>,
    stderr: mpsc::Receiver<Vec<u8>>,
}

impl Running {
    /// Starts `status` on the configuration at `config`, scraping
    /// `metrics_socket` if given.
    fn start(config: &Path, metrics_socket: Option<&Path>) -> Self {
        let mut command = Command::new(BIN);
        command.args(["status", "--config"]).arg(config);
        if let Some(socket) = metrics_socket {
            command.arg("--metrics-socket").arg(socket);
        }
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = Self::read(child.stdout.take().unwrap());
        let stderr = Self::read(child.stderr.take().unwrap());
        Self {
            child,
            stdout,
            stderr,
        }
    }

    /// Reads all `pipe` gives, up to a byte past [`MOST`], in a thread.
    fn read(pipe: impl Read + Send + 'static) -> mpsc::Receiver<Vec<u8>> {
        let (done, read) = mpsc::channel();
        thread::spawn(move || {
            let mut bytes = Vec::new();
            pipe.take(MOST + 1).read_to_end(&mut bytes).unwrap();
            let _ = done.send(bytes);
        });
        read
    }

    fn pid(&self) -> Pid {
        Pid::from_raw(i32::try_from(self.child.id()).unwrap()).unwrap()
    }

    /// Waits until `status` closes its output and ends, failing past
    /// [`WITHIN`] or if it printed past [`MOST`] bytes.
    fn output(mut self) -> Output {
        let deadline = SystemClock.now() + WITHIN;
        let left = || deadline.saturating_duration_since(SystemClock.now());
        let stdout = self
            .stdout
            .recv_timeout(left())
            .expect("status ran past the deadline");
        let stderr = self
            .stderr
            .recv_timeout(left())
            .expect("status ran past the deadline");
        for printed in [&stdout, &stderr] {
            assert!(printed.len() as u64 <= MOST, "{}", printed.len());
        }
        let status = self.child.wait().unwrap();
        Output {
            status,
            stdout,
            stderr,
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Returns `status`'s exit code and the records it printed.
fn records(output: &Output) -> (i32, Vec<Value>) {
    let records = std::str::from_utf8(&output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    (output.status.code().unwrap(), records)
}

/// Runs `status` on the configuration in `dir`, and returns its exit code
/// and the records it printed.
fn status(dir: &Path) -> (i32, Vec<Value>) {
    records(&Running::start(&dir.join("server.toml"), None).output())
}

/// Returns the records of `kind`.
fn of(records: &[Value], kind: &str) -> Vec<Value> {
    records
        .iter()
        .filter(|record| record["kind"] == kind)
        .cloned()
        .collect()
}

/// Writes a configuration in `dir` whose data directory is `data` under
/// it, with no metrics socket.
fn configure(dir: &Path) {
    std::fs::write(
        dir.join("server.toml"),
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n\n[ingest.worker]\nrules = []\n",
            dir.join("data").display()
        ),
    )
    .unwrap();
}

/// Records in the control database under `data` the topics alpha and beta,
/// gamma deleted, and an identity writing each of alpha and beta and one
/// writing none.
fn registry(data: &Path) {
    let mut registry = SqliteRegistry::open(data).unwrap();
    let mut apply = |change| registry.apply(change, Timestamp(0)).unwrap();
    for (id, name) in [(ALPHA, "alpha"), (BETA, "beta"), (GAMMA, "gamma")] {
        apply(Change::CreateTopic {
            id,
            name: name.into(),
        });
    }
    apply(Change::DeleteTopic { id: GAMMA });
    for (byte, name, write_topic) in [
        (7, "alpha-writer", Some(ALPHA)),
        (8, "beta-writer", Some(BETA)),
        (9, "reader", None),
    ] {
        apply(Change::AddIdentity {
            id: IdentityId([byte; 16]),
            name: name.into(),
            key: PublicKey(MontgomeryPoint::mul_base_clamped([byte; 32]).to_bytes()),
            write_topic,
            allowances: BTreeMap::new(),
            list: write_topic.is_none(),
        });
    }
}

fn stream(identity: u8, path: &str) -> StreamId {
    StreamId::new(IdentityId([identity; 16]), path.to_owned())
}

/// Makes the log of `topic` under `data`, holding `lines` on each of
/// `streams`, appended at [`APPENDED`].
fn log(data: &Path, topic: TopicId, streams: &[StreamId], lines: &[&str]) {
    let streams: Vec<_> = streams
        .iter()
        .map(|stream| (stream.clone(), APPENDED))
        .collect();
    log_at(data, topic, &streams, lines);
}

/// Makes the log of `topic` under `data`, holding `lines` on each of
/// `streams`, appended at the time beside it.
fn log_at(data: &Path, topic: TopicId, streams: &[(StreamId, Timestamp)], lines: &[&str]) {
    let mut logs = SqliteLogs::new(data);
    let log = logs.create(topic).unwrap();
    for (stream, at) in streams {
        push_at(log, stream, "lines", lines, *at);
    }
}

/// [`APPENDED`] as `status` prints it.
const PRINTED: &str = "2023-11-14T22:13:20.000Z";

/// Returns the `stream` record status prints of `stream` in `topic`,
/// appended at `printed`.
fn stream_record(topic: TopicId, stream: &StreamId, printed: &str) -> Value {
    json!({
        "kind": "stream",
        "topic": hex::encode(topic.0),
        "identity": hex::encode(stream.identity.0),
        "path": std::str::from_utf8(&stream.path).unwrap(),
        "last_append": printed,
    })
}

/// Makes the index of `topic` under `data` and indexes its log, `entries`
/// at a time, `steps` times.
fn index(data: &Path, topic: TopicId, entries: usize, steps: usize) {
    let indexer = Indexer::new(
        Parsers::new(1, CEILING).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(entries),
    );
    let log = SqliteReader::open(log_path(data, topic)).unwrap();
    let mut index = create_index(data, topic, CEILING).unwrap();
    indexer.recover(&log, &mut index).unwrap();
    for _ in 0..steps {
        assert!(matches!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            Step::Indexed(_)
        ));
    }
}

/// Returns the `topic` record status prints of `topic` named `name`, live,
/// with `read` added.
fn topic(topic: TopicId, name: &str, read: &Value) -> Value {
    let mut record = json!({
        "kind": "topic",
        "id": hex::encode(topic.0),
        "name": name,
        "state": "live",
        "log_error": null,
        "index_error": null,
    });
    record
        .as_object_mut()
        .unwrap()
        .extend(read.as_object().unwrap().clone());
    record
}

fn identity(
    byte: u8,
    name: &str,
    write_topic: Option<TopicId>,
    streams: &Value,
    last_append: &Value,
) -> Value {
    json!({
        "kind": "identity",
        "id": hex::encode([byte; 16]),
        "name": name,
        "write_topic": write_topic.map(|topic| hex::encode(topic.0)),
        "streams": streams,
        "last_append": last_append,
    })
}

fn dir_allocated_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![dir.to_owned()];
    while let Some(next) = stack.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let entry = entry.unwrap();
            let ft = entry.file_type().unwrap();
            if ft.is_file() {
                total += fs::symlink_metadata(entry.path()).unwrap().blocks() * 512;
            } else if ft.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    total
}

fn topic_dir_bytes(data: &Path, topic: TopicId) -> (u64, u64) {
    (
        dir_allocated_bytes(log_path(data, topic).parent().unwrap()),
        dir_allocated_bytes(index_path(data, topic).parent().unwrap()),
    )
}

fn check_storage(records: &[Value], data: &Path, logs: u64, indexes: u64) -> Value {
    let storage = of(records, "storage").pop().unwrap();
    assert_eq!(
        storage["control_bytes"],
        dir_allocated_bytes(&data.join("control"))
    );
    assert_eq!(storage["logs_bytes"], logs);
    assert_eq!(storage["indexes_bytes"], indexes);
    assert_eq!(storage["tmp_bytes"], 0);
    let total = storage["filesystem_bytes"].as_u64().unwrap();
    let avail = storage["filesystem_available_bytes"].as_u64().unwrap();
    assert!(total > 0 && avail <= total);
    storage
}

fn missing_storage() -> Value {
    json!({
        "kind": "storage",
        "control_bytes": 0,
        "logs_bytes": 0,
        "indexes_bytes": 0,
        "tmp_bytes": 0,
        "filesystem_bytes": null,
        "filesystem_available_bytes": null,
    })
}

fn no_socket() -> Value {
    json!({
        "kind": "server",
        "processes": false,
        "reason": "no_socket",
        "error": null,
        "socket": null,
    })
}

#[test]
fn a_topic_behind_its_log_is_told_from_one_indexed_whole() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    let at = |ms| Timestamp(APPENDED.0 + ms);
    log_at(
        &data,
        ALPHA,
        &[(stream(7, "b"), at(250)), (stream(7, "a"), at(0))],
        &["1\n", "2\n"],
    );
    index(&data, ALPHA, 16, 1);
    log_at(
        &data,
        BETA,
        &[(stream(8, "x"), at(1_000)), (stream(7, "z"), at(2_500))],
        &["1\n", "2\n", "3\n"],
    );
    index(&data, BETA, 1, 1);
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    let (alpha_log_bytes, alpha_index_bytes) = topic_dir_bytes(&data, ALPHA);
    let (beta_log_bytes, beta_index_bytes) = topic_dir_bytes(&data, BETA);
    let storage = check_storage(
        &records,
        &data,
        alpha_log_bytes + beta_log_bytes,
        alpha_index_bytes + beta_index_bytes,
    );
    assert_eq!(
        records,
        [
            stream_record(ALPHA, &stream(7, "a"), PRINTED),
            stream_record(ALPHA, &stream(7, "b"), "2023-11-14T22:13:20.250Z"),
            topic(
                ALPHA,
                "alpha",
                &json!({
                    "log_end": 4,
                    "streams": 2,
                    "index_position": 4,
                    "entries_behind": 0,
                    "last_append": "2023-11-14T22:13:20.250Z",
                    "log_bytes": alpha_log_bytes,
                    "index_bytes": alpha_index_bytes,
                })
            ),
            stream_record(BETA, &stream(7, "z"), "2023-11-14T22:13:22.500Z"),
            stream_record(BETA, &stream(8, "x"), "2023-11-14T22:13:21.000Z"),
            topic(
                BETA,
                "beta",
                &json!({
                    "log_end": 6,
                    "streams": 2,
                    "index_position": 1,
                    "entries_behind": 5,
                    "last_append": "2023-11-14T22:13:22.500Z",
                    "log_bytes": beta_log_bytes,
                    "index_bytes": beta_index_bytes,
                })
            ),
            json!({
                "kind": "topic",
                "id": hex::encode(GAMMA.0),
                "name": "gamma",
                "state": "deleted",
                "log_end": null,
                "streams": null,
                "index_position": null,
                "entries_behind": null,
                "last_append": null,
                "log_bytes": null,
                "index_bytes": null,
                "log_error": null,
                "index_error": null,
            }),
            identity(
                7,
                "alpha-writer",
                Some(ALPHA),
                &json!(2),
                &json!("2023-11-14T22:13:20.250Z")
            ),
            identity(
                8,
                "beta-writer",
                Some(BETA),
                &json!(1),
                &json!("2023-11-14T22:13:21.000Z")
            ),
            identity(9, "reader", None, &Value::Null, &Value::Null),
            storage,
            no_socket(),
        ]
    );
}

#[test]
fn a_topic_with_no_index_yet_is_behind_by_its_whole_log() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n", "2\n"]);
    let index = create_index(&data, BETA, CEILING).unwrap();
    drop(index);
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    let alpha_log_bytes = dir_allocated_bytes(log_path(&data, ALPHA).parent().unwrap());
    let beta_index_bytes = dir_allocated_bytes(index_path(&data, BETA).parent().unwrap());
    let topics = of(&records, "topic");
    assert_eq!(
        topics[0],
        topic(
            ALPHA,
            "alpha",
            &json!({
                "log_end": 2,
                "streams": 1,
                "index_position": null,
                "entries_behind": 2,
                "last_append": PRINTED,
                "log_bytes": alpha_log_bytes,
                "index_bytes": null,
            })
        )
    );
    assert_eq!(
        topics[1],
        topic(
            BETA,
            "beta",
            &json!({
                "log_end": null,
                "streams": null,
                "index_position": 0,
                "entries_behind": null,
                "last_append": null,
                "log_bytes": null,
                "index_bytes": beta_index_bytes,
            })
        )
    );
    assert_eq!(
        of(&records, "identity")[1],
        identity(8, "beta-writer", Some(BETA), &Value::Null, &Value::Null)
    );
}

#[test]
fn a_topic_whose_database_is_broken_is_reported_and_the_others_still_are() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n"]);
    index(&data, ALPHA, 16, 1);
    let broken = log_path(&data, BETA);
    std::fs::create_dir_all(broken.parent().unwrap()).unwrap();
    std::fs::write(&broken, b"not a database, and longer than a header").unwrap();
    log(&data, GAMMA, &[stream(7, "c")], &["1\n"]);
    let broken = index_path(&data, GAMMA);
    std::fs::create_dir_all(broken.parent().unwrap()).unwrap();
    std::fs::write(&broken, b"not a database, and longer than a header").unwrap();
    let mut registry = SqliteRegistry::open(&data).unwrap();
    registry
        .apply(
            Change::CreateTopic {
                id: TopicId([4; 16]),
                name: "delta".into(),
            },
            Timestamp(0),
        )
        .unwrap();
    drop(registry);
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 1);
    let alpha_log_bytes = dir_allocated_bytes(log_path(&data, ALPHA).parent().unwrap());
    let alpha_index_bytes = dir_allocated_bytes(index_path(&data, ALPHA).parent().unwrap());
    let beta_log_bytes = dir_allocated_bytes(log_path(&data, BETA).parent().unwrap());
    let topics = of(&records, "topic");
    assert_eq!(topics.len(), 4);
    assert_eq!(
        topics[0],
        topic(
            ALPHA,
            "alpha",
            &json!({
                "log_end": 1,
                "streams": 1,
                "index_position": 1,
                "entries_behind": 0,
                "last_append": PRINTED,
                "log_bytes": alpha_log_bytes,
                "index_bytes": alpha_index_bytes,
            })
        )
    );
    assert_eq!(topics[1]["name"], "beta");
    assert!(topics[1]["log_error"].is_string(), "{}", topics[1]);
    assert_eq!(topics[1]["index_error"], Value::Null);
    assert_eq!(topics[1]["log_bytes"], beta_log_bytes);
    assert_eq!(topics[1]["index_bytes"], Value::Null);
    for field in [
        "log_end",
        "streams",
        "index_position",
        "entries_behind",
        "last_append",
    ] {
        assert_eq!(topics[1][field], Value::Null, "{field}");
    }
    assert_eq!(topics[2]["name"], "gamma");
    assert_eq!(topics[2]["state"], "deleted");
    assert_eq!(topics[2]["log_bytes"], Value::Null);
    assert_eq!(topics[2]["index_bytes"], Value::Null);
    assert_eq!(topics[2]["log_error"], Value::Null);
    assert_eq!(topics[2]["index_error"], Value::Null);
    assert_eq!(
        topics[3],
        topic(
            TopicId([4; 16]),
            "delta",
            &json!({
                "log_end": null,
                "streams": null,
                "index_position": null,
                "entries_behind": null,
                "last_append": null,
                "log_bytes": null,
                "index_bytes": null,
            })
        )
    );
    assert_eq!(
        of(&records, "identity")[1],
        identity(8, "beta-writer", Some(BETA), &Value::Null, &Value::Null)
    );
    assert_eq!(of(&records, "server"), [no_socket()]);
}

#[test]
fn every_stream_is_printed_past_a_batch_and_a_path_not_utf8_in_base64() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    let mut streams: Vec<StreamId> = (0..1_000).map(|n| stream(7, &format!("{n:04}"))).collect();
    streams.push(StreamId::new(IdentityId([7; 16]), vec![b'z', 0xff]));
    log(&data, ALPHA, &streams, &["1\n"]);
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    let printed = of(&records, "stream");
    assert_eq!(printed.len(), 1_001);
    assert_eq!(
        printed[..1_000],
        streams[..1_000]
            .iter()
            .map(|stream| stream_record(ALPHA, stream, PRINTED))
            .collect::<Vec<_>>()[..]
    );
    assert_eq!(
        printed[1_000],
        json!({
            "kind": "stream",
            "topic": hex::encode(ALPHA.0),
            "identity": hex::encode([7; 16]),
            "path_base64": "ev8=",
            "last_append": PRINTED,
        })
    );
    assert_eq!(records[1_001]["kind"], "topic");
    assert_eq!(records[1_001]["streams"], 1_001);
    assert_eq!(
        of(&records, "identity")[0],
        identity(
            7,
            "alpha-writer",
            Some(ALPHA),
            &json!(1_001),
            &json!(PRINTED)
        )
    );
}

/// Returns the streams of identity 7 at paths `0000` to `1000`, one more
/// than a batch of `status`.
fn past_a_batch() -> Vec<StreamId> {
    (0..=1_000).map(|n| stream(7, &format!("{n:04}"))).collect()
}

#[test]
fn a_log_failing_as_its_identities_are_read_prints_no_stream_and_nulls_its_fields() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n"]);
    let damaging = rusqlite::Connection::open(log_path(&data, ALPHA)).unwrap();
    damaging
        .execute_batch("PRAGMA foreign_keys = OFF; DELETE FROM heads;")
        .unwrap();
    configure(dir.path());

    let (code, records) = status(dir.path());
    drop(damaging);

    assert_eq!(code, 1);
    assert_eq!(of(&records, "stream"), Vec::<Value>::new());
    let alpha = &of(&records, "topic")[0];
    let error = alpha["log_error"].as_str().unwrap();
    assert!(error.contains("last_append"), "{error}");
    for field in ["log_end", "streams", "entries_behind", "last_append"] {
        assert_eq!(alpha[field], Value::Null, "{field}");
    }
    assert_eq!(
        of(&records, "identity")[0],
        identity(7, "alpha-writer", Some(ALPHA), &Value::Null, &Value::Null)
    );
}

#[test]
fn a_log_failing_between_batches_keeps_the_streams_printed_and_nulls_its_fields() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    let streams = past_a_batch();
    log(&data, ALPHA, &streams, &["1\n"]);
    let damaging = rusqlite::Connection::open(log_path(&data, ALPHA)).unwrap();
    damaging
        .execute_batch(
            "PRAGMA foreign_keys = OFF;
             DELETE FROM heads WHERE stream = (SELECT id FROM streams WHERE path = CAST('1000' AS BLOB));",
        )
        .unwrap();
    configure(dir.path());

    let (code, records) = status(dir.path());
    drop(damaging);

    assert_eq!(code, 1);
    assert_eq!(
        of(&records, "stream"),
        streams[..1_000]
            .iter()
            .map(|stream| stream_record(ALPHA, stream, PRINTED))
            .collect::<Vec<_>>()
    );
    let alpha = &of(&records, "topic")[0];
    assert!(alpha["log_error"].is_string(), "{alpha}");
    for field in ["log_end", "streams", "entries_behind", "last_append"] {
        assert_eq!(alpha[field], Value::Null, "{field}");
    }
    assert_eq!(
        of(&records, "identity")[0],
        identity(7, "alpha-writer", Some(ALPHA), &Value::Null, &Value::Null)
    );
}

#[test]
fn an_append_time_no_date_holds_is_printed_null() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log_at(
        &data,
        ALPHA,
        &[(stream(7, "a"), Timestamp(i64::MAX))],
        &["1\n"],
    );
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    assert_eq!(
        of(&records, "stream"),
        [json!({
            "kind": "stream",
            "topic": hex::encode(ALPHA.0),
            "identity": hex::encode([7; 16]),
            "path": "a",
            "last_append": null,
        })]
    );
    let alpha = &of(&records, "topic")[0];
    assert_eq!(alpha["streams"], 1);
    assert_eq!(alpha["last_append"], Value::Null);
    assert_eq!(
        of(&records, "identity")[0],
        identity(7, "alpha-writer", Some(ALPHA), &json!(1), &Value::Null)
    );
}

#[test]
fn an_output_closed_while_streams_are_printed_ends_status_with_its_error() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &past_a_batch(), &["1\n"]);
    configure(dir.path());
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);

    let output = Command::new(BIN)
        .args(["status", "--config"])
        .arg(dir.path().join("server.toml"))
        .stdout(writer)
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(said.contains("Broken pipe"), "{said}");
}

#[test]
fn a_broken_index_leaves_its_topic_without_a_lag() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n", "2\n"]);
    let broken = index_path(&data, ALPHA);
    std::fs::create_dir_all(broken.parent().unwrap()).unwrap();
    std::fs::write(&broken, b"not a database, and longer than a header").unwrap();
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 1);
    let alpha = &of(&records, "topic")[0];
    assert!(alpha["index_error"].is_string(), "{alpha}");
    assert_eq!(alpha["log_error"], Value::Null);
    assert_eq!(alpha["log_end"], 2);
    assert_eq!(alpha["streams"], 1);
    assert_eq!(alpha["index_position"], Value::Null);
    assert_eq!(alpha["entries_behind"], Value::Null);
}

#[test]
fn a_data_directory_without_a_control_database_holds_nothing() {
    let dir = TempDir::new().unwrap();
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    assert_eq!(records, [missing_storage(), no_socket()]);
}

#[test]
fn a_configuration_that_cannot_be_read_prints_nothing() {
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("server.toml"), "data = \"relative\"\n").unwrap();

    let (code, records) = status(dir.path());

    assert_eq!(code, 1);
    assert_eq!(records, Vec::<Value>::new());
}

#[test]
fn a_running_server_without_a_metrics_socket_is_read_without_its_processes() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "");
    server.reported("starting", 1);

    let (code, records) = status(dir.path());

    assert_eq!(code, 0);
    let topics = of(&records, "topic");
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0]["id"], hex::encode(TOPIC.0));
    assert_eq!(topics[0]["log_error"], Value::Null);
    assert_eq!(topics[0]["index_error"], Value::Null);
    assert_eq!(of(&records, "identity").len(), 1);
    assert_eq!(records.last().unwrap(), &no_socket());
    assert_eq!(of(&records, "process"), Vec::<Value>::new());
}

#[test]
fn a_server_is_read_with_its_processes_and_once_stopped_without() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    register(dir.path());
    log(&data, TOPIC, &[stream(7, "a")], &["1\n", "2\n"]);
    let server = Server::start_with_metrics(dir.path(), "");
    server.reported("starting", 1);
    let indexed = json!({
        "log_end": 2,
        "streams": 1,
        "index_position": 2,
        "entries_behind": 0,
        "last_append": PRINTED,
    });
    let mut running = Vec::new();
    wait_for(
        || {
            let (code, records) = status(dir.path());
            assert_eq!(code, 0);
            running = records;
            let got = &of(&running, "topic")[0];
            got["log_end"] == 2
                && got["streams"] == 1
                && got["index_position"] == 2
                && got["entries_behind"] == 0
                && got["last_append"] == PRINTED
                && got["log_bytes"].as_u64().is_some_and(|b| b > 0)
                && got["index_bytes"].as_u64().is_some_and(|b| b > 0)
        },
        "status of the topic indexed",
    );
    let storage = of(&running, "storage");
    assert_eq!(storage.len(), 1);
    assert!(storage[0]["filesystem_bytes"].as_u64().unwrap() > 0);
    assert!(storage[0]["logs_bytes"].as_u64().unwrap() > 0);
    assert!(storage[0]["indexes_bytes"].as_u64().unwrap() > 0);
    assert_eq!(
        of(&running, "server"),
        [json!({
            "kind": "server",
            "processes": true,
            "socket": dir.path().join("metrics.sock").display().to_string(),
        })]
    );
    let processes = of(&running, "process");
    assert_eq!(processes.len(), 14);
    for name in ["metrics", "indexer"] {
        let process = processes
            .iter()
            .find(|process| process["name"] == name)
            .unwrap();
        assert_eq!(process["running"], true, "{process}");
        assert!(process["starts"].as_u64().unwrap() >= 1, "{process}");
        assert!(process["last_start"].is_string(), "{process}");
    }
    wait_for(
        || {
            let (_, records) = status(dir.path());
            let processes = of(&records, "process");
            processes.len() == 14
                && processes
                    .iter()
                    .all(|process| process["not_serving"] == false)
        },
        "status of every process serving",
    );

    kill_process(
        Pid::from_raw(i32::try_from(server.starter.id()).unwrap()).unwrap(),
        Signal::TERM,
    )
    .unwrap();
    assert!(server.wait().success());
    let (code, stopped) = status(dir.path());

    assert_eq!(code, 0);
    let stopped_log_bytes = dir_allocated_bytes(log_path(&data, TOPIC).parent().unwrap());
    let stopped_index_bytes = dir_allocated_bytes(index_path(&data, TOPIC).parent().unwrap());
    let mut expected = indexed.clone();
    expected["log_bytes"] = json!(stopped_log_bytes);
    expected["index_bytes"] = json!(stopped_index_bytes);
    assert_eq!(of(&stopped, "topic"), [topic(TOPIC, "topic", &expected)]);
    let server = &of(&stopped, "server")[0];
    assert_eq!(server["processes"], false);
    assert_eq!(server["reason"], "unreachable");
    assert_eq!(
        server["socket"],
        dir.path().join("metrics.sock").display().to_string()
    );
    assert_eq!(of(&stopped, "process"), Vec::<Value>::new());
}

#[test]
fn the_indexers_record_counts_the_entries_it_indexed_whose_harness_has_no_parser() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    register(dir.path());
    {
        let mut logs = SqliteLogs::new(&data);
        let log = logs.create(TOPIC).unwrap();
        push_at(log, &stream(7, "a"), "lines", &["1\n", "2\n"], APPENDED);
        let prompt = support::prompt("u-1", "2026-01-01T00:00:00Z", "needle");
        push_at(
            log,
            &stream(7, "claude/p/s.jsonl"),
            taipe_parsers::CLAUDE_CODE,
            &[prompt.as_str()],
            APPENDED,
        );
    }
    let server = Server::start_with_metrics(dir.path(), "");
    server.reported("starting", 1);
    let indexer = |records: &[Value]| {
        of(records, "process")
            .into_iter()
            .find(|process| process["name"] == "indexer")
    };
    let mut printed = Vec::new();
    wait_for(
        || {
            let (code, records) = status(dir.path());
            assert_eq!(code, 0);
            printed = records;
            of(&printed, "topic")[0]["index_position"] == 3
                && indexer(&printed).is_some_and(|process| process["unrecognised_entries"] == 2)
        },
        "status of the topic indexed and its entries counted",
    );
    let processes = of(&printed, "process");
    assert_eq!(
        processes
            .iter()
            .filter(|process| process.get("unrecognised_entries").is_some())
            .count(),
        1,
        "the indexer's record alone"
    );
}

#[test]
fn a_configuration_missing_or_not_toml_prints_nothing_and_says_why() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("missing.toml");
    let not_toml = dir.path().join("server.toml");
    fs::write(&not_toml, "data =\n").unwrap();
    let absent = io::Error::from_raw_os_error(Errno::NOENT.raw_os_error()).to_string();

    for (config, error) in [(&missing, absent.as_str()), (&not_toml, "TOML parse error")] {
        let output = Running::start(config, None).output();

        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, b"");
        let said = String::from_utf8(output.stderr).unwrap();
        let prefix = format!("taipe-server status: {}: ", config.display());
        assert!(said.starts_with(&prefix), "{said}");
        assert!(said.contains(error), "{said}");
    }
}

#[test]
fn status_refuses_a_socket_path_in_the_data_directory_as_the_starter_does() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    let config = dir.path().join("server.toml");
    let socket = data.join("metrics.sock");
    fs::write(
        &config,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n\n[listen]\nmetrics = \"{}\"\n\n\
             [ingest.worker]\nrules = []\n",
            data.display(),
            socket.display()
        ),
    )
    .unwrap();

    let output = Running::start(&config, None).output();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(
        said.starts_with(&format!(
            "taipe-server status: {}: listen.metrics must be a path outside data",
            config.display()
        )),
        "{said}"
    );
    assert!(said.contains(&socket.display().to_string()), "{said}");
}

#[test]
fn status_reads_the_rules_file_the_configuration_names_as_the_starter_does() {
    let dir = TempDir::new().unwrap();
    registry(&dir.path().join("data"));
    std::fs::write(
        dir.path().join("server.toml"),
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n\n[ingest.worker]\nrules_file = \"rules.toml\"\n",
            dir.path().join("data").display()
        ),
    )
    .unwrap();
    let rules = dir.path().join("rules.toml");
    fs::write(
        &rules,
        "[[rules]]\nid = \"file-token\"\nregex = \"FILE[A-Z]{8,32}\"\n",
    )
    .unwrap();

    let (code, records) = status(dir.path());
    assert_eq!(code, 0);
    assert_eq!(of(&records, "topic").len(), 3);

    fs::remove_file(&rules).unwrap();
    let output = Running::start(&dir.path().join("server.toml"), None).output();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(
        said.starts_with(&format!(
            "taipe-server status: cannot read {}: ",
            rules.display()
        )),
        "{said}"
    );
}

/// The fields of a `topic` record read from its databases.
const READ_FIELDS: [&str; 5] = [
    "log_end",
    "streams",
    "index_position",
    "entries_behind",
    "last_append",
];

/// Directories whose search permission is taken away until this is
/// dropped.
struct Unsearchable(Vec<PathBuf>);

impl Unsearchable {
    fn new(dirs: Vec<PathBuf>) -> Self {
        for dir in &dirs {
            fs::set_permissions(dir, fs::Permissions::from_mode(0o000)).unwrap();
        }
        Self(dirs)
    }
}

impl Drop for Unsearchable {
    fn drop(&mut self) {
        for dir in &self.0 {
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
        }
    }
}

#[test]
fn a_topic_whose_databases_cannot_be_reached_is_reported_and_read_no_further() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n"]);
    index(&data, ALPHA, 16, 1);
    configure(dir.path());
    let unreachable = [log_path(&data, ALPHA), index_path(&data, ALPHA)];
    let privileged = rustix::process::geteuid().is_root();

    let (code, records) = {
        let _unsearchable = Unsearchable::new(
            unreachable
                .iter()
                .map(|path| path.parent().unwrap().to_owned())
                .collect(),
        );
        status(dir.path())
    };

    let alpha = &of(&records, "topic")[0];
    if privileged {
        assert_eq!(code, 0);
        assert_eq!(alpha["log_error"], Value::Null);
        assert_eq!(alpha["index_error"], Value::Null);
        assert_eq!(alpha["log_end"], 1);
        assert_eq!(alpha["index_position"], 1);
        return;
    }
    assert_eq!(code, 1);
    assert_eq!(of(&records, "stream"), Vec::<Value>::new());
    let denied = io::Error::from_raw_os_error(Errno::ACCESS.raw_os_error());
    assert_eq!(
        alpha["log_error"],
        format!("{}: {denied}", unreachable[0].display())
    );
    assert_eq!(
        alpha["index_error"],
        format!("{}: {denied}", unreachable[1].display())
    );
    for field in READ_FIELDS {
        assert_eq!(alpha[field], Value::Null, "{field}");
    }
    assert_eq!(alpha["log_bytes"], Value::Null);
    assert_eq!(alpha["index_bytes"], Value::Null);
    assert_eq!(of(&records, "topic")[1]["log_error"], Value::Null);
}

/// Opens the database at `path` and runs `sql` on it, returning the
/// connection, which keeps the change in its write-ahead log while open.
fn damaged(path: &Path, sql: &str) -> rusqlite::Connection {
    let damaging = rusqlite::Connection::open(path).unwrap();
    damaging.execute_batch(sql).unwrap();
    damaging
}

#[test]
fn an_index_whose_position_cannot_be_read_leaves_its_topic_without_a_lag() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n", "2\n"]);
    index(&data, ALPHA, 16, 1);
    let damaging = damaged(
        &index_path(&data, ALPHA),
        "UPDATE checkpoints SET topic_chain = x'00'",
    );
    configure(dir.path());

    let (code, records) = status(dir.path());
    drop(damaging);

    assert_eq!(code, 1);
    let alpha = &of(&records, "topic")[0];
    let error = alpha["index_error"].as_str().unwrap();
    assert!(
        error.contains("32 byte value out of 1 byte blob"),
        "{error}"
    );
    assert_eq!(alpha["log_error"], Value::Null);
    assert_eq!(alpha["log_end"], 2);
    assert_eq!(alpha["index_position"], Value::Null);
    assert_eq!(alpha["entries_behind"], Value::Null);
}

#[test]
fn an_index_of_another_topic_is_reported_in_its_topics_record() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n"]);
    index(&data, ALPHA, 16, 1);
    log(&data, BETA, &[stream(8, "b")], &["1\n"]);
    fs::create_dir_all(index_path(&data, BETA).parent().unwrap().parent().unwrap()).unwrap();
    fs::rename(
        index_path(&data, ALPHA).parent().unwrap(),
        index_path(&data, BETA).parent().unwrap(),
    )
    .unwrap();
    configure(dir.path());

    let (code, records) = status(dir.path());

    assert_eq!(code, 1);
    let topics = of(&records, "topic");
    assert_eq!(topics[0]["index_error"], Value::Null);
    assert_eq!(topics[0]["index_position"], Value::Null);
    assert_eq!(
        topics[1]["index_error"],
        "the index belongs to another topic"
    );
    assert_eq!(topics[1]["index_position"], Value::Null);
    assert_eq!(topics[1]["entries_behind"], Value::Null);
    assert_eq!(topics[1]["log_end"], 1);
}

#[test]
fn a_log_whose_end_cannot_be_read_nulls_its_fields() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    registry(&data);
    log(&data, ALPHA, &[stream(7, "a")], &["1\n"]);
    let damaging = damaged(
        &log_path(&data, ALPHA),
        "UPDATE entries SET topic_chain = x'00'",
    );
    configure(dir.path());

    let (code, records) = status(dir.path());
    drop(damaging);

    assert_eq!(code, 1);
    assert_eq!(of(&records, "stream"), Vec::<Value>::new());
    let alpha = &of(&records, "topic")[0];
    let error = alpha["log_error"].as_str().unwrap();
    assert!(
        error.contains("32 byte value out of 1 byte blob"),
        "{error}"
    );
    for field in READ_FIELDS {
        assert_eq!(alpha[field], Value::Null, "{field}");
    }
    assert_eq!(
        of(&records, "identity")[0],
        identity(7, "alpha-writer", Some(ALPHA), &Value::Null, &Value::Null)
    );
}

#[test]
fn a_metrics_socket_path_too_long_for_an_address_is_unreachable() {
    let dir = TempDir::new().unwrap();
    configure(dir.path());
    let socket = dir.path().join("s".repeat(200));

    let (code, records) =
        records(&Running::start(&dir.path().join("server.toml"), Some(&socket)).output());

    assert_eq!(code, 0);
    assert_eq!(
        records,
        [
            missing_storage(),
            json!({
                "kind": "server",
                "processes": false,
                "reason": "unreachable",
                "error": io::Error::from_raw_os_error(Errno::NAMETOOLONG.raw_os_error()).to_string(),
                "socket": socket.display().to_string(),
            })
        ]
    );
}

#[test]
fn storage_record_measures_custom_temp_and_reports_null_on_unreadable_tree() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    let custom_tmp = dir.path().join("custom-tmp");
    fs::create_dir_all(&custom_tmp).unwrap();
    fs::write(custom_tmp.join("spill.tmp"), vec![b't'; 8192]).unwrap();
    registry(&data);
    fs::create_dir_all(data.join("logs")).unwrap();
    fs::create_dir_all(data.join("indexes")).unwrap();
    fs::write(
        dir.path().join("server.toml"),
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n[temp]\npath = \"{}\"\n\
             [ingest.worker]\nrules = []\n",
            data.display(),
            custom_tmp.display()
        ),
    )
    .unwrap();

    let expected_tmp = dir_allocated_bytes(&custom_tmp);
    let (code, records) = status(dir.path());
    assert_eq!(code, 0);
    let kinds: Vec<&str> = records
        .iter()
        .map(|r| r["kind"].as_str().unwrap())
        .collect();
    let last_identity = kinds.iter().rposition(|&k| k == "identity").unwrap();
    let storage_pos = kinds.iter().position(|&k| k == "storage").unwrap();
    let server_pos = kinds.iter().position(|&k| k == "server").unwrap();
    assert_eq!(storage_pos, last_identity + 1);
    assert_eq!(server_pos, storage_pos + 1);
    assert_eq!(records[storage_pos]["tmp_bytes"], expected_tmp);
    assert!(records[storage_pos]["filesystem_bytes"].as_u64().unwrap() > 0);

    let privileged = rustix::process::geteuid().is_root();
    if !privileged {
        let _unreadable = Unsearchable::new(vec![custom_tmp.clone()]);
        let (code, records) = status(dir.path());
        assert_eq!(code, 0);
        let storage = &of(&records, "storage")[0];
        assert_eq!(storage["tmp_bytes"], Value::Null);
        assert_eq!(storage["logs_bytes"], 0);
        assert_eq!(storage["indexes_bytes"], 0);
    }
}

/// Waits until `fd` is ready to read, failing past [`WITHIN`].
fn readable(fd: impl std::os::fd::AsFd) {
    let mut polled = [PollFd::new(&fd, PollFlags::IN)];
    let ready = poll(&mut polled, Some(&Timespec::try_from(WITHIN).unwrap())).unwrap();
    assert_eq!(ready, 1, "nothing to read within {WITHIN:?}");
}

/// Returns the number of the one socket `pid` holds open.
fn socket_of(pid: Pid) -> String {
    let mut sockets = fs::read_dir(format!("/proc/{}/fd", pid.as_raw_nonzero()))
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| {
            fs::read_link(entry.path())
                .unwrap()
                .to_string_lossy()
                .starts_with("socket:")
        })
        .map(|entry| entry.file_name().into_string().unwrap());
    let socket = sockets.next().expect("no socket open");
    assert_eq!(sockets.next(), None);
    socket
}

/// Returns whether `pid` sleeps in a system call on the descriptor `fd`.
fn sleeps_on(pid: Pid, fd: &str) -> bool {
    let pid = pid.as_raw_nonzero();
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let syscall = fs::read_to_string(format!("/proc/{pid}/syscall")).unwrap();
    let fd = format!("{:#x}", fd.parse::<u32>().unwrap());
    stat.rsplit_once(") ").unwrap().1.starts_with('S')
        && syscall.split(' ').nth(1) == Some(fd.as_str())
}

#[test]
fn a_read_of_the_answer_interrupted_by_a_stop_goes_on_once_continued() {
    let dir = TempDir::new().unwrap();
    configure(dir.path());
    let socket = dir.path().join("metrics.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let running = Running::start(&dir.path().join("server.toml"), Some(&socket));

    readable(&listener);
    let (mut stream, _) = listener.accept().unwrap();
    stream.set_read_timeout(Some(WITHIN)).unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut chunk = [0; 4096];
        let read = stream.read(&mut chunk).unwrap();
        assert!(read > 0 && request.len() + read <= 4096, "{request:?}");
        request.extend_from_slice(&chunk[..read]);
    }
    let pid = running.pid();
    let fd = socket_of(pid);
    let deadline = SystemClock.now() + WITHIN;
    while !sleeps_on(pid, &fd) {
        assert!(
            SystemClock.now() < deadline,
            "status never waited on its read"
        );
        thread::yield_now();
    }
    kill_process(pid, Signal::STOP).unwrap();
    let stopped = waitid(
        WaitId::Pid(pid),
        WaitIdOptions::STOPPED | WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
    )
    .unwrap()
    .unwrap();
    assert!(stopped.stopped());
    kill_process(pid, Signal::CONT).unwrap();
    let page = MemoryMetrics::new();
    let pages: [(&str, &dyn MetricsRead); 2] = [("starter", &page), ("indexer", &page)];
    let build = BuildInfo {
        sha256: [0; 32],
        version: "v1",
        label: "",
    };
    let view = MetricsPages {
        build: &build,
        table: &TABLE,
        pages: &pages,
        topics: None,
    };
    let mut server = ScrapeServer::new();
    server.push(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n");
    loop {
        let chunk = server.poll_output(&view);
        if chunk.is_empty() {
            break;
        }
        let _ = stream.write_all(chunk);
        let n = chunk.len();
        server.consume_output(n);
    }
    drop(stream);

    let (code, records) = records(&running.output());

    assert_eq!(code, 0);
    assert_eq!(
        of(&records, "server"),
        [json!({
            "kind": "server",
            "processes": true,
            "socket": socket.display().to_string(),
        })]
    );
    assert_eq!(of(&records, "process").len(), 14);
}
