use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use rustix::process::{Pid, Signal, kill_process};
use taipe_client::Credential;
use taipe_collector::{
    FilePatterns, Ingestion, RootConfig, RootName, Roots, Server as Upload, Upload as _,
    UploadError,
};
use taipe_core::log::{self, Kept, LogRead, Lsn, ReadLimit};
use taipe_sqlite::{SqliteReader, log_path};
use tempfile::TempDir;
use zeroize::Zeroizing;

mod support;

use support::{BIN, Server, TOPIC, WITHIN, WRITER_KEY, register};

fn served(dir: &Path) -> (Server, Credential) {
    fs::create_dir(dir.join("data")).unwrap();
    register(dir);
    let server = Server::start(dir, "");
    let credential = Credential {
        private_key: Zeroizing::new(WRITER_KEY),
        server_key: server.public(),
    };
    (server, credential)
}

async fn connect(server: &Server, credential: Credential) -> Upload {
    Upload::connect(
        taipe_client::Reach::Tcp(vec![server.address("ingest")]),
        credential,
        std::sync::Arc::new(taipe_wire::OsRandom),
        Box::new(taipe_core::clock::SystemClock),
    )
    .await
    .expect("a TCP dial is not refused")
}

fn stored(dir: &Path) -> Vec<(String, u32, String)> {
    SqliteReader::open(log_path(&dir.join("data"), TOPIC))
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
        .into_iter()
        .map(|entry| {
            assert_eq!(entry.harness, log::Harness::from("claude-code-cli"));
            let Kept::Whole(bytes) = entry.kept else {
                panic!("a stub")
            };
            (
                String::from_utf8(entry.stream.path.to_vec()).unwrap(),
                entry.generation,
                String::from_utf8(bytes.to_vec()).unwrap(),
            )
        })
        .collect()
}

async fn collect(server: &Server, credential: Credential, tree: &Path, long: Duration) {
    let mut upload = connect(server, credential).await;
    let roots = Roots::open(
        &[RootConfig {
            name: RootName::try_from("claude".to_owned()).unwrap(),
            path: tree.to_owned(),
            harness: log::Harness::from("claude-code-cli"),
            files: FilePatterns::new(
                &["**/*.jsonl"],
                &["**/subagents/*.meta.json", "**/tool-results/*.txt"],
            )
            .unwrap(),
        }],
        Duration::from_secs(3600),
        Box::new(taipe_core::clock::SystemClock),
    )
    .unwrap();
    let mut ingestion = Ingestion::new(
        &mut upload,
        &taipe_core::clock::SystemClock,
        &taipe_wire::OsRandom,
    );
    ingestion
        .run(Box::new(roots), Box::pin(compio::time::sleep(long)))
        .await
        .unwrap();
}

#[compio::test]
async fn the_server_is_an_upload() {
    let dir = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let mut upload = connect(&server, credential).await;
    taipe_collector::conformance::run(&mut upload).await;
}

#[compio::test]
async fn a_tree_is_collected_and_a_restart_resumes_where_it_left_off() {
    let dir = TempDir::new().unwrap();
    let tree = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let transcript = tree.path().join("p/s.jsonl");
    fs::create_dir_all(tree.path().join("p/s/tool-results")).unwrap();
    fs::write(&transcript, "{\"a\":1}\n{\"b\":2}\n").unwrap();
    fs::write(tree.path().join("p/s/tool-results/t.txt"), "output").unwrap();

    let again = Credential {
        private_key: credential.private_key.clone(),
        server_key: credential.server_key,
    };
    collect(&server, credential, tree.path(), Duration::from_secs(4)).await;
    let mut first = stored(dir.path());
    first.sort();
    assert_eq!(
        first,
        [
            ("claude/p/s.jsonl".into(), 0, "{\"a\":1}\n".into()),
            ("claude/p/s.jsonl".into(), 0, "{\"b\":2}\n".into()),
            ("claude/p/s/tool-results/t.txt".into(), 0, "output".into()),
        ]
    );

    let mut file = OpenOptions::new().append(true).open(&transcript).unwrap();
    file.write_all(b"{\"c\":3}\n").unwrap();
    collect(&server, again, tree.path(), Duration::from_secs(1)).await;
    let after = stored(dir.path());
    assert_eq!(after.len(), 4, "{after:?}");
    assert_eq!(
        after[3],
        ("claude/p/s.jsonl".into(), 0, "{\"c\":3}\n".into())
    );
}

const FILE_RULE: &str = "[[rules]]\nid = \"file-token\"\nregex = \"FILE[A-Z]{8,32}\"\n";

/// Collects into the server `start` starts on a registered data directory
/// two lines, one that [`FILE_RULE`] matches and one it does not, and
/// asserts that the first alone is stored redacted.
async fn redacts_by_the_file_rule(start: impl FnOnce(&Path) -> Server) {
    let dir = TempDir::new().unwrap();
    let tree = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = start(dir.path());
    let credential = Credential {
        private_key: Zeroizing::new(WRITER_KEY),
        server_key: server.public(),
    };
    fs::create_dir(tree.path().join("p")).unwrap();
    fs::write(
        tree.path().join("p/s.jsonl"),
        "{\"t\":\"FILEABCDEFGH\"}\n{\"t\":\"FILEab\"}\n",
    )
    .unwrap();

    collect(&server, credential, tree.path(), Duration::from_secs(4)).await;
    let stored: Vec<String> = stored(dir.path())
        .into_iter()
        .map(|(_, _, line)| line)
        .collect();
    assert_eq!(stored, ["{\"t\":\"[RDCTD]\"}\n", "{\"t\":\"FILEab\"}\n"]);
}

#[compio::test]
async fn the_ingest_worker_redacts_with_the_rules_of_the_rules_file() {
    redacts_by_the_file_rule(|dir| {
        fs::write(dir.join("rules.toml"), FILE_RULE).unwrap();
        Server::start(dir, "rules_file = \"rules.toml\"\n")
    })
    .await;
}

#[compio::test]
async fn a_rules_file_alone_gives_the_ingest_worker_its_rules() {
    redacts_by_the_file_rule(|dir| Server::start_with_rules_file_alone(dir, FILE_RULE)).await;
}

fn collector_bin() -> PathBuf {
    let bin = Path::new(BIN).with_file_name("taipe-collector");
    assert!(
        bin.exists(),
        "{} is missing: `cargo test --workspace` builds it",
        bin.display()
    );
    bin
}

fn stored_within(dir: &Path, count: usize) -> Vec<(String, u32, String)> {
    let deadline = SystemClock.now() + WITHIN;
    loop {
        let stored = if log_path(&dir.join("data"), TOPIC).exists() {
            stored(dir)
        } else {
            Vec::new()
        };
        if stored.len() >= count {
            return stored;
        }
        assert!(SystemClock.now() < deadline, "stored only {stored:?}");
        thread::sleep(Duration::from_millis(50));
    }
}

struct Collector(Child);

impl Drop for Collector {
    /// Kills a collector a failed test left running.
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_collector_runs_sandboxed_and_stops_cleanly() {
    let dir = TempDir::new().unwrap();
    let tree = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let transcript = tree.path().join("p/s.jsonl");
    fs::create_dir(tree.path().join("p")).unwrap();
    fs::write(&transcript, "{\"a\":1}\n").unwrap();
    fs::write(
        dir.path().join("collector.json"),
        format!(
            r#"{{"private_key":"{}","server_key":"{}"}}"#,
            hex::encode(*credential.private_key),
            hex::encode(credential.server_key)
        ),
    )
    .unwrap();
    let config = dir.path().join("collector.toml");
    fs::write(
        &config,
        format!(
            "server = \"{}\"\ncredential = \"collector.json\"\n\n[log]\nformat = \"json\"\n\n\
             [[root]]\nname = \"claude\"\npath = \"{}\"\nharness = \"claude-code-cli\"\n\
             transcripts = [\"**/*.jsonl\"]\n\
             write_once = [\"**/subagents/*.meta.json\", \"**/tool-results/*.txt\"]\n",
            server.address("ingest"),
            tree.path().display()
        ),
    )
    .unwrap();
    let mut collector = Collector(
        Command::new(collector_bin())
            .arg("--config")
            .arg(&config)
            .env_remove("CREDENTIALS_DIRECTORY")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let reports = BufReader::new(collector.0.stderr.take().unwrap());
    let reported = thread::spawn(move || reports.lines().map_while(Result::ok).collect::<Vec<_>>());

    stored_within(dir.path(), 1);
    OpenOptions::new()
        .append(true)
        .open(&transcript)
        .unwrap()
        .write_all(b"{\"b\":2}\n")
        .unwrap();
    let stored = stored_within(dir.path(), 2);
    assert_eq!(
        stored[1],
        ("claude/p/s.jsonl".into(), 0, "{\"b\":2}\n".into())
    );

    kill_process(Pid::from_child(&collector.0), Signal::TERM).unwrap();
    let status = collector.0.wait().unwrap();
    let reported = reported.join().unwrap();
    assert!(status.success(), "{status}: {reported:#?}");
    assert!(
        reported.iter().any(|line| line.contains("sandboxed")),
        "{reported:#?}"
    );
    assert!(
        !reported.iter().any(|line| line.contains("did not end")),
        "{reported:#?}"
    );
}

#[compio::test]
async fn a_second_connection_of_an_identity_fences_the_first() {
    let dir = TempDir::new().unwrap();
    let (server, credential) = served(dir.path());
    let again = Credential {
        private_key: credential.private_key.clone(),
        server_key: credential.server_key,
    };
    let mut first = connect(&server, credential).await;
    let _second = connect(&server, again).await;
    first.head(b"claude/p/s.jsonl").unwrap();
    assert!(matches!(
        first.answer().await,
        Err(UploadError::Fenced { .. })
    ));
}

const SPIN_DIR: &str = "TAIPE_TEST_SPIN_DIR";

/// Starts a server, a process of its own, as a test that spawns a collector
/// does, and a shell whose child neither execs nor dies with it, writes
/// their pids into the directory `SPIN_DIR` names, and spins without
/// yielding past a short deadline. Run in a process of its own by
/// [`a_test_held_past_its_deadline_aborts_naming_itself_and_kills_what_it_started`],
/// since the deadline aborts the whole process.
#[test]
#[ignore = "run as a child process by the deadline's test"]
fn spinning_past_a_deadline() {
    let Some(dir) = std::env::var_os(SPIN_DIR) else {
        return;
    };
    let dir = Path::new(&dir);
    let (server, _) = served(dir);
    let other = Collector(Command::new("sleep").arg("600").spawn().unwrap());
    let grandchild = dir.join("grandchild");
    let _shell = Collector(
        Command::new("sh")
            .arg("-c")
            .arg(r#"sleep 600.5 & echo $! > "$0.new" && mv "$0.new" "$0"; wait; true"#)
            .arg(&grandchild)
            .spawn()
            .unwrap(),
    );
    fs::write(dir.join("starter"), server.starter.id().to_string()).unwrap();
    fs::write(dir.join("other"), other.0.id().to_string()).unwrap();
    while !grandchild.exists() {
        thread::sleep(Duration::from_millis(10));
    }
    let _deadline = support::Deadline::within(Duration::from_millis(100));
    loop {
        std::hint::spin_loop();
    }
}

/// Waits until the process whose pid the file `named` holds is gone or a
/// zombie.
fn gone(named: &Path) {
    let pid = fs::read_to_string(named).unwrap();
    let pid = pid.trim();
    let deadline = SystemClock.now() + WITHIN;
    while let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
        if stat.rsplit_once(") ").unwrap().1.starts_with('Z') {
            return;
        }
        assert!(
            SystemClock.now() < deadline,
            "{} lives on: {stat}",
            named.display()
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Runs `command` and returns how it ended and its standard error, failing,
/// and killing it, if it has not ended or its standard error is still open
/// after [`WITHIN`].
fn ended_within(command: &mut Command) -> (ExitStatus, String) {
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (read, reading) = mpsc::channel();
    thread::spawn(move || read.send(std::io::read_to_string(stderr).unwrap()));
    let deadline = SystemClock.now() + WITHIN;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if SystemClock.now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child did not end within {WITHIN:?}");
        }
        thread::sleep(Duration::from_millis(10));
    };
    let stderr = reading
        .recv_timeout(deadline.saturating_duration_since(SystemClock.now()))
        .expect("the child's standard error is held open after it ended");
    (status, stderr)
}

#[test]
fn a_test_held_past_its_deadline_aborts_naming_itself_and_kills_what_it_started() {
    let dir = TempDir::new().unwrap();
    let (status, stderr) = ended_within(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "spinning_past_a_deadline",
                "--ignored",
                "--quiet",
            ])
            .env(SPIN_DIR, dir.path()),
    );
    assert_eq!(status.signal(), Some(Signal::ABORT.as_raw()));
    assert!(
        stderr.contains("spinning_past_a_deadline ran past its deadline of 100ms"),
        "{stderr}"
    );
    gone(&dir.path().join("starter"));
    gone(&dir.path().join("other"));
    gone(&dir.path().join("grandchild"));
}
