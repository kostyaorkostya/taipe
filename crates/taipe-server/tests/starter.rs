//! The server as it runs: the binary's starter and the processes it starts,
//! reached over TCP as a collector reaches them.

use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixDatagram, UnixListener};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use hex::FromHex;
use rustix::io::{FdFlags, fcntl_dupfd_cloexec, fcntl_setfd};
use rustix::process::{Pid, Signal, kill_process};
use sha2::{Digest as _, Sha256};
use strum::VariantArray;
use taipe_core::log::{self, Kept, LogRead, Lsn, ReadLimit};
use taipe_core::registry::{PublicKey, RegistryWrite};
use taipe_metrics::table::{self, TABLE};
use taipe_metrics::{MetricsPage, MetricsRead, MetricsWrite, ReadOnlyPage};
use taipe_server::{Process, ServerConfig};
use taipe_sqlite::{
    SqliteReader, SqliteRegistry, format_path, log_path, restoring_marker, staged_format_path,
};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event as AdminEvent, Failure as AdminFailure,
    Reason as AdminReason,
};
use tempfile::TempDir;

mod support;

use support::{
    BIN, Collector, Polling, Server, TOPIC, WITHIN, WRITER_KEY, prompt, query_cli, ran, register,
    succeeded, wait_for, write_key,
};

fn signal(pid: i32, signal: Signal) {
    kill_process(Pid::from_raw(pid).unwrap(), signal).unwrap();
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
    server.reported("spawned", 15);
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
    assert_eq!(exits.len(), 11, "{exits:?}");
    for role in ["ingest-key-holder", "query-key-holder"] {
        assert!(exits.contains(&role), "{exits:?}");
    }
    let indexer = exits.iter().position(|&role| role == "indexer").unwrap();
    assert!(
        exits[indexer + 1..].iter().all(|&role| role == "verifier"),
        "{exits:?}"
    );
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

const CHAOS: &str = "[chaos]\nmode = \"on\"\ninterval = \"200ms\"\nsettle = \"1s\"\nseed = 7\n\
                     [chaos.kill]\ningest-worker = 1\nindexer = 1\n";

#[compio::test]
async fn chaos_kills_the_processes_it_names_and_the_server_recovers() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), CHAOS);

    let mut injected = 0;
    let deadline = SystemClock.now() + WITHIN;
    let roles = loop {
        injected += 1;
        let injections = server.reported("injecting a fault", injected);
        let roles: Vec<&str> = injections
            .iter()
            .map(|line| line["fields"]["role"].as_str().unwrap())
            .collect();
        if roles.contains(&"ingest-worker") && roles.contains(&"indexer") {
            break injections;
        }
        assert!(SystemClock.now() < deadline, "{roles:?}");
    };
    for injection in &roles {
        assert_eq!(injection["fields"]["fault"], "kill");
    }
    let restarts = server.reported("restarting", 2);
    for restart in &restarts {
        assert_eq!(restart["level"], "INFO", "{restart}");
        assert_eq!(restart["fields"]["injected"], true, "{restart}");
    }
    let lines = Arc::clone(&server.lines);
    let unlabelled: Vec<serde_json::Value> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| {
            let exit = [
                "killed by a signal",
                "restarting",
                "the indexer failed parsing an entry",
            ]
            .contains(&line["fields"]["message"].as_str().unwrap_or(""));
            exit && line["level"] != "INFO"
        })
        .cloned()
        .collect();
    assert!(unlabelled.is_empty(), "{unlabelled:#?}");

    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"first\":1}\n")
        .await;
    collector.finish().await;

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

fn stopped(pid: i32, stopped: bool) {
    let deadline = SystemClock.now() + WITHIN;
    while (state(pid) == 'T') != stopped {
        assert!(SystemClock.now() < deadline, "{pid} is in {}", state(pid));
        thread::sleep(Duration::from_millis(5));
    }
}

fn state(pid: i32) -> char {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let (_, after) = stat.rsplit_once(") ").unwrap();
    after.chars().next().unwrap()
}

const STOP: &str = "[chaos]\nmode = \"on\"\ninterval = \"200ms\"\nsettle = \"1s\"\nseed = 7\n\
                    [chaos.stop]\nduration = \"1s\"\ningest-worker = 1\n";

#[compio::test]
async fn chaos_stops_a_process_for_a_while_and_continues_it() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), STOP);
    let worker = server.pid_of("ingest-worker");

    let injected = server.reported("injecting a fault", 1);
    assert_eq!(injected[0]["fields"]["fault"], "stop");
    assert_eq!(injected[0]["fields"]["duration"], "1s");
    stopped(worker, true);
    let ended = server.reported("ending a fault", 1);
    assert_eq!(ended[0]["fields"]["role"], "ingest-worker");
    let stops = table::INJECTIONS.at((table::Process::IngestWorker, table::Fault::Stop));
    assert!(starter_page(&server).counter(stops) >= 1);
    stopped(worker, false);
    assert_eq!(server.pid_of("ingest-worker"), worker);

    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"first\":1}\n")
        .await;
    collector.finish().await;
    let lines = Arc::clone(&server.lines);
    let restarted = lines
        .lock()
        .unwrap()
        .iter()
        .any(|line| line["fields"]["message"] == "restarting");
    assert!(!restarted);

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[test]
fn a_group_restarting_ends_its_faults_before_its_processes_start_again() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let long = STOP.replace("duration = \"1s\"", "duration = \"1h\"");
    let server = Server::start(dir.path(), &long);
    let worker = server.pid_of("ingest-worker");
    server.reported("injecting a fault", 1);
    stopped(worker, true);

    signal(server.pid_of("ingest-front"), Signal::KILL);
    server.reported("ending a fault", 1);
    server.reported("spawned", 15);
    let restarted = server.pid_of("ingest-worker");
    assert_ne!(restarted, worker);
    stopped(restarted, false);
    let lines = Arc::clone(&server.lines);
    {
        let lines = lines.lock().unwrap();
        let at = |message: &str| {
            lines
                .iter()
                .position(|line| line["fields"]["message"] == message)
                .unwrap()
        };
        let respawned = lines
            .iter()
            .rposition(|line| line["fields"]["message"] == "spawned")
            .unwrap();
        assert!(at("ending a fault") < respawned);
    }

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[test]
fn a_server_stopping_ends_the_faults_that_last() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let front = STOP
        .replace("duration = \"1s\"", "duration = \"1h\"")
        .replace("ingest-worker = 1", "ingest-front = 1");
    let server = Server::start(dir.path(), &front);
    let front = server.pid_of("ingest-front");
    server.reported("injecting a fault", 1);
    stopped(front, true);

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    let lines = lines.lock().unwrap();
    let ended = lines
        .iter()
        .position(|line| line["fields"]["message"] == "ending a fault")
        .unwrap();
    let stopping = lines
        .iter()
        .position(|line| line["fields"]["message"] == "stopping")
        .unwrap();
    assert!(ended > stopping);
    let front_exited = lines.iter().any(|line| {
        line["fields"]["message"] == "exited"
            && line["fields"]["role"] == "ingest-front"
            && line["fields"]["pid"] == front
    });
    assert!(front_exited, "{lines:#?}");
}

#[test]
fn leashed_chaos_reports_what_it_would_inject_and_kills_nothing() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let leashed = CHAOS.replace("mode = \"on\"", "mode = \"leashed\"");
    let server = Server::start(dir.path(), &leashed);
    let chaos = server.reported("chaos", 1);
    assert_eq!(chaos[0]["fields"]["mode"], "leashed");
    assert_eq!(chaos[0]["fields"]["seed"], 7);
    let (worker, indexer) = (server.pid_of("ingest-worker"), server.pid_of("indexer"));

    let would = server.reported("would inject a fault", 3);
    assert_eq!(would[0]["fields"]["number"], 1);
    let mut rendered = Vec::new();
    TABLE.render(&[("starter", &starter_page(&server))], &mut rendered);
    let injections: Vec<String> = String::from_utf8(rendered)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("taipe_starter_chaos_injections_total{"))
        .map(str::to_owned)
        .collect();
    assert_eq!(injections.len(), Process::VARIANTS.len() * 4);
    assert!(
        injections.iter().all(|line| line.ends_with(" 0")),
        "{injections:?}"
    );
    assert_eq!(server.pid_of("ingest-worker"), worker);
    assert_eq!(server.pid_of("indexer"), indexer);
    let lines = Arc::clone(&server.lines);
    let killed = lines.lock().unwrap().iter().any(|line| {
        line["fields"]["message"] == "injecting a fault"
            || line["fields"]["message"] == "restarting"
    });
    assert!(!killed);

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[compio::test]
async fn the_verifier_checks_what_the_indexer_indexed_and_finds_nothing() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "[verifier]\nevery = \"100ms\"\n");
    let mut collector = Collector::connect(&server).await;
    let line = "{\"type\":\"user\",\"uuid\":\"u1\",\"message\":{\"content\":\"hi\"}}\n";
    collector.append(log::Head::empty(0), line).await;
    collector.finish().await;

    let deadline = SystemClock.now() + WITHIN;
    loop {
        let verified: Vec<serde_json::Value> = server
            .lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line["fields"]["message"] == "verified the index")
            .cloned()
            .collect();
        if let Some(last) = verified.iter().find(|line| line["fields"]["upto"] == 1) {
            assert_eq!(last["fields"]["findings"], 0, "{last}");
            assert_eq!(last["role"], "verifier");
            break;
        }
        assert!(SystemClock.now() < deadline, "{verified:?}");
        thread::sleep(Duration::from_millis(20));
    }
    let lines = Arc::clone(&server.lines);
    let errors: Vec<serde_json::Value> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line["role"] == "verifier" && line["level"] == "ERROR")
        .cloned()
        .collect();
    assert!(errors.is_empty(), "{errors:#?}");

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[compio::test]
async fn a_verifier_chaos_kills_blames_no_entry() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(
        dir.path(),
        "[verifier]\nevery = \"1ms\"\n\
         [chaos]\nmode = \"on\"\ninterval = \"10ms\"\nsettle = \"0s\"\nseed = 3\n\
         [chaos.kill]\nverifier = 1\n",
    );
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for n in 0..1000 {
        let line = format!(
            "{{\"type\":\"user\",\"uuid\":\"u{n}\",\"message\":{{\"content\":\"line {n}\"}}}}\n"
        );
        head = collector.append(head, &line).await;
    }
    collector.finish().await;
    server.reported("injecting a fault", 4);

    let lines = Arc::clone(&server.lines);
    let blamed: Vec<serde_json::Value> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| {
            line["fields"]["message"]
                == "the verifier failed parsing an entry the indexer had parsed"
        })
        .cloned()
        .collect();
    assert!(blamed.is_empty(), "{blamed:#?}");

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[test]
fn the_starter_makes_the_format_the_trees_and_the_temporary_directory_alone() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    server.reported("sandboxed", 11);
    let mut trees: Vec<_> = std::fs::read_dir(dir.path().join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    trees.sort();
    assert_eq!(trees, ["control", "format", "indexes", "logs", "tmp"]);
}

#[test]
fn a_server_told_not_to_verify_runs_no_verifier() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "[verifier]\nenabled = false\n");
    server.reported("spawned", 10);
    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    let verifier =
        lines.lock().unwrap().iter().any(|line| {
            line["fields"]["message"] == "spawned" && line["fields"]["role"] == "verifier"
        });
    assert!(!verifier);
}

#[compio::test]
async fn a_process_stopped_and_continued_runs_on() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "");
    Collector::connect(&server).await.finish().await;

    let roles = [
        "ingest-worker",
        "ingest-acl",
        "ingest-key-holder",
        "ingest-front",
        "indexer",
    ];
    let pids = roles.map(|role| server.pid_of(role));
    for pid in pids {
        signal(pid, Signal::STOP);
    }
    thread::sleep(Duration::from_millis(300));
    for pid in pids {
        signal(pid, Signal::CONT);
    }
    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"first\":1}\n")
        .await;
    collector.finish().await;
    thread::sleep(Duration::from_millis(1500));
    assert_eq!(roles.map(|role| server.pid_of(role)), pids);
    let exits: Vec<serde_json::Value> = server
        .lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| {
            line["fields"]["pid"]
                .as_i64()
                .is_some_and(|pid| pids.contains(&i32::try_from(pid).unwrap()))
                && line["fields"]["message"] != "spawned"
        })
        .cloned()
        .collect();
    assert!(exits.is_empty(), "{exits:#?}");

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

#[compio::test]
async fn a_key_holder_killed_restarts_its_group_and_no_other() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "");
    let groups = [
        [
            "ingest-worker",
            "ingest-acl",
            "ingest-key-holder",
            "ingest-front",
        ],
        [
            "query-worker",
            "query-acl",
            "query-key-holder",
            "query-front",
        ],
    ];
    let alone = ["indexer", "verifier", "admin"];
    let pids =
        |roles: &[&str]| -> Vec<i32> { roles.iter().map(|role| server.pid_of(role)).collect() };
    let (alone_pids, mut spawned) = (pids(&alone), 11);
    for (at, group) in groups.iter().enumerate() {
        let (killed, other) = (pids(group), pids(&groups[1 - at]));
        signal(server.pid_of(group[2]), Signal::KILL);
        let restarting = server.reported("restarting", at + 1);
        assert_eq!(restarting.len(), at + 1, "{restarting:?}");
        assert_eq!(restarting[at]["fields"]["group"], ["ingest", "query"][at]);
        spawned += group.len();
        server.reported("spawned", spawned);
        let restarted = pids(group);
        assert!(
            killed.iter().zip(&restarted).all(|(was, is)| was != is),
            "{killed:?} {restarted:?}"
        );
        assert_eq!(pids(&groups[1 - at]), other);
    }
    assert_eq!(pids(&alone), alone_pids);

    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"first\":1}\n")
        .await;
    collector.finish().await;
}

#[compio::test]
async fn a_key_holder_whose_key_is_no_longer_32_bytes_stops_before_it_serves() {
    for (name, len) in [("server.key", 31), ("old.key", 33)] {
        let dir = TempDir::new().unwrap();
        std::fs::create_dir(dir.path().join("data")).unwrap();
        register(dir.path());
        let server = Server::start_with_previous_keys(dir.path(), &["old.key"]);
        let _holder_took_its_keys = Collector::connect(&server).await;
        let holder = server.pid_of("ingest-key-holder");
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join(name))
            .unwrap()
            .set_len(len)
            .unwrap();
        signal(holder, Signal::KILL);
        let deadline = SystemClock.now() + WITHIN;
        loop {
            let failed = server.lines.lock().unwrap().iter().any(|line| {
                line["role"] == "ingest-key-holder"
                    && line["fields"]["message"] == "the process failed"
                    && line["fields"]["error"] == "the server's key is not 32 bytes"
            });
            if failed {
                break;
            }
            assert!(
                SystemClock.now() < deadline,
                "the key holder never refused {name}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Returns what each descriptor of process `pid` names, as `readlink`
/// shows it, such as `socket:[123]` or a path, skipping one closed while
/// they are read.
fn descriptors(pid: i32) -> Vec<String> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap_or_else(|error| panic!("descriptors of {pid}: {error}"))
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            match std::fs::read_link(&path) {
                Ok(target) => Some(target.display().to_string()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => panic!("{}: {error}", path.display()),
            }
        })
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

/// Returns copies of `listeners` whose descriptors follow each other, as
/// systemfd hands sockets over: high in the descriptor table, where the
/// numbers are free.
fn consecutive(listeners: &[&dyn AsFd]) -> Vec<OwnedFd> {
    for base in (900..1000).step_by(listeners.len()) {
        let copies: Vec<OwnedFd> = (base..)
            .zip(listeners)
            .map(|(fd, listener)| fcntl_dupfd_cloexec(listener, fd).unwrap())
            .collect();
        if (base..)
            .zip(&copies)
            .all(|(fd, copy)| copy.as_raw_fd() == fd)
        {
            return copies;
        }
    }
    panic!("no {} free descriptors in a row", listeners.len());
}

#[compio::test]
async fn sockets_handed_over_as_systemfd_does_are_served() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let listeners = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let ingest = listeners[0].local_addr().unwrap();
    let handed = consecutive(&[&listeners[0], &listeners[1]]);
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
fn four_sockets_handed_over_unnamed_are_ingest_query_admin_and_backup() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let networked = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let local = ["admin.sock", "backup.sock"]
        .map(|name| UnixListener::bind(dir.path().join(name)).unwrap());
    let handed = consecutive(&[&networked[0], &networked[1], &local[0], &local[1]]);
    let _server = Server::start_with(dir.path(), "", Some(handed));
    succeeded(&ran(support::admin(dir.path())
        .arg("backup")
        .arg(dir.path().join("backup"))));
}

#[test]
fn each_process_holds_only_what_it_was_handed() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_with_backup(dir.path(), "");
    server.reported("spawned", 12);
    let key = dir.path().join("server.key").display().to_string();
    let ingest = listener_inode(server.address("ingest"));
    let query = listener_inode(server.address("query"));
    let deadline = SystemClock.now() + WITHIN;
    for role in [
        "ingest-worker",
        "ingest-acl",
        "ingest-key-holder",
        "ingest-front",
        "query-worker",
        "query-acl",
        "query-key-holder",
        "query-front",
        "indexer",
        "verifier",
        "admin",
        "backup",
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
            let sockets = held
                .iter()
                .filter(|held| held.starts_with("socket:"))
                .collect::<BTreeSet<_>>()
                .len();
            let channels = match role {
                "ingest-key-holder" | "query-key-holder" => sockets == 2,
                "ingest-front" => sockets == 5,
                "ingest-worker" | "backup" => sockets == 3,
                _ => true,
            };
            if !holds_key && listening == expected && channels {
                break;
            }
            assert!(
                SystemClock.now() < deadline,
                "{role} holds {held:?}, the key {key}, listeners {ingest} {query}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Returns the roles of the processes of `server`, a server started with a
/// backup socket, that hold what `fd` opens, `starter` for the starter, once
/// each process has run the binary.
fn holders(server: &Server, fd: impl AsFd) -> Vec<&'static str> {
    let opened = std::fs::read_link(format!("/proc/self/fd/{}", fd.as_fd().as_raw_fd()))
        .unwrap()
        .display()
        .to_string();
    server.reported("sandboxed", HANDED.len());
    let starter = i32::try_from(server.starter.id()).unwrap();
    std::iter::once(("starter", starter))
        .chain(HANDED.iter().map(|&(role, _)| (role, server.pid_of(role))))
        .filter(|&(_, pid)| descriptors(pid).contains(&opened))
        .map(|(role, _)| role)
        .collect()
}

#[test]
fn a_descriptor_the_starter_was_started_with_reaches_no_process_it_starts() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let stray = std::fs::File::create(dir.path().join("stray")).unwrap();
    fcntl_setfd(&stray, FdFlags::empty()).unwrap();
    let server = Server::start_with_backup(dir.path(), "");
    fcntl_setfd(&stray, FdFlags::CLOEXEC).unwrap();
    assert_eq!(holders(&server, &stray), ["starter"]);
}

#[test]
fn sockets_activation_names_for_another_process_reach_no_process_it_starts() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").unwrap();
    fcntl_setfd(&foreign, FdFlags::empty()).unwrap();
    let first = foreign.as_raw_fd().to_string();
    let pid = std::process::id().to_string();
    let server = Server::start_with_backup_and_environment(
        dir.path(),
        "",
        &[
            ("LISTEN_FDS", "1".as_ref()),
            ("LISTEN_FDS_FIRST_FD", first.as_ref()),
            ("LISTEN_PID", pid.as_ref()),
        ],
    );
    fcntl_setfd(&foreign, FdFlags::CLOEXEC).unwrap();
    assert_ne!(server.address("ingest"), foreign.local_addr().unwrap());
    assert_eq!(holders(&server, &foreign), ["starter"]);
}

#[test]
fn activation_variables_that_describe_no_sockets_stop_the_starter_before_any_process() {
    let dir = TempDir::new().unwrap();
    let run = Command::new(BIN)
        .args(["run", "--config"])
        .arg(dir.path().join("server.toml"))
        .env("LISTEN_FDS", "x")
        .env_remove("LISTEN_PID")
        .output()
        .unwrap();
    assert!(!run.status.success());
    assert_eq!(
        String::from_utf8_lossy(&run.stderr).trim_end(),
        "taipe-starter: the server did not start: LISTEN_FDS does not describe the sockets \
         passed by socket activation"
    );
}

#[test]
fn a_configuration_file_that_cannot_be_read_stops_the_starter_before_any_process_naming_it() {
    let dir = TempDir::new().unwrap();
    let config = dir.path().join("server.toml");
    let run = Command::new(BIN)
        .args(["run", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(!run.status.success());
    assert_eq!(
        String::from_utf8_lossy(&run.stderr).trim_end(),
        format!(
            "taipe-starter: the server did not start: cannot read {}: No such file or \
             directory (os error 2)",
            config.display()
        )
    );
}

#[test]
fn every_process_narrows_itself_before_it_runs() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let sandboxed = server.reported("sandboxed", 11);
    let landlock = std::fs::read_to_string("/sys/kernel/security/lsm")
        .is_ok_and(|lsm| lsm.split(',').any(|name| name.trim() == "landlock"));
    for line in &sandboxed {
        let enforced = &line["fields"]["landlock"];
        assert_eq!(enforced != "not", landlock, "{line}");
    }
    for role in [
        "ingest-worker",
        "ingest-acl",
        "ingest-key-holder",
        "ingest-front",
        "query-worker",
        "query-acl",
        "query-key-holder",
        "query-front",
        "indexer",
        "verifier",
        "admin",
    ] {
        assert!(sandboxed.iter().any(|line| line["role"] == role), "{role}");
        let status =
            std::fs::read_to_string(format!("/proc/{}/status", server.pid_of(role))).unwrap();
        assert!(status.contains("\nNoNewPrivs:\t1\n"), "{role}: {status}");
        assert!(status.contains("\nSeccomp:\t2\n"), "{role}: {status}");
    }
}

/// Stops the newest process of `role` that `server` spawned, reading the
/// newest again if the one read has already gone, and returns its pid.
fn stop_one(server: &Server, role: &str) -> i32 {
    (0..100)
        .find_map(|_| {
            let pid = server.pid_of(role);
            kill_process(Pid::from_raw(pid).unwrap(), Signal::STOP)
                .is_ok()
                .then_some(pid)
        })
        .unwrap_or_else(|| panic!("a {role} to stop"))
}

/// Waits until `server` reported `message` with `field` equal to `value`,
/// and returns every report of `message` so far.
fn reported_with(
    server: &Server,
    message: &str,
    field: &str,
    value: &serde_json::Value,
) -> Vec<serde_json::Value> {
    let mut count = 1;
    loop {
        let reports = server.reported(message, count);
        if reports.iter().any(|line| &line["fields"][field] == value) {
            return reports;
        }
        count += 1;
    }
}

/// The timeouts of the tests that stop a process: long enough that a healthy
/// process, beating every quarter of the heartbeat timeout, is killed only
/// past a stall of the whole machine of more than three quarters of it.
const STALLING: &str = "\n[starter]\nsuspect_timeout = \"1s\"\nheartbeat_timeout = \"5s\"\n";

/// The starter's report of killing the indexer for not beating.
const INDEXER_KILLED: &str = "the indexer stopped beating, killing it";
/// The starter's report of killing any other process for not beating.
const PROCESS_KILLED: &str = "the process stopped beating, killing it";

/// Stops `server` and returns every report it made, over its whole run, of
/// a process killed for not beating.
fn stall_kills(server: Server) -> Vec<serde_json::Value> {
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    server.reported("stopped", 1);
    let kills = [INDEXER_KILLED, PROCESS_KILLED]
        .into_iter()
        .flat_map(|message| server.reported(message, 0))
        .collect();
    assert!(server.wait().success());
    kills
}

#[test]
fn an_indexer_that_stops_beating_is_killed_and_started_again() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), STALLING);
    let stopped = stop_one(&server, "indexer");
    let kills = reported_with(&server, INDEXER_KILLED, "pid", &stopped.into());
    let kill = kills
        .iter()
        .find(|line| line["fields"]["pid"] == stopped)
        .unwrap();
    assert_eq!(kill["fields"]["role"], "indexer");
    assert!(kill["fields"].get("topic").is_none(), "{kill}");
    reported_with(&server, "restarting", "group", &"indexer".into());
    let mut spawned = 1;
    while !server
        .reported("spawned", spawned)
        .iter()
        .any(|line| line["fields"]["role"] == "indexer" && line["fields"]["pid"] != stopped)
    {
        spawned += 1;
    }

    let kills = stall_kills(server);
    assert!(
        kills.iter().all(|line| line["fields"]["pid"] == stopped),
        "only the stopped indexer is killed: {kills:?}"
    );
}

#[test]
fn a_process_that_stops_beating_is_killed_and_its_group_started_again() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), STALLING);
    let stopped = stop_one(&server, "ingest-key-holder");
    let kills = reported_with(&server, PROCESS_KILLED, "pid", &stopped.into());
    let kill = kills
        .iter()
        .find(|line| line["fields"]["pid"] == stopped)
        .unwrap();
    assert_eq!(kill["fields"]["role"], "ingest-key-holder");
    reported_with(&server, "restarting", "group", &"ingest".into());
    let mut spawned = 1;
    while !server.reported("spawned", spawned).iter().any(|line| {
        line["fields"]["role"] == "ingest-key-holder" && line["fields"]["pid"] != stopped
    }) {
        spawned += 1;
    }

    let kills = stall_kills(server);
    assert!(
        kills.iter().all(
            |line| line["fields"]["pid"] == stopped || line["fields"]["role"] == "ingest-front"
        ),
        "no process is killed but the stopped key holder and the ingest front, which may \
         wait on its hello: {kills:?}"
    );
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
    let asked = SystemClock.now();
    signal(starter, Signal::TERM);
    server.reported("asked again to stop, killing the processes", 1);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    assert!((SystemClock.now() - asked) < Duration::from_secs(5));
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
    let stopped = SystemClock.now();
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    let kills = server.reported(
        "killing the processes still running past the stop timeout",
        1,
    );
    assert_eq!(kills.len(), 1);
    assert!((SystemClock.now() - stopped) >= Duration::from_secs(10));
    assert!(server.wait().success());
}

#[test]
fn a_verifier_that_does_not_stop_keeps_no_indexer_from_stopping() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(
        dir.path(),
        "\n[ingest.front.accepting]\ndrain_timeout = \"1s\"\n\
         \n[query.front.accepting]\ndrain_timeout = \"1s\"\n",
    );
    let indexer = server.pid_of("indexer");
    signal(server.pid_of("verifier"), Signal::STOP);
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    let lines = Arc::clone(&server.lines);
    server.reported(
        "killing the processes still running past the stop timeout",
        1,
    );
    assert!(server.wait().success());
    let lines = lines.lock().unwrap();
    let exit = |role: &str| {
        lines
            .iter()
            .find(|line| {
                line["fields"]["role"] == role
                    && line["fields"]["message"] != "spawned"
                    && line["fields"]["message"] != "limits"
                    && line["fields"]["pid"].is_number()
            })
            .map(|line| line["fields"]["message"].as_str().unwrap().to_owned())
    };
    assert_eq!(exit("indexer").as_deref(), Some("exited"), "{indexer}");
    assert_eq!(exit("verifier").as_deref(), Some("killed by a signal"));
}

#[compio::test]
async fn a_verifier_the_out_of_memory_killer_takes_blames_no_entry() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "[verifier]\nevery = \"1ms\"\n");
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for n in 0..1000 {
        let line = format!(
            "{{\"type\":\"user\",\"uuid\":\"u{n}\",\"message\":{{\"content\":\"line {n}\"}}}}\n"
        );
        head = collector.append(head, &line).await;
    }
    collector.finish().await;
    server.reported("verified the index", 1);
    for kill in 0..4 {
        let verifier = server.pid_of("verifier");
        thread::sleep(Duration::from_millis(5));
        signal(verifier, Signal::KILL);
        server.reported("spawned", 12 + kill);
        server.reported("verified the index", 2 + kill);
    }
    let lines = Arc::clone(&server.lines);
    let blamed = lines.lock().unwrap().iter().any(|line| {
        line["fields"]["message"] == "the verifier failed parsing an entry the indexer had parsed"
    });
    assert!(!blamed);

    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());
}

/// Sends `request` on the admin socket at `socket` and returns its answer,
/// connecting again while the admin server is not serving yet.
fn admin(socket: &Path, request: AdminRequest) -> Result<AdminAnswer, AdminFailure> {
    let deadline = SystemClock.now() + WITHIN;
    let mut stream = loop {
        match std::os::unix::net::UnixStream::connect(socket) {
            Ok(stream) => break stream,
            Err(error) => {
                assert!(SystemClock.now() < deadline, "no admin socket: {error}");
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
            write_topic: Some("work".into()),
            allowances: std::collections::BTreeMap::new(),
            list: false,
            replace: false,
        },
    );
    let Ok(AdminAnswer::Issued(issued)) = issued else {
        panic!("{issued:?}");
    };
    assert_eq!(issued.server_key, server.public());
    assert_eq!(issued.identity.write_topic, Some(topic.id));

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
        stored.topic_named("work").map(|topic| topic.id),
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
    support::wait_listening(&socket);
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    let created = json(cli(&socket, &["topic", "create", "work"]));
    assert_eq!(created["name"], "work");
    assert_eq!(created["state"], "live");
    let credential = json(cli(
        &socket,
        &["identity", "issue", "laptop", "--write", "work"],
    ));
    assert_eq!(credential["identity"]["name"], "laptop");
    assert_eq!(credential["identity"]["write_topic_name"], "work");
    assert_eq!(credential["identity"]["allowances"], serde_json::json!([]));
    assert_eq!(credential["identity"]["list"], false);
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
    assert_eq!(listed[0]["write_topic_name"], "work");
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

/// Draws `self.0` for every byte.
struct Fixed(u8);

impl taipe_wire::Random for Fixed {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
        bytes.fill(self.0);
        Ok(())
    }
}

#[compio::test]
async fn a_credential_keygen_made_and_the_admin_cli_granted_completes_a_handshake() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    let path = dir.path().join("laptop.json");
    let server_key = hex::encode(server.public());
    let keygen = <taipe_client::Keygen as argh::FromArgs>::from_args(
        &["keygen"],
        &["--server-key", &server_key, "-o", path.to_str().unwrap()],
    )
    .unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    keygen.run(&Fixed(0x5a), &mut out, &mut err).unwrap();
    let public = String::from_utf8(out).unwrap();
    let credential = taipe_client::Credential::load(&path).unwrap();
    assert_eq!(credential.server_key, server.public());

    cli(&socket, &["topic", "create", "work"]);
    let granted: serde_json::Value = serde_json::from_str(&cli(
        &socket,
        &[
            "identity",
            "grant",
            "laptop",
            "--key",
            public.trim_end(),
            "--write",
            "work",
        ],
    ))
    .unwrap();
    assert_eq!(granted["identity"]["name"], "laptop");
    assert_eq!(granted["server_key"], hex::encode(server.public()));
    let mut collector = Collector::connect_as(&server, &credential.private_key).await;
    collector
        .append(log::Head::empty(0), "{\"granted\":1}\n")
        .await;
    collector.finish().await;
}

#[test]
fn the_admin_cli_allows_and_disallows_topics_and_list_by_name() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let _server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    for name in ["work", "play"] {
        cli(&socket, &["topic", "create", name]);
    }
    let allowance = |topic: &str, read: bool, search: bool| serde_json::json!({ "topic_name": topic, "capabilities": { "read": read, "search": search } });
    let names = |identity: &serde_json::Value| -> Vec<serde_json::Value> {
        let mut named: Vec<_> = identity["allowances"]
            .as_array()
            .unwrap()
            .iter()
            .map(|allowance| {
                serde_json::json!({
                    "topic_name": allowance["topic_name"],
                    "capabilities": allowance["capabilities"],
                })
            })
            .collect();
        named.sort_by_key(|allowance| allowance["topic_name"].to_string());
        named
    };
    let issued = json(cli(
        &socket,
        &[
            "identity",
            "issue",
            "agent",
            "--allow",
            "work=read",
            "--allow",
            "play=read,search",
        ],
    ));
    let expected = [
        allowance("play", true, true),
        allowance("work", true, false),
    ];
    assert_eq!(names(&issued["identity"]), expected);
    assert_eq!(issued["identity"]["list"], false);
    assert_eq!(issued["identity"]["write_topic"], serde_json::Value::Null);

    let changed = json(cli(
        &socket,
        &["identity", "allow", "agent", "work", "search"],
    ));
    assert!(names(&changed).contains(&allowance("work", false, true)));
    let changed = json(cli(&socket, &["identity", "allow", "agent", "--list"]));
    assert_eq!(changed["list"], true);
    let changed = json(cli(&socket, &["identity", "disallow", "agent", "play"]));
    assert_eq!(names(&changed), [allowance("work", false, true)]);
    let changed = json(cli(&socket, &["identity", "disallow", "agent", "--list"]));
    assert_eq!(changed["list"], false);
    let listed = json(cli(&socket, &["identity", "list"]));
    let agent = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|identity| identity["name"] == "agent")
        .unwrap();
    assert_eq!(names(agent), [allowance("work", false, true)]);
    assert_eq!(agent["list"], false);
    let audit = json(cli(&socket, &["audit"]));
    let records: Vec<&serde_json::Value> = audit
        .as_array()
        .unwrap()
        .iter()
        .map(|record| &record["change"])
        .collect();
    let kinds: Vec<&str> = records
        .iter()
        .map(|change| change["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "create_topic",
            "create_topic",
            "add_identity",
            "allow",
            "allow",
            "disallow",
            "disallow",
        ]
    );
    assert_eq!(records[2]["list"], false);
    assert_eq!(records[2]["allowances"].as_array().unwrap().len(), 2);
    assert_eq!(records[4]["topic"], serde_json::Value::Null);
}

#[compio::test]
async fn an_identity_allowed_two_topics_searches_each_over_the_wire() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    let mut ids = HashMap::new();
    for name in ["work", "play"] {
        let created = json(cli(&socket, &["topic", "create", name]));
        ids.insert(name, created["id"].as_str().unwrap().to_owned());
    }
    let reader = cli(
        &socket,
        &[
            "identity",
            "issue",
            "agent",
            "--allow",
            "work=search",
            "--allow",
            "play=read,search",
        ],
    );
    let credential = dir.path().join("agent.json");
    std::fs::write(&credential, reader).unwrap();
    for (topic, text) in [("work", "zebrawork"), ("play", "quokkaplay")] {
        let writer = json(cli(
            &socket,
            &[
                "identity",
                "issue",
                &format!("{topic}-laptop"),
                "--write",
                topic,
            ],
        ));
        let private = <[u8; 32]>::from_hex(writer["private_key"].as_str().unwrap()).unwrap();
        let mut collector = Collector::connect_as(&server, &private).await;
        collector
            .append(
                log::Head::empty(0),
                &prompt("u-1", "2026-11-09T10:00:00Z", text),
            )
            .await;
        collector.finish().await;
    }

    let address = server.address("query");
    let mut dial = Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: std::sync::Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(taipe_core::clock::SystemClock),
        },
        &credential,
    );
    for (topic, found, elsewhere) in [
        ("work", "zebrawork", "quokkaplay"),
        ("play", "quokkaplay", "zebrawork"),
    ] {
        let id = ids[topic].as_str();
        let deadline = SystemClock.now() + WITHIN;
        loop {
            let (ok, out, err) = query_cli(&mut dial, &["--topic", id, "search", found]);
            if ok && out.contains(found) {
                break;
            }
            assert!(
                SystemClock.now() < deadline,
                "{topic} was never searched: {out}{err}"
            );
            thread::sleep(Duration::from_millis(100));
        }
        let (ok, out, err) = query_cli(&mut dial, &["--topic", id, "search", elsewhere]);
        assert!(ok, "{err}");
        assert!(!out.contains(elsewhere), "{out}");
    }
}

#[compio::test]
async fn a_collector_pinning_a_previous_key_is_served_and_reported_once() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start_with_previous_keys(dir.path(), &["previous.key"]);
    let previous = PublicKey::of(
        &std::fs::read(dir.path().join("previous.key"))
            .unwrap()
            .try_into()
            .unwrap(),
    )
    .0;
    let serving = &server.reported("serving", 2)[0]["fields"];
    assert_eq!(
        serving["previous_keys"],
        format!("[\"{}\"]", hex::encode(previous))
    );
    let primary = server.public();
    assert!(
        server
            .environment("admin")
            .contains(&format!("TAIPE_SERVER_KEY={}", hex::encode(primary)))
    );
    for pinned in [previous, primary, previous] {
        let deadline = SystemClock.now() + WITHIN;
        let collector = loop {
            if let Some(collector) =
                Collector::try_connect_pinning(&server, &WRITER_KEY, &pinned).await
            {
                break collector;
            }
            assert!(SystemClock.now() < deadline, "no answer pinning {pinned:?}");
            compio::time::sleep(Duration::from_millis(50)).await;
        };
        collector.finish().await;
    }
    let reported = server.reported("an identity pins a previous key", 1);
    assert_eq!(reported.len(), 1, "{reported:#?}");
    assert_eq!(reported[0]["role"], "ingest-acl");
    assert_eq!(
        reported[0]["fields"]["identity"],
        support::WRITER.to_string()
    );
    assert_eq!(reported[0]["fields"]["server_key"], hex::encode(previous));
    assert!(reported[0].get("span").is_none(), "{reported:#?}");
    assert!(reported[0].get("spans").is_none(), "{reported:#?}");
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

#[test]
fn a_previous_key_the_same_as_the_key_stops_the_starter() {
    let dir = TempDir::new().unwrap();
    write_key(&dir.path().join("server.key"));
    std::fs::copy(dir.path().join("server.key"), dir.path().join("copy.key")).unwrap();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\nprevious_keys = [\"copy.key\"]\n\
             [log]\nformat = \"json\"\n\
             [listen]\ningest = \"127.0.0.1:0\"\nquery = \"127.0.0.1:0\"\n\
             [ingest.worker]\nrules = []\n",
            dir.path().join("data").display()
        ),
    )
    .unwrap();
    let run = Command::new(BIN)
        .args(["run", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(!run.status.success());
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.contains("copy.key is the same as a key named before it"),
        "{stderr}"
    );
}

const WITHOUT_CGROUPS: &str = "running the processes without cgroups";

/// Whether `error` refuses the test's cgroup, which is either not delegated
/// or shared with the test runner.
fn not_the_servers(error: &str) -> bool {
    error.contains("is not marked delegated") || error.contains("holds processes besides")
}

#[test]
fn a_cgroup_not_the_servers_runs_the_processes_without_cgroups() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "");
    let error = server.error_of(WITHOUT_CGROUPS);
    assert!(not_the_servers(&error), "{error}");
    server.reported("serving", 2);
}

#[test]
fn a_server_that_requires_cgroups_stops_without_them() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "[starter]\ncgroups = \"require\"\n");
    let error = server.error_of("the server did not start");
    assert!(not_the_servers(&error), "{error}");
    assert!(!server.wait().success());
}

#[test]
fn a_server_without_cgroups_does_not_look_for_them() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "[starter]\ncgroups = \"off\"\n");
    server.reported("starting", 1);
    let lines = server.lines.lock().unwrap();
    assert!(
        lines
            .iter()
            .all(|line| line["fields"]["message"] != WITHOUT_CGROUPS),
        "{lines:#?}"
    );
}

const INDEXER_MEMORY: u64 = 100 << 20;

#[test]
fn the_starter_reports_each_processs_limits() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(
        dir.path(),
        &format!(
            "[starter]\ncgroups = \"off\"\n\
             [resources.indexer]\nmemory = {INDEXER_MEMORY}\ncpu_weight = 7\n"
        ),
    );
    let limits = server.reported("limits", Process::VARIANTS.len());
    let of = |process: Process| {
        &limits
            .iter()
            .find(|line| line["fields"]["role"] == process.name())
            .unwrap()["fields"]
    };
    let indexer = of(Process::Indexer);
    assert_eq!(indexer["memory"], INDEXER_MEMORY);
    assert_eq!(indexer["cpu_weight"], 7);
    let (admin, acl) = (of(Process::Admin), of(Process::QueryAcl));
    assert_eq!(admin["memory"], acl["memory"]);
    assert!(admin["memory"].as_u64() < indexer["memory"].as_u64());
    assert_eq!(admin["cpu_weight"], acl["cpu_weight"]);
    assert!(of(Process::IngestWorker)["memory_low"].as_u64() > Some(0));
    assert_eq!(admin["memory_low"], 0);
    assert!(
        limits
            .iter()
            .all(|line| line["fields"].get("pids_max").is_none()),
        "{limits:#?}"
    );
}

#[test]
fn the_out_of_memory_killer_takes_the_indexer_first_and_the_ingest_worker_last() {
    let dir = TempDir::new().unwrap();
    let server = Server::start_with_backup(dir.path(), "[starter]\ncgroups = \"off\"\n");
    let adj = |pid: u32| -> i32 {
        let adj = std::fs::read_to_string(format!("/proc/{pid}/oom_score_adj"));
        adj.unwrap().trim().parse().unwrap()
    };
    let of = |process: Process| adj(server.pid_of(process.name()).cast_unsigned());
    let (indexer, admin, backup, ingest) = (
        of(Process::Indexer),
        of(Process::Admin),
        of(Process::Backup),
        of(Process::IngestWorker),
    );
    let starter = adj(server.starter.id());
    assert!(
        indexer > admin && admin > backup && backup > ingest && ingest > starter,
        "{indexer} > {admin} > {backup} > {ingest} > {starter}"
    );
}

#[test]
fn the_processes_run_off_huge_pages_with_small_arenas() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "[starter]\ncgroups = \"off\"\n");
    let thp = |pid: u32| {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("THP_enabled:"))
            .map(|enabled| enabled.trim().to_owned())
    };
    server.reported("starting", 1);
    assert_eq!(thp(server.starter.id()).as_deref(), Some("0"));
    let indexer = Process::Indexer.name();
    assert_eq!(
        thp(server.pid_of(indexer).cast_unsigned()).as_deref(),
        Some("0")
    );
    let environment = server.environment(indexer);
    assert!(
        environment.contains(&"MIMALLOC_ARENA_RESERVE=32MiB".to_owned()),
        "{environment:?}"
    );
}

#[test]
fn no_process_dumps_core_or_can_raise_its_core_limit() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "[starter]\ncgroups = \"off\"\n");
    let check = |name: &str, pid: u32| {
        let filter = std::fs::read_to_string(format!("/proc/{pid}/coredump_filter")).unwrap();
        assert_eq!(filter.trim(), "00000000", "{name}");
        let limits = std::fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
        let core = limits
            .lines()
            .find(|line| line.starts_with("Max core file size"))
            .unwrap();
        assert_eq!(
            core.split_whitespace().collect::<Vec<_>>(),
            ["Max", "core", "file", "size", "0", "0", "bytes"],
            "{name}"
        );
    };
    server.reported("starting", 1);
    check("starter", server.starter.id());
    for process in Process::VARIANTS
        .iter()
        .filter(|&&p| !matches!(p, Process::Backup | Process::Metrics | Process::Web))
    {
        let name = process.name();
        check(name, server.pid_of(name).cast_unsigned());
    }
}

#[test]
fn without_the_memory_controller_a_processs_private_memory_is_capped() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(
        dir.path(),
        "[starter]\ncgroups = \"off\"\n[resources.indexer]\nmemory = 104857600\n",
    );
    let limits = server.reported("limits", Process::VARIANTS.len());
    assert!(
        limits.iter().all(|line| line["fields"]["private"] == true),
        "{limits:#?}"
    );
    let indexer = Process::Indexer.name();
    let listed = std::fs::read_to_string(format!("/proc/{}/limits", server.pid_of(indexer)));
    let listed = listed.unwrap();
    let data = listed
        .lines()
        .find(|line| line.starts_with("Max data size"))
        .unwrap();
    assert_eq!(
        data.split_whitespace().collect::<Vec<_>>(),
        ["Max", "data", "size", "104857600", "104857600", "bytes"]
    );
    let environment = server.environment(indexer);
    assert!(
        environment.contains(&"MIMALLOC_ARENA_EAGER_COMMIT=0".to_owned()),
        "{environment:?}"
    );
    server.reported("serving", 2);
}

#[test]
fn the_starter_watches_the_hosts_memory_pressure_without_cgroups() {
    let host = Path::new("/proc/pressure/memory");
    if !host.exists() {
        return;
    }
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "[starter]\ncgroups = \"off\"\n");
    let watching = server.reported("watching memory pressure", 1);
    assert_eq!(watching[0]["fields"]["path"], host.to_str().unwrap());
}

#[test]
fn a_temporary_directory_that_cannot_be_made_stops_the_starter() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("not-a-directory");
    std::fs::write(&file, b"x").unwrap();
    let server = Server::start(
        dir.path(),
        &format!("[temp]\npath = \"{}\"\n", file.display()),
    );
    let error = server.error_of("the server did not start");
    assert!(error.contains("not-a-directory"), "{error}");
    assert!(!server.wait().success());
}

#[test]
fn temporary_directories_removed_from_under_the_starter_are_reported_as_it_stops() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    server.reported("sandboxed", 11);
    let temp = dir.path().join("data/tmp");
    for running in incarnations(&temp) {
        std::fs::remove_dir_all(temp.join(running)).unwrap();
    }
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    let error = server.error_of("cannot remove the temporary directories");
    assert!(error.contains("No such file"), "{error}");
    assert!(server.wait().success());
}

#[test]
fn a_server_limit_below_its_processes_floors_stops_the_starter() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(
        dir.path(),
        "[starter]\ncgroups = \"off\"\n[resources]\nmemory = 268435456\n",
    );
    let error = server.error_of("the server did not start");
    assert!(error.contains("is below the"), "{error}");
    assert!(!server.wait().success());
}

/// Returns the directories under `temp` named as incarnations are.
fn incarnations(temp: &Path) -> Vec<String> {
    std::fs::read_dir(temp)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| <[u8; 32]>::from_hex(name).is_ok())
        .collect()
}

#[compio::test]
async fn the_query_cli_searches_and_shows_what_a_collector_appended() {
    let dir = TempDir::new().unwrap();
    support::write_format(&dir.path().join("data"));
    let temp = dir.path().join("data/tmp");
    let left = temp.join(hex::encode([9; 32]));
    std::fs::create_dir_all(left.join("indexer")).unwrap();
    std::fs::write(left.join("indexer/etilqs_left"), b"x").unwrap();
    std::fs::write(temp.join("kept"), b"x").unwrap();
    let server = Server::start(dir.path(), "[temp]\nspill = 0\n");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    cli(&socket, &["topic", "create", "work"]);
    let writer = json(cli(
        &socket,
        &["identity", "issue", "laptop", "--write", "work"],
    ));
    let reader = cli(
        &socket,
        &["identity", "issue", "agent", "--allow", "work=read,search"],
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
    let mut dial = Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: std::sync::Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(taipe_core::clock::SystemClock),
        },
        &credential,
    );
    let deadline = SystemClock.now() + WITHIN;
    loop {
        let (ok, out, err) = query_cli(&mut dial, &["search", "other port"]);
        if ok && out.contains("other port") {
            break;
        }
        assert!(
            SystemClock.now() < deadline,
            "the last line was never indexed: {out}{err}; the server reported {:#?}",
            server.lines.lock().unwrap()
        );
        thread::sleep(Duration::from_millis(100));
    }
    let (ok, found, err) = query_cli(&mut dial, &["search", "zigbuild", "refused"]);
    assert!(ok, "{err}");
    let lines: Vec<&str> = found.lines().collect();
    assert_eq!(lines.len(), 3, "{found}");
    let named = lines[0]
        .strip_prefix("1. ")
        .unwrap_or_else(|| panic!("{found}"));
    let handle = lines[1]
        .strip_prefix("    prompt · ")
        .and_then(|rest| rest.strip_suffix(" · 2026-11-09 10:01Z"))
        .unwrap_or_else(|| panic!("{found}"));
    assert_eq!(handle.len(), 8, "{found}");
    assert!(
        handle
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "{found}"
    );
    assert!(
        found.contains("[[zigbuild]] says connection [[refused]]"),
        "{found}"
    );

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

    let (ok, session, err) = query_cli(&mut dial, &["session", &handle[..3], "--json"]);
    assert!(ok, "{err}");
    let listed: Vec<String> = session
        .lines()
        .map(|line| json(line.to_owned()))
        .map(|record| {
            assert_eq!(record["session"], handle, "{record}");
            record["text"].as_str().unwrap().to_owned()
        })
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

    let running = incarnations(&temp);
    assert_eq!(running.len(), 1, "{running:?}");
    assert_ne!(running[0], hex::encode([9; 32]));
    for process in ["ingest-worker", "indexer", "query-worker", "admin"] {
        assert!(temp.join(&running[0]).join(process).is_dir(), "{process}");
    }
    assert!(!temp.join(&running[0]).join("ingest-front").exists());
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());
    assert_eq!(incarnations(&temp), Vec::<String>::new());
    assert!(temp.join("kept").exists());
}

#[test]
fn restore_mode_runs_without_listeners_and_until_it_finishes_no_other_mode_runs() {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    let starting = &server.reported("starting", 1)[0]["fields"];
    assert_eq!(
        (
            &starting["ingest"],
            &starting["query"],
            &starting["restore"]
        ),
        (&"none".into(), &"none".into(), &true.into())
    );
    let marker = restoring_marker(&dir.path().join("data"));
    let deadline = SystemClock.now() + WITHIN;
    while !marker.exists() {
        assert!(SystemClock.now() < deadline, "no marker of a restore");
        thread::sleep(Duration::from_millis(10));
    }
    for role in ["ingest-worker", "admin", "backup", "indexer"] {
        server.pid_of(role);
    }
    let spawned: Vec<String> = server
        .reported("spawned", 4)
        .iter()
        .map(|line| line["fields"]["role"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        !spawned.iter().any(|role| role.starts_with("query")
            || ["ingest-acl", "ingest-key-holder", "ingest-front"].contains(&role.as_str())),
        "{spawned:?}"
    );
    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    assert!(server.wait().success());

    let again = Server::start_restoring(dir.path(), "");
    let error = again.error_of("the server did not start");
    assert!(error.contains("missing or empty"), "{error}");
    drop(again);
    let serving = Server::start(dir.path(), "");
    let error = serving.error_of("the server did not start");
    assert!(error.contains("was not finished"), "{error}");
    drop(serving);

    let empty = TempDir::new().unwrap();
    let unreachable = Server::start_restoring_listening(empty.path(), "", "");
    let error = unreachable.error_of("the server did not start");
    assert!(error.contains("for backup"), "{error}");
}

#[compio::test]
async fn an_acl_server_killed_restarts_its_group_with_a_ticket_key_shared_again() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start(dir.path(), "");
    Collector::connect(&server).await.finish().await;
    let group = [
        "ingest-worker",
        "ingest-acl",
        "ingest-key-holder",
        "ingest-front",
    ];
    let killed = group.map(|role| server.pid_of(role));
    signal(killed[1], Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "ingest");
    server.reported("spawned", 15);
    let restarted = group.map(|role| server.pid_of(role));
    assert!(
        killed.iter().zip(&restarted).all(|(was, is)| was != is),
        "{killed:?} {restarted:?}"
    );
    let mut collector = Collector::connect(&server).await;
    collector
        .append(log::Head::empty(0), "{\"after\":1}\n")
        .await;
    collector.finish().await;
}

#[test]
fn a_front_is_handed_the_public_keys_and_only_a_key_holder_the_private_ones() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_with_previous_keys(dir.path(), &["old.key"]);
    server.reported("spawned", 11);
    let handed = |role: &str| -> Vec<String> { handed(&server, role).into_iter().collect() };
    for service in ["ingest", "query"] {
        let front = handed(&format!("{service}-front"));
        assert!(front.contains(&"public-keys".to_owned()), "{front:?}");
        let key_holder = handed(&format!("{service}-key-holder"));
        for name in ["key", "previous-key-0", "ticket-key", "connection-key-root"] {
            assert!(key_holder.contains(&name.to_owned()), "{key_holder:?}");
        }
        assert!(
            !key_holder.contains(&"voucher-key".to_owned()),
            "{key_holder:?}"
        );
        let acl = handed(&format!("{service}-acl"));
        assert!(acl.contains(&"ticket-key".to_owned()), "{acl:?}");
    }
    for role in [
        "ingest-worker",
        "ingest-acl",
        "ingest-front",
        "query-worker",
        "query-acl",
        "query-front",
        "indexer",
        "verifier",
        "admin",
    ] {
        let names = handed(role);
        let private = |name: &String| name == "key" || name.starts_with("previous-key");
        assert!(!names.iter().any(private), "{role}: {names:?}");
        let ticket_key = names.contains(&"ticket-key".to_owned());
        assert_eq!(ticket_key, role.ends_with("acl"), "{role}: {names:?}");
        let voucher_key = names.contains(&"voucher-key".to_owned());
        let worker = role.ends_with("worker");
        assert_eq!(
            voucher_key,
            worker || role.ends_with("acl"),
            "{role}: {names:?}"
        );
        let root = names.contains(&"connection-key-root".to_owned());
        assert_eq!(root, worker, "{role}: {names:?}");
    }
}

/// Returns the descriptors the starter handed the latest process spawned as
/// `role`, by name and number, from its `TAIPE_FDS`. A number is also the
/// starter's own descriptor's.
fn handed_fds(server: &Server, role: &str) -> Vec<(String, i32)> {
    let fds = server
        .environment(role)
        .into_iter()
        .find_map(|var| var.strip_prefix("TAIPE_FDS=").map(str::to_owned))
        .unwrap();
    fds.split(',')
        .map(|named| {
            let (name, number) = named.split_once(':').unwrap();
            (name.to_owned(), number.parse().unwrap())
        })
        .collect()
}

/// Returns the names of the descriptors the starter handed the latest
/// process spawned as `role`.
fn handed(server: &Server, role: &str) -> BTreeSet<String> {
    handed_fds(server, role)
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

/// Returns the path through which the starter's descriptor of the metrics
/// page it handed the latest process spawned as `role` opens.
fn page_of(server: &Server, role: &str) -> String {
    let (_, number) = handed_fds(server, role)
        .into_iter()
        .find(|(name, _)| name == "metrics")
        .unwrap();
    format!("/proc/{}/fd/{number}", server.starter.id())
}

fn names<const N: usize>(names: [&str; N]) -> BTreeSet<String> {
    names.into_iter().map(str::to_owned).collect()
}

/// The names of the descriptors the starter hands each process outside
/// restore mode, with a backup socket.
const HANDED: [(&str, &[&str]); 12] = [
    (
        "ingest-worker",
        &[
            "front",
            "voucher-key",
            "connection-key-root",
            "backup",
            "topic-manifest",
            "topic-metrics",
        ],
    ),
    ("backup", &["listener", "worker"]),
    ("ingest-acl", &["front", "ticket-key", "voucher-key"]),
    (
        "ingest-key-holder",
        &["key", "front", "ticket-key", "connection-key-root"],
    ),
    (
        "ingest-front",
        &["public-keys", "listener", "worker", "acl", "key-holder"],
    ),
    (
        "query-worker",
        &[
            "front-0",
            "cancels-0",
            "front-1",
            "cancels-1",
            "voucher-key",
            "connection-key-root",
            "topic-manifest",
            "topic-metrics",
        ],
    ),
    ("query-acl", &["front", "ticket-key", "voucher-key"]),
    (
        "query-key-holder",
        &["key", "front", "ticket-key", "connection-key-root"],
    ),
    (
        "query-front",
        &[
            "public-keys",
            "worker-0",
            "cancels-0",
            "worker-1",
            "cancels-1",
            "listener",
            "acl",
            "key-holder",
        ],
    ),
    ("indexer", &["topic-manifest", "topic-metrics"]),
    ("verifier", &[]),
    ("admin", &["listener"]),
];

/// Asserts that the roles `server` spawned are those of `expected`, and
/// that each was handed its control channel, its configuration, its
/// metrics page and exactly the descriptors `expected` names for it.
fn each_was_handed(server: &Server, expected: &[(&str, &[&str])]) {
    let spawned: BTreeSet<String> = server
        .reported("spawned", expected.len())
        .iter()
        .map(|line| line["fields"]["role"].as_str().unwrap().to_owned())
        .collect();
    let roles: BTreeSet<String> = expected
        .iter()
        .map(|(role, _)| (*role).to_owned())
        .collect();
    assert_eq!(spawned, roles);
    for (role, named) in expected {
        let mut all = names(["control", "config", "metrics", "heartbeat"]);
        all.extend(named.iter().map(|&name| name.to_owned()));
        assert_eq!(handed(server, role), all, "{role}");
    }
}

#[test]
fn each_process_is_handed_exactly_its_named_descriptors() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_with_backup(dir.path(), "");
    each_was_handed(&server, &HANDED);
    succeeded(&ran(support::admin(dir.path())
        .arg("backup")
        .arg(dir.path().join("backup"))));
}

/// Waits until processes spawned as `role` reported themselves sandboxed
/// `count` times, each having taken its metrics page first.
fn sandboxed(server: &Server, role: &str, count: usize) {
    support::wait_for(
        || {
            server
                .lines
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line["role"] == role && line["fields"]["message"] == "sandboxed")
                .count()
                >= count
        },
        "sandboxed processes",
    );
}

#[test]
fn a_process_keeps_its_page_across_restarts_and_zeroes_its_gauges_as_it_takes_it() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    sandboxed(&server, "indexer", 1);
    let page = page_of(&server, "indexer");
    let writer = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&page)
        .unwrap();
    let writer = MetricsPage::map(&writer, &TABLE).unwrap();
    let reader = ReadOnlyPage::map(std::fs::File::open(&page).unwrap(), &TABLE).unwrap();
    let (counter, gauge) = (
        table::EXITS.at(table::Process::Indexer),
        table::RUNNING.at(table::Process::Indexer),
    );
    writer.add(counter, 5);
    writer.set(gauge, 7);
    assert_eq!((reader.counter(counter), reader.gauge(gauge)), (5, 7));

    signal(server.pid_of("indexer"), Signal::KILL);
    sandboxed(&server, "indexer", 2);
    assert_eq!((reader.counter(counter), reader.gauge(gauge)), (5, 0));
}

/// Maps read-only the starter's own metrics page, once a server started
/// without a backup socket has spawned each of its processes: of the
/// starter's memfds of a page's size, the one it handed none of them.
fn starter_page(server: &Server) -> ReadOnlyPage {
    let roles: Vec<&str> = HANDED
        .iter()
        .map(|&(role, _)| role)
        .filter(|&role| role != "backup")
        .collect();
    server.reported("spawned", roles.len());
    let handed: BTreeSet<String> = roles.iter().map(|role| page_of(server, role)).collect();
    let fds = format!("/proc/{}/fd", server.starter.id());
    let pages: Vec<String> = std::fs::read_dir(&fds)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            std::fs::read_link(path)
                .is_ok_and(|target| target.to_string_lossy().starts_with("/memfd:taipe-table"))
                && std::fs::metadata(path)
                    .is_ok_and(|page| page.len() == (TABLE.slots() * 8) as u64)
        })
        .map(|path| path.display().to_string())
        .filter(|path| !handed.contains(path))
        .collect();
    assert_eq!(pages.len(), 1, "{pages:?}");
    ReadOnlyPage::map(std::fs::File::open(&pages[0]).unwrap(), &TABLE).unwrap()
}

#[test]
fn the_starters_page_shows_each_start_and_exit_of_a_process() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let before = jiff::Timestamp::now().as_second();
    let server = Server::start(dir.path(), "");
    let page = starter_page(&server);
    sandboxed(&server, "indexer", 1);
    signal(server.pid_of("indexer"), Signal::KILL);
    sandboxed(&server, "indexer", 2);
    let after = jiff::Timestamp::now().as_second();

    let indexer = table::Process::Indexer;
    assert_eq!(page.counter(table::STARTS.at(indexer)), 2);
    assert_eq!(page.gauge(table::RUNNING.at(indexer)), 1);
    let started = page.gauge(table::START_TIMESTAMP.at(indexer));
    assert!((before..=after).contains(&i64::try_from(started).unwrap()));
    assert_eq!(page.counter(table::EXITS.at(indexer)), 1);
    let reasons = [
        table::ExitReason::Code,
        table::ExitReason::Sandbox,
        table::ExitReason::Oom,
        table::ExitReason::Signal,
    ];
    let failed = reasons.map(|reason| page.counter(table::EXITS_FAILED.at((indexer, reason))));
    let last = reasons.map(|reason| page.gauge(table::LAST_EXIT_FAILED.at((indexer, reason))));
    assert_eq!((failed, last), ([0, 0, 0, 1], [0, 0, 0, 1]));

    let admin = table::Process::Admin;
    assert_eq!(page.counter(table::STARTS.at(admin)), 1);
    assert_eq!(page.gauge(table::RUNNING.at(admin)), 1);
    assert_eq!(page.counter(table::EXITS.at(admin)), 0);
    let backup = table::Process::Backup;
    assert_eq!(page.counter(table::STARTS.at(backup)), 0);
}

#[test]
fn the_starter_reports_its_executables_digest_the_version_and_the_build_label() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "[starter]\nbuild_label = \"r1 \\\"rc\\\"\"\n");
    let build = server.reported("build", 1);
    let expected = Sha256::digest(std::fs::read(support::BIN).unwrap());
    assert_eq!(build[0]["fields"]["sha256"], hex::encode(expected));
    assert_eq!(build[0]["fields"]["version"], taipe_core::VERSION);
    assert_eq!(build[0]["fields"]["label"], "r1 \"rc\"");
    assert_eq!(build[0]["role"], "starter");
}

#[test]
fn without_a_backup_socket_the_ingest_worker_has_no_backup_channel() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start(dir.path(), "");
    let mut expected: Vec<(&str, &[&str])> = HANDED
        .into_iter()
        .filter(|&(role, _)| role != "backup")
        .collect();
    expected[0].1 = &[
        "front",
        "voucher-key",
        "connection-key-root",
        "topic-manifest",
        "topic-metrics",
    ];
    each_was_handed(&server, &expected);
}

#[test]
fn in_restore_mode_each_process_is_handed_exactly_its_named_descriptors() {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    each_was_handed(
        &server,
        &[
            (
                "ingest-worker",
                &["backup", "topic-manifest", "topic-metrics"],
            ),
            ("backup", &["listener", "worker"]),
            ("indexer", &["topic-manifest", "topic-metrics"]),
            ("verifier", &[]),
            ("admin", &["listener"]),
        ],
    );
}

const RULES_FILE: &str = "rules_file = \"rules.toml\"\n";

/// Writes a file of one rule to `rules.toml` in `dir`, where the
/// configuration [`RULES_FILE`] adds names it.
fn write_rules_file(dir: &Path) {
    std::fs::write(
        dir.join("rules.toml"),
        "[[rules]]\nid = \"file-token\"\nregex = \"FILE[A-Z]{8,32}\"\n",
    )
    .unwrap();
}

#[test]
fn only_the_ingest_worker_is_handed_the_rules_file() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    write_rules_file(dir.path());
    let server = Server::start_with_backup(dir.path(), RULES_FILE);
    let mut expected = HANDED;
    expected[0].1 = &[
        "front",
        "voucher-key",
        "connection-key-root",
        "backup",
        "rules",
        "topic-manifest",
        "topic-metrics",
    ];
    each_was_handed(&server, &expected);
    server.reported("serving", 2);
}

#[test]
fn in_restore_mode_only_the_ingest_worker_is_handed_the_rules_file() {
    let dir = TempDir::new().unwrap();
    write_rules_file(dir.path());
    let server = Server::start_restoring(dir.path(), RULES_FILE);
    each_was_handed(
        &server,
        &[
            (
                "ingest-worker",
                &["backup", "rules", "topic-manifest", "topic-metrics"],
            ),
            ("backup", &["listener", "worker"]),
            ("indexer", &["topic-manifest", "topic-metrics"]),
            ("verifier", &[]),
            ("admin", &["listener"]),
        ],
    );
}

#[test]
fn a_rules_file_refused_stops_the_starter_before_any_process_naming_it() {
    let refused = [
        None,
        Some("rules =\n"),
        Some("[[rules]]\nid = \"short\"\nregex = \"FILEab\"\n"),
    ];
    for file in refused {
        let dir = TempDir::new().unwrap();
        std::fs::create_dir(dir.path().join("data")).unwrap();
        if let Some(file) = file {
            std::fs::write(dir.path().join("rules.toml"), file).unwrap();
        }
        let server = Server::start(dir.path(), RULES_FILE);
        let error = server.error_of("the server did not start");
        let named = dir.path().join("rules.toml").display().to_string();
        assert!(error.contains(&named), "{file:?}: {error}");
        let lines = server.lines.lock().unwrap().clone();
        assert!(!server.wait().success());
        assert!(
            lines
                .iter()
                .all(|line| line["fields"]["message"] != "spawned"),
            "{lines:#?}"
        );
        assert_eq!(
            std::fs::read_dir(dir.path().join("data")).unwrap().count(),
            0,
            "{file:?}"
        );
    }
}

#[test]
fn a_backup_socket_handed_over_puts_the_backup_server_in_the_ingest_group() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let networked = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let local = ["admin.sock", "backup.sock"]
        .map(|name| UnixListener::bind(dir.path().join(name)).unwrap());
    let handed_over = consecutive(&[&networked[0], &networked[1], &local[0], &local[1]]);
    let server = Server::start_with(dir.path(), "", Some(handed_over));
    server.reported("spawned", 12);
    assert!(handed(&server, "ingest-worker").contains("backup"));
    assert_eq!(
        handed(&server, "backup"),
        names([
            "control",
            "config",
            "metrics",
            "heartbeat",
            "listener",
            "worker"
        ])
    );
    signal(server.pid_of("backup"), Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "ingest");
}

#[test]
fn the_backup_server_and_the_ingest_processes_restart_together() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_with_backup(dir.path(), "");
    server.reported("spawned", 12);
    let (worker, front) = (
        server.pid_of("ingest-worker"),
        server.pid_of("ingest-front"),
    );
    signal(server.pid_of("backup"), Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "ingest");
    server.reported("spawned", 17);
    assert_ne!(server.pid_of("ingest-worker"), worker);
    assert_ne!(server.pid_of("ingest-front"), front);

    let backup = server.pid_of("backup");
    signal(server.pid_of("ingest-front"), Signal::KILL);
    let restarting = server.reported("restarting", 2);
    assert_eq!(restarting[1]["fields"]["group"], "ingest");
    server.reported("spawned", 22);
    assert_ne!(server.pid_of("backup"), backup);
}

#[test]
fn in_restore_mode_the_backup_server_restarts_with_the_ingest_worker() {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    server.reported("spawned", 5);
    let worker = server.pid_of("ingest-worker");
    signal(server.pid_of("backup"), Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "ingest");
    server.reported("spawned", 7);
    assert_ne!(server.pid_of("ingest-worker"), worker);
}

/// Returns, from the reports after the starter began to stop, each
/// `asked to stop` and `exited` as the message and the role.
fn stopped_in_turn(lines: &[serde_json::Value]) -> Vec<(String, String)> {
    lines
        .iter()
        .skip_while(|line| line["fields"]["message"] != "stopping")
        .filter(|line| {
            line["fields"]["message"] == "asked to stop" || line["fields"]["message"] == "exited"
        })
        .map(|line| {
            (
                line["fields"]["message"].as_str().unwrap().to_owned(),
                line["fields"]["role"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Stops `server` with SIGTERM, and returns its reports once it stopped.
fn stop_and_wait(server: Server) -> Vec<serde_json::Value> {
    let starter = i32::try_from(server.starter.id()).unwrap();
    signal(starter, Signal::TERM);
    let lines = Arc::clone(&server.lines);
    assert!(server.wait().success());
    lines.lock().unwrap().clone()
}

#[compio::test]
async fn the_backup_server_is_asked_to_stop_once_the_ingest_front_is_down() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start_with_backup(dir.path(), "");
    let _connected = Collector::connect(&server).await;
    let turns = stopped_in_turn(&stop_and_wait(server));
    let at = |message: &str, role: &str| {
        turns
            .iter()
            .position(|(said, by)| said == message && by == role)
            .unwrap_or_else(|| panic!("no {message} of {role} in {turns:?}"))
    };
    assert!(
        at("asked to stop", "ingest-front") < at("exited", "ingest-front"),
        "{turns:?}"
    );
    assert!(
        at("exited", "ingest-front") < at("asked to stop", "backup"),
        "{turns:?}"
    );
    assert!(
        !turns
            .iter()
            .any(|(said, by)| said == "asked to stop" && by == "ingest-worker"),
        "{turns:?}"
    );
}

#[test]
fn in_restore_mode_the_ingest_worker_ends_with_the_backup_servers_channel() {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    server.reported("spawned", 5);
    server.reported("sandboxed", 5);
    let turns = stopped_in_turn(&stop_and_wait(server));
    let has =
        |message: &str, role: &str| turns.iter().any(|(said, by)| said == message && by == role);
    assert!(has("asked to stop", "backup"), "{turns:?}");
    assert!(!has("asked to stop", "ingest-worker"), "{turns:?}");
    assert!(has("exited", "ingest-worker"), "{turns:?}");
}

#[test]
fn a_stop_while_the_ingest_group_waits_to_restart_ends_at_once() {
    const KILLS: usize = 16;
    const LONG: Duration = Duration::from_secs(10);
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_with_backup(dir.path(), "");
    server.reported("spawned", 12);
    let fronts = || {
        server
            .lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| spawned_as(line, "ingest-front"))
            .count()
    };
    let mut shorter = Vec::new();
    let after = loop {
        assert!(
            shorter.len() < KILLS,
            "no restart wait of {LONG:?} or more in {KILLS} kills: {shorter:?}"
        );
        let spawned = fronts();
        signal(server.pid_of("ingest-front"), Signal::KILL);
        let restarting = server.reported("restarting", shorter.len() + 1);
        let after = drawn_wait(restarting.last().unwrap());
        if after >= LONG {
            break after;
        }
        shorter.push(after);
        wait_for(|| fronts() > spawned, "respawned ingest front");
    };
    let began = SystemClock.now();
    let lines = stop_and_wait(server);
    let took = SystemClock.now() - began;
    assert!(
        took + Duration::from_secs(5) < after,
        "stopped in {took:?} with a restart due after {after:?}"
    );
    let restarting = lines
        .iter()
        .rposition(|line| line["fields"]["message"] == "restarting")
        .unwrap();
    assert!(
        !lines[restarting..]
            .iter()
            .any(|line| spawned_as(line, "ingest-front")),
        "{:#?}",
        &lines[restarting..]
    );
}

fn spawned_as(line: &serde_json::Value, role: &str) -> bool {
    line["fields"]["message"] == "spawned" && line["fields"]["role"] == role
}

/// Returns the wait a "restarting" report names in `after`, as `Duration`'s
/// `Debug` writes it.
fn drawn_wait(restarting: &serde_json::Value) -> Duration {
    let after = restarting["fields"]["after"].as_str().unwrap();
    let (number, unit) = [("ns", 1e-9), ("µs", 1e-6), ("ms", 1e-3), ("s", 1.0)]
        .into_iter()
        .find_map(|(suffix, unit)| after.strip_suffix(suffix).map(|number| (number, unit)))
        .unwrap_or_else(|| panic!("no unit in {after:?}"));
    Duration::from_secs_f64(number.parse::<f64>().unwrap() * unit)
}

/// Returns the cursor of the next-page command `out` ends with, and that
/// command's words but the program's name.
fn next_page(out: &str) -> (String, Vec<String>) {
    let command = out
        .lines()
        .find_map(|line| line.strip_prefix("-- next: taipe "))
        .unwrap_or_else(|| panic!("no next page: {out}"));
    let words: Vec<String> = command.split(' ').map(str::to_owned).collect();
    let cursor = words.last().unwrap().clone();
    (cursor, words)
}

#[compio::test]
async fn a_cursor_pages_its_own_search_alone_and_not_past_a_restart() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), "");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    cli(&socket, &["topic", "create", "work"]);
    let writer: serde_json::Value = serde_json::from_str(&cli(
        &socket,
        &["identity", "issue", "laptop", "--write", "work"],
    ))
    .unwrap();
    let reader = cli(
        &socket,
        &["identity", "issue", "agent", "--allow", "work=read,search"],
    );
    let credential = dir.path().join("agent.json");
    std::fs::write(&credential, reader).unwrap();
    let private = <[u8; 32]>::from_hex(writer["private_key"].as_str().unwrap()).unwrap();
    let mut collector = Collector::connect_as(&server, &private).await;
    let mut head = log::Head::empty(0);
    for (uuid, ts, text) in [
        ("u-1", "2026-11-09T10:00:00Z", "build one"),
        ("u-2", "2026-11-09T10:01:00Z", "build two"),
        ("u-3", "2026-11-09T10:02:00Z", "build three"),
    ] {
        head = collector.append(head, &prompt(uuid, ts, text)).await;
    }
    collector.finish().await;
    let address = server.address("query");
    let mut dial = Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: std::sync::Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(taipe_core::clock::SystemClock),
        },
        &credential,
    );
    let deadline = SystemClock.now() + WITHIN;
    while !query_cli(&mut dial, &["search", "three"])
        .1
        .contains("three")
    {
        assert!(
            SystemClock.now() < deadline,
            "the last line was never indexed"
        );
        thread::sleep(Duration::from_millis(100));
    }
    let run = |dial: &mut Polling, words: &[String]| {
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        query_cli(dial, &words)
    };
    let stale = "this cursor no longer works";

    let since = ["--since", "2026-11-09T10:01Z"];
    let first_page: Vec<&str> = ["search", "build", "--order", "oldest", "--limit", "1"]
        .into_iter()
        .chain(since)
        .collect();
    let (ok, first, err) = query_cli(&mut dial, &first_page);
    assert!(ok, "{err}");
    assert!(first.contains("]] two"), "{first}");
    let (cursor, words) = next_page(&first);
    let (ok, again, err) = query_cli(&mut dial, &first_page);
    assert!(ok, "{err}");
    assert_ne!(
        next_page(&again).0,
        cursor,
        "one page's cursors share a nonce"
    );
    assert!(!words.iter().any(|word| word == "--since"), "{words:?}");
    let (ok, second, err) = run(&mut dial, &words);
    assert!(ok, "{err}");
    assert!(second.contains("]] three"), "{second}");
    let with_since: Vec<&str> = ["search", "build", "--order", "oldest", "--cursor", &cursor]
        .into_iter()
        .chain(since)
        .collect();
    let with_since = [&["--topic", dial.topic.as_str()], &with_since[..]].concat();
    let parsed = taipe::args::parse("taipe", &with_since).unwrap();
    let refused = parsed.command.request(
        jiff::Timestamp::now(),
        &taipe::Invocation {
            program: "taipe".to_owned(),
            config: None,
            topic: parsed.topic,
        },
    );
    assert!(refused.is_err(), "{refused:?}");

    let (ok, json, err) = query_cli(
        &mut dial,
        &[
            "search", "build", "--order", "oldest", "--limit", "2", "--json", "--cursor", &cursor,
        ],
    );
    assert!(ok, "{err}");
    assert!(
        json.contains("build three") && !json.contains("build one"),
        "{json}"
    );
    let (ok, _, err) = query_cli(
        &mut dial,
        &["search", "two", "--order", "oldest", "--cursor", &cursor],
    );
    assert!(!ok && err.contains(stale), "{err}");
    let mut edited: Vec<char> = cursor.chars().collect();
    edited[40] = if edited[40] == 'A' { 'B' } else { 'A' };
    let edited: String = edited.into_iter().collect();
    let (ok, _, err) = query_cli(
        &mut dial,
        &["search", "build", "--order", "oldest", "--cursor", &edited],
    );
    assert!(!ok && err.contains(stale), "{err}");

    let (ok, listed, err) = query_cli(&mut dial, &["sessions"]);
    assert!(ok, "{err}");
    let handle = listed
        .lines()
        .next()
        .unwrap_or_else(|| panic!("{listed}"))
        .to_owned();
    let (ok, page, err) = query_cli(&mut dial, &["session", &handle[..3], "--limit", "1"]);
    assert!(ok, "{err}");
    let (cursor, _) = next_page(&page);
    let (ok, page, err) = query_cli(
        &mut dial,
        &["session", &handle, "--limit", "1", "--cursor", &cursor],
    );
    assert!(ok, "{err}");
    assert!(page.contains("build two"), "{page}");

    signal(server.pid_of("query-worker"), Signal::KILL);
    server.reported("restarting", 1);
    let deadline = SystemClock.now() + WITHIN;
    loop {
        let (ok, _, err) = run(&mut dial, &words);
        if err.contains(stale) {
            assert!(!ok);
            break;
        }
        assert!(SystemClock.now() < deadline, "{ok} {err}");
        thread::sleep(Duration::from_millis(100));
    }
}

/// Returns the datagrams `socket` receives, up to and with the first that
/// `last` holds, each within [`WITHIN`] and at most 100.
fn notified_until(socket: &UnixDatagram, last: impl Fn(&str) -> bool) -> Vec<String> {
    let mut notified = Vec::new();
    let mut buffer = [0; 4096];
    for _ in 0..100 {
        let read = socket.recv(&mut buffer).expect("a notice within the wait");
        let notice = String::from_utf8(buffer[..read].to_vec()).unwrap();
        let done = last(&notice);
        notified.push(notice);
        if done {
            return notified;
        }
    }
    panic!("no such notice in {notified:?}");
}

#[test]
fn each_process_runs_no_more_threads_than_its_limit() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("notify.sock");
    let socket = UnixDatagram::bind(&path).unwrap();
    socket.set_read_timeout(Some(WITHIN)).unwrap();
    let extra = "[starter]\ncgroups = \"off\"\n[query.worker]\nlanes = 3\n";
    let server = Server::start_notifying_with_backup(dir.path(), extra, &path);
    notified_until(&socket, |notice| notice.contains("READY=1"));

    let config: ServerConfig =
        toml::from_str(&std::fs::read_to_string(dir.path().join("server.toml")).unwrap()).unwrap();
    let starter = server.starter.id();
    let children =
        std::fs::read_to_string(format!("/proc/{starter}/task/{starter}/children")).unwrap();
    let mut threads = HashMap::new();
    for pid in children.split_whitespace() {
        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap();
        let args: Vec<&[u8]> = cmdline.split(|&byte| byte == 0).collect();
        let process: Process = std::str::from_utf8(args[2]).unwrap().parse().unwrap();
        let count = std::fs::read_dir(format!("/proc/{pid}/task"))
            .unwrap()
            .count();
        threads.insert(process, u64::try_from(count).unwrap());
    }
    assert_eq!(threads.len(), Process::VARIANTS.len(), "{threads:?}");
    let own = std::fs::read_dir(format!("/proc/{starter}/task")).unwrap();
    assert_eq!(own.count(), 1, "the starter runs one thread");
    let headroom = 4;
    for (process, count) in threads {
        let limit = process.max_threads(&config);
        if matches!(process, Process::IngestFront | Process::QueryFront) {
            assert!(
                count <= limit,
                "{process:?} runs {count} threads, past {limit}"
            );
        } else {
            assert_eq!(count, limit - headroom, "{process:?}");
        }
    }
}

#[test]
fn the_starter_tells_systemd_once_every_process_served_and_which_serve_after() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("notify.sock");
    let socket = UnixDatagram::bind(&path).unwrap();
    socket.set_read_timeout(Some(WITHIN)).unwrap();
    let server = Server::start_notifying(dir.path(), "[starter]\ncgroups = \"off\"\n", &path);

    let before = notified_until(&socket, |notice| notice.contains("READY=1"));
    assert!(
        before[..before.len() - 1]
            .iter()
            .all(|notice| notice.starts_with("STATUS=not serving: "))
    );
    assert_eq!(
        before.last().unwrap(),
        "READY=1\nSTATUS=every process serves\n"
    );
    let spawned: BTreeSet<String> = server
        .reported("spawned", 12)
        .iter()
        .map(|line| line["fields"]["role"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(spawned.len(), 12, "{spawned:?}");
    for role in &spawned {
        let environment = server.environment(role);
        assert!(
            !environment
                .iter()
                .any(|var| var.starts_with("NOTIFY_SOCKET=")),
            "{role}: {environment:?}"
        );
    }

    signal(server.pid_of("indexer"), Signal::KILL);
    let after = notified_until(&socket, |notice| notice == "STATUS=every process serves\n");
    assert_eq!(after[0], "STATUS=not serving: indexer\n");

    signal(server.starter.id().cast_signed(), Signal::TERM);
    let stopping = notified_until(&socket, |notice| notice.contains("stopping"));
    assert!(server.wait().success());
    socket.set_nonblocking(true).unwrap();
    let mut buffer = [0; 4096];
    assert!(socket.recv(&mut buffer).is_err(), "a notice after stopping");
    assert_eq!(stopping.last().unwrap(), "STATUS=stopping\n");
    assert!(
        after
            .iter()
            .chain(&stopping)
            .all(|notice| !notice.contains("READY=1")),
        "{after:?} {stopping:?}"
    );
}

#[test]
fn a_notify_socket_nothing_listens_on_is_reported_and_the_server_serves() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nothing.sock");
    let mut server = Server::start_notifying(dir.path(), "[starter]\ncgroups = \"off\"\n", &path);

    let reported = server.reported("cannot notify systemd", 1);
    assert_eq!(reported[0]["role"], "starter", "{}", reported[0]);
    assert!(
        reported[0]["fields"]["error"].is_string(),
        "{}",
        reported[0]
    );
    let created = ran(support::admin(dir.path()).args(["topic", "create", "agents"]));
    succeeded(&created);
    assert_eq!(server.starter.try_wait().unwrap(), None);
}

/// Returns what the starter reported on refusing to start on `dir`, in
/// restore mode if `restore`, once it has stopped having started no process.
fn refused(dir: &Path, restore: bool) -> String {
    refusal(if restore {
        Server::start_restoring(dir, "")
    } else {
        Server::start(dir, "")
    })
}

/// Returns what `server` reported on refusing to start, once it has stopped
/// having started no process.
fn refusal(server: Server) -> String {
    let error = server.error_of("the server did not start");
    let lines = Arc::clone(&server.lines);
    assert!(!server.wait().success());
    let spawned = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line["fields"]["message"] == "spawned")
        .count();
    assert_eq!(spawned, 0, "{error}");
    error
}

/// Starts the server on `dir`, in restore mode if `restore`, until it has
/// started a process, and returns what its data directory then holds.
fn accepted(dir: &Path, restore: bool) -> Vec<String> {
    let server = if restore {
        Server::start_restoring(dir, "")
    } else {
        Server::start(dir, "")
    };
    server.reported("spawned", 1);
    let data = dir.join("data");
    assert_eq!(std::fs::read(format_path(&data)).unwrap(), b"1\n");
    let mut held: Vec<_> = std::fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    held.sort();
    held
}

#[test]
fn a_missing_or_empty_data_directory_gets_its_format_in_either_mode() {
    for restore in [false, true] {
        let missing = TempDir::new().unwrap();
        let held = accepted(missing.path(), restore);
        assert!(held.contains(&"format".to_owned()), "{held:?}");
        assert!(!held.contains(&".format".to_owned()), "{held:?}");

        let empty = TempDir::new().unwrap();
        std::fs::create_dir(empty.path().join("data")).unwrap();
        let held = accepted(empty.path(), restore);
        assert!(held.contains(&"format".to_owned()), "{held:?}");
        assert!(!held.contains(&".format".to_owned()), "{held:?}");
    }
}

#[test]
fn a_data_directory_of_another_format_is_refused_before_anything_is_made() {
    for (restore, version) in [(false, "2"), (true, "2"), (false, "0")] {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(format_path(&data), format!("{version}\n")).unwrap();
        let error = refused(dir.path(), restore);
        assert!(error.contains(&data.display().to_string()), "{error}");
        assert!(error.contains(&format!("of format {version},")), "{error}");
        assert!(error.contains("reads format 1"), "{error}");
        let held: Vec<_> = std::fs::read_dir(&data)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(held, ["format"]);
    }
}

#[test]
fn restore_mode_on_data_of_another_format_names_both_formats() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    taipe_sqlite::Trees::of(&data).create().unwrap();
    std::fs::write(format_path(&data), "2\n").unwrap();
    let error = refused(dir.path(), true);
    assert!(error.contains("of format 2,"), "{error}");
    assert!(error.contains("reads format 1"), "{error}");
}

#[test]
fn a_data_directory_that_cannot_be_listed_is_refused_naming_it() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    std::fs::write(&data, b"").unwrap();
    let error = refused(dir.path(), false);
    assert!(
        error.contains(&format!(
            "cannot list the data directory {}",
            data.display()
        )),
        "{error}"
    );
}

#[test]
fn a_data_directory_that_cannot_be_made_is_refused_naming_it() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    std::os::unix::fs::symlink(dir.path().join("nowhere"), &data).unwrap();
    let error = refused(dir.path(), false);
    assert!(
        error.contains(&format!(
            "cannot write the data directory's format at {}:",
            data.display()
        )),
        "{error}"
    );
}

#[test]
fn a_staged_format_that_cannot_be_written_is_refused_naming_it() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    let staged = staged_format_path(&data);
    std::fs::create_dir_all(&staged).unwrap();
    let error = refused(dir.path(), false);
    assert!(
        error.contains(&format!(
            "cannot write the data directory's format at {}:",
            staged.display()
        )),
        "{error}"
    );
    assert!(!format_path(&data).exists());
}

#[test]
fn a_format_of_the_longest_version_read_names_it() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    let version = format!("1{}", "0".repeat(62));
    support::write_format(&data);
    std::fs::write(format_path(&data), format!("{version}\n")).unwrap();
    let error = refused(dir.path(), false);
    assert!(error.contains(&format!("of format {version},")), "{error}");
}

#[test]
fn a_data_directory_with_trees_and_no_format_is_refused_in_either_mode() {
    for restore in [false, true] {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        taipe_sqlite::Trees::of(&data).create().unwrap();
        let error = refused(dir.path(), restore);
        assert!(error.contains("holds something and no `format`"), "{error}");
        assert!(error.contains("reads format 1"), "{error}");
        assert!(!format_path(&data).exists());
    }
}

#[test]
fn a_format_that_holds_no_version_is_refused_quoting_what_it_holds() {
    let long = format!("1{}\n", "0".repeat(63));
    let long_quoted = format!("\"1{}...\"", "0".repeat(63));
    for (held, quoted) in [
        ("1", "\"1\""),
        ("01\n", "\"01\\n\""),
        ("", "\"\""),
        ("\n", "\"\\n\""),
        ("1\r\n", "\"1\\r\\n\""),
        ("1\n\n", "\"1\\n\\n\""),
        (long.as_str(), long_quoted.as_str()),
    ] {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        support::write_format(&data);
        std::fs::write(format_path(&data), held).unwrap();
        let error = refused(dir.path(), false);
        assert!(
            error.contains(&format!("holds no format version but {quoted},")),
            "{held:?}: {error}"
        );
        assert!(error.contains("reads format 1"), "{error}");
    }
}

#[test]
fn a_format_of_the_longest_quoted_length_that_holds_no_version_is_quoted_whole() {
    let held = format!("1{}", "0".repeat(63));
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    support::write_format(&data);
    std::fs::write(format_path(&data), &held).unwrap();
    let error = refused(dir.path(), false);
    assert!(
        error.contains(&format!("holds no format version but \"{held}\",")),
        "{error}"
    );
    assert!(error.contains("reads format 1"), "{error}");
}

#[test]
fn a_format_that_cannot_be_read_is_refused_naming_the_version_read() {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(format_path(&data)).unwrap();
    let error = refused(dir.path(), false);
    assert!(error.contains("cannot read"), "{error}");
    assert!(error.contains("reads format 1"), "{error}");
}

#[test]
fn a_staged_format_left_by_a_start_cut_short_is_replaced_in_either_mode() {
    for restore in [false, true] {
        for staged in ["", "1", "1\n\n\n\n"] {
            let dir = TempDir::new().unwrap();
            let data = dir.path().join("data");
            std::fs::create_dir(&data).unwrap();
            std::fs::write(staged_format_path(&data), staged).unwrap();
            let held = accepted(dir.path(), restore);
            assert!(
                !held.contains(&".format".to_owned()),
                "{staged:?}: {held:?}"
            );
        }
    }
}

#[test]
fn a_format_written_before_the_trees_is_accepted_in_either_mode() {
    for restore in [false, true] {
        let dir = TempDir::new().unwrap();
        support::write_format(&dir.path().join("data"));
        let held = accepted(dir.path(), restore);
        for tree in ["control", "indexes", "logs"] {
            assert!(held.contains(&tree.to_owned()), "{held:?}");
        }
    }
}

/// Starts the server by `start` in a directory whose data directory is
/// missing, then in one whose data directory is empty, and returns what
/// each refusal said, having held that it left the data directory as it
/// was.
fn refused_leaving_data(start: impl Fn(&Path) -> Server) -> [String; 2] {
    [false, true].map(|empty| {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        if empty {
            std::fs::create_dir(&data).unwrap();
        }
        let error = refusal(start(dir.path()));
        if empty {
            assert_eq!(std::fs::read_dir(&data).unwrap().count(), 0, "{error}");
        } else {
            assert!(!data.exists(), "{error}");
        }
        error
    })
}

/// Starts the server in `dir` with a backup socket, configured with `extra`
/// besides, in restore mode if `restore`.
fn start_in(dir: &Path, restore: bool, extra: &str) -> Server {
    if restore {
        Server::start_restoring(dir, extra)
    } else {
        Server::start_with_backup(dir, extra)
    }
}

#[test]
fn a_start_refused_for_its_sockets_leaves_the_data_directory_as_it_was_in_either_mode() {
    for restore in [false, true] {
        for socket in ["admin", "backup"] {
            for error in refused_leaving_data(|dir| {
                std::fs::create_dir(dir.join(format!("{socket}.sock"))).unwrap();
                start_in(dir, restore, "")
            }) {
                assert!(
                    error.contains(&format!("cannot listen for {socket}:")),
                    "{error}"
                );
            }
        }
    }
    for error in refused_leaving_data(|dir| Server::start_restoring_listening(dir, "", "")) {
        assert!(error.contains("nothing to listen on for backup"), "{error}");
    }
    for restore in [false, true] {
        for error in refused_leaving_data(|dir| {
            let metrics = dir.join("metrics.sock");
            std::fs::create_dir(&metrics).unwrap();
            if restore {
                let listening = format!(
                    "backup = \"{}\"\nmetrics = \"{}\"\n",
                    dir.join("backup.sock").display(),
                    metrics.display()
                );
                Server::start_restoring_listening(dir, &listening, "")
            } else {
                Server::start_with_metrics(dir, "")
            }
        }) {
            assert!(error.contains("cannot listen for metrics:"), "{error}");
        }
    }
}

#[test]
fn a_start_refused_for_its_network_listeners_leaves_the_data_directory_as_it_was() {
    for error in refused_leaving_data(|dir| {
        let ingest = TcpListener::bind("127.0.0.1:0").unwrap();
        Server::start_with(dir, "", Some(consecutive(&[&ingest])))
    }) {
        assert!(error.contains("nothing to listen on for query"), "{error}");
    }
    for error in refused_leaving_data(|dir| {
        let local = UnixListener::bind(dir.join("handed.sock")).unwrap();
        Server::start_with(dir, "", Some(consecutive(&[&local])))
    }) {
        assert!(
            error.contains("descriptor ingest is not a listening TCP socket"),
            "{error}"
        );
    }
}

#[test]
fn a_start_refused_for_its_key_leaves_the_data_directory_as_it_was_in_either_mode() {
    for restore in [false, true] {
        for error in refused_leaving_data(|dir| {
            let key = dir.join("server.key");
            std::fs::write(&key, [7; 31]).unwrap();
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
            start_in(dir, restore, "")
        }) {
            assert!(error.contains("must be a file of 32 bytes"), "{error}");
        }
    }
}

#[test]
fn a_start_refused_for_its_limits_leaves_the_data_directory_as_it_was_in_either_mode() {
    for restore in [false, true] {
        for error in
            refused_leaving_data(|dir| start_in(dir, restore, "[starter]\ncgroups = \"require\"\n"))
        {
            assert!(not_the_servers(&error), "{error}");
        }
        for error in
            refused_leaving_data(|dir| start_in(dir, restore, "[resources]\nmemory = 268435456\n"))
        {
            assert!(error.contains("is below the"), "{error}");
        }
    }
}

#[test]
fn a_start_refused_for_its_rules_file_leaves_the_data_directory_as_it_was_in_either_mode() {
    for restore in [false, true] {
        for error in
            refused_leaving_data(|dir| start_in(dir, restore, "rules_file = \"missing.toml\"\n"))
        {
            assert!(error.contains("missing.toml"), "{error}");
        }
    }
}

#[test]
fn a_socket_path_in_the_data_directory_is_refused_naming_its_key_in_either_mode() {
    for restore in [false, true] {
        for error in refused_leaving_data(|dir| {
            let listening = format!(
                "backup = \"{}\"\n",
                dir.join("data").join("backup.sock").display()
            );
            if restore {
                Server::start_restoring_listening(dir, &listening, "")
            } else {
                Server::start_listening(dir, &listening, "")
            }
        }) {
            assert!(
                error.contains("listen.backup must be a path outside data"),
                "{error}"
            );
            assert!(error.contains("/data/backup.sock is in it"), "{error}");
        }
    }
}

#[compio::test]
async fn process_reports_omit_redundant_process_spans_and_query_worker_keeps_lane() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let server = Server::start_at_level(dir.path(), "debug", "[verifier]\nevery = \"10ms\"\n");
    let socket = dir.path().join("admin.sock");
    support::wait_listening(&socket);
    let json = |out: String| -> serde_json::Value { serde_json::from_str(&out).unwrap() };
    let topic = json(cli(&socket, &["topic", "create", "work"]));
    let topic_id = topic["id"].as_str().unwrap().to_owned();
    let writer = json(cli(
        &socket,
        &["identity", "issue", "laptop", "--write", "work"],
    ));
    let reader = cli(
        &socket,
        &["identity", "issue", "agent", "--allow", "work=read,search"],
    );
    let credential = dir.path().join("agent.json");
    std::fs::write(&credential, reader).unwrap();

    let private = <[u8; 32]>::from_hex(writer["private_key"].as_str().unwrap()).unwrap();
    let mut collector = Collector::connect_as(&server, &private).await;
    let head = collector
        .append(
            log::Head::empty(0),
            &prompt("u-1", "2026-11-09T10:00:00Z", "hello world"),
        )
        .await;
    assert_eq!(head.seq, 1);
    collector.finish().await;

    server.reported("created the log", 1);
    server.reported("verified the index", 1);

    let address = server.address("query");
    let mut dial = Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: std::sync::Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(taipe_core::clock::SystemClock),
        },
        &credential,
    );
    let (ok, _, _) = query_cli(&mut dial, &["--topic", &topic_id, "show", "zzzzzzzz"]);
    assert!(!ok);
    let refused = server.reported("show refused", 1);
    let query_line = &refused[0];
    assert_eq!(query_line["role"], "query-worker", "{query_line}");
    assert_eq!(query_line["fields"]["topic"], topic_id, "{query_line}");
    let spans = query_line["spans"]
        .as_array()
        .unwrap_or_else(|| panic!("missing lane span: {query_line}"));
    assert!(
        spans
            .iter()
            .any(|span| span["name"] == "query" && span["lane"].is_u64()),
        "{query_line}"
    );
    assert!(
        !spans.iter().any(|span| span["name"] == "process"),
        "{query_line}"
    );

    let forbidden = [
        "process", "ingest", "admin", "backup", "metrics", "acl", "indexer", "verifier",
    ];
    let lines = server.lines.lock().unwrap().clone();
    for line in &lines {
        if let Some(span) = line.get("span") {
            let name = span["name"].as_str().unwrap_or("");
            assert!(!forbidden.contains(&name), "redundant span in {line}");
        }
        if let Some(spans) = line.get("spans").and_then(serde_json::Value::as_array) {
            for span in spans {
                let name = span["name"].as_str().unwrap_or("");
                assert!(!forbidden.contains(&name), "redundant span in {line}");
            }
        }
        let line_text = line.to_string();
        assert!(!line_text.contains("TopicId(["), "{line}");
        assert!(!line_text.contains("IdentityId(["), "{line}");
    }
}
