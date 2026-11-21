// Each test binary compiles this module and uses only part of it.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use curve25519_dalek::MontgomeryPoint;
use hex::FromHex;
use rustix::io::{FdFlags, fcntl_setfd};
use taipe_core::index::Timestamp;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Capabilities, Change, PublicKey, RegistryWrite};
use taipe_sqlite::SqliteRegistry;

pub const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");
pub const TOPIC: TopicId = TopicId([1; 16]);
pub const WRITER: IdentityId = IdentityId([7; 16]);
pub const WRITER_KEY: [u8; 32] = [7; 32];
pub const WITHIN: Duration = Duration::from_secs(20);

/// A server started from the binary, with what it reported so far.
pub struct Server {
    pub starter: Child,
    pub lines: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl Server {
    /// Returns the server's public key, as the ingest front reports it.
    pub fn public(&self) -> [u8; 32] {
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
    pub fn start(data: &Path, extra: &str) -> Self {
        Self::start_with(data, extra, None)
    }

    /// Starts the server as [`Self::start`] does, but handing it `activated`,
    /// an ingest and a query listener, as systemfd hands sockets over,
    /// rather than configuring where to listen.
    pub fn start_with(data: &Path, extra: &str, activated: Option<[TcpListener; 2]>) -> Self {
        Self::launch(data, "", extra, activated)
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

    fn launch(data: &Path, top: &str, extra: &str, activated: Option<[TcpListener; 2]>) -> Self {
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
                "data = \"{}\"\nkey = \"server.key\"\n{top}\n[log]\nformat = \"json\"\n\n\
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

    /// Waits for a report of `message` and returns its `error` field.
    pub fn error_of(&self, message: &str) -> String {
        let reported = self.reported(message, 1);
        reported[0]["fields"]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("no error in {}", reported[0]))
            .to_owned()
    }

    /// Returns the environment of the latest process spawned as `role`.
    pub fn environment(&self, role: &str) -> Vec<String> {
        let environ = std::fs::read(format!("/proc/{}/environ", self.pid_of(role))).unwrap();
        environ
            .split(|&byte| byte == 0)
            .map(|var| String::from_utf8_lossy(var).into_owned())
            .collect()
    }

    /// Returns the pid of the latest process spawned as `role`.
    pub fn pid_of(&self, role: &str) -> i32 {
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

    pub fn wait(mut self) -> ExitStatus {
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

pub fn register(data: &Path) {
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

/// Writes a server key to `path` as an operator does:
/// `head -c32 /dev/urandom > server.key`, readable by its owner alone.
pub fn write_key(path: &Path) {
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
