use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use rustix::process::{Pid, Signal, kill_process};
use taipe_collector::Exit;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-collector");
const KEY: &str = "0707070707070707070707070707070707070707070707070707070707070707";

fn configure(dir: &Path, server: &str) -> PathBuf {
    fs::create_dir(dir.join("projects")).unwrap();
    fs::write(
        dir.join("collector.json"),
        format!(r#"{{"private_key":"{KEY}","server_key":"{KEY}"}}"#),
    )
    .unwrap();
    let config = dir.join("collector.toml");
    fs::write(
        &config,
        format!(
            "server = \"{server}\"\ncredential = \"collector.json\"\n\n[log]\nformat = \"json\"\n\n\
             [[root]]\nname = \"claude\"\npath = \"{}\"\nharness = \"claude-code-cli\"\n\
             transcripts = [\"**/*.jsonl\"]\n",
            dir.join("projects").display()
        ),
    )
    .unwrap();
    config
}

fn start(config: &Path) -> Child {
    Command::new(BIN)
        .arg("--config")
        .arg(config)
        .env_remove("CREDENTIALS_DIRECTORY")
        .spawn()
        .unwrap()
}

fn exited(mut child: Child, within: Duration) -> ExitStatus {
    let deadline = SystemClock.now() + within;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if SystemClock.now() > deadline {
            let _ = child.kill();
            panic!("the collector did not exit within {within:?}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn assert_exit(status: ExitStatus, exit: Exit) {
    assert_eq!(status.code(), Some(exit.status().into()), "{status}");
}

#[test]
fn a_configuration_refused_exits_with_its_own_status() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(&config, text.replace("[[root]]", "[[roots]]")).unwrap();
    let status = exited(start(&config), Duration::from_secs(10));
    assert_exit(status, Exit::Refused);
}

#[test]
fn a_root_without_a_pattern_or_with_one_that_does_not_parse_is_refused_at_start() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let text = fs::read_to_string(&config).unwrap();
    for patterns in [
        "",
        "transcripts = [\"a**/b\"]\nwrite_once = [\"**/*.txt\"]\n",
    ] {
        fs::write(
            &config,
            text.replace("transcripts = [\"**/*.jsonl\"]\n", patterns),
        )
        .unwrap();
        let status = exited(start(&config), Duration::from_secs(10));
        assert_exit(status, Exit::Refused);
    }
}

#[test]
fn a_command_line_refused_exits_as_a_configuration_refused() {
    let child = Command::new(BIN).arg("--confg").arg("x").spawn().unwrap();
    assert_exit(exited(child, Duration::from_secs(10)), Exit::Refused);
}

#[test]
fn a_credential_missing_exits_as_a_configuration_refused() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    fs::remove_file(dir.path().join("collector.json")).unwrap();
    let status = exited(start(&config), Duration::from_secs(10));
    assert_exit(status, Exit::Refused);
}

#[test]
fn a_signal_stops_a_collector_still_reaching_for_its_server() {
    let dir = TempDir::new().unwrap();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configure(dir.path(), &silent.local_addr().unwrap().to_string());
    let mut child = Command::new(BIN)
        .arg("--config")
        .arg(&config)
        .env_remove("CREDENTIALS_DIRECTORY")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let reports = BufReader::new(child.stderr.take().unwrap());
    let resolved = reports
        .lines()
        .map_while(Result::ok)
        .any(|line| line.contains("resolved the server"));
    assert!(resolved, "the collector ended before resolving its server");
    let pid = Pid::from_child(&child);
    kill_process(pid, Signal::TERM).unwrap();
    let status = exited(child, Duration::from_secs(5));
    assert_exit(status, Exit::Stopped);
}
