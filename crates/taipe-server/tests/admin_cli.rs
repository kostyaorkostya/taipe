//! The admin CLI against a stand-in admin server that answers as scripted.

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

use taipe_core::log::TopicId;
use taipe_core::registry::{Refusal, Topic, TopicState};
use taipe_wire::admin::{AdminAnswer, AdminServer, Failure};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

/// Serves one connection on `socket`, answering its first request with
/// `answer`, then hangs up without ending the connection as the protocol
/// does, as a server killed right after a change would.
fn answer_then_vanish(
    socket: &Path,
    answer: Result<AdminAnswer, Failure>,
) -> thread::JoinHandle<()> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut server = AdminServer::new();
        let mut chunk = vec![0; 1 << 16];
        let reply = loop {
            if let Some((_, reply)) = server.next_request().unwrap() {
                break reply;
            }
            let read = stream.read(&mut chunk).unwrap();
            server.push(&chunk[..read]);
        };
        server.answer(reply, answer);
        let mut out = Vec::new();
        server.drain_output(&mut out);
        stream.write_all(&out).unwrap();
    })
}

fn admin(socket: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .arg("admin")
        .arg("--socket")
        .arg(socket)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn an_answer_printed_stands_however_the_connection_ends() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Ok(AdminAnswer::Topic(Topic {
            id: TopicId([3; 16]),
            name: "work".into(),
            state: TopicState::Live,
        })),
    );
    let run = admin(&socket, &["topic", "create", "work"]);
    server.join().unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["name"], "work");
}

#[test]
fn a_refused_command_prints_nothing_and_says_why_on_stderr() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Err(Failure::Refused(Some(Refusal::TopicNameTaken))),
    );
    let run = admin(&socket, &["topic", "create", "work"]);
    server.join().unwrap();
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert_eq!(said.lines().count(), 1, "{said}");
    assert!(said.contains("another topic has this name"), "{said}");
}

#[test]
fn an_unreachable_socket_is_a_failure() {
    let dir = TempDir::new().unwrap();
    let run = admin(&dir.path().join("absent.sock"), &["topic", "list"]);
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(said.contains("absent.sock"), "{said}");
}
