//! The `taipe` binary as an agent runs it: configuration, credential and
//! sandbox, against a server made of the wire's own server ends on the
//! loopback.

use std::env;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

use taipe_client::testing::{self, Request};
use taipe_core::index::{DocId, Kind, Printed, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::registry::PublicKey;
use taipe_core::search::{EntryRef, Hit, Page, Snippet};
use taipe_wire::noise::ServerKey;

const BIN: &str = env!("CARGO_BIN_EXE_taipe");
const PROFILE_VAR: &str = "LLVM_PROFILE_FILE";
const SERVER: [u8; 32] = [42; 32];

/// Answers every search on one connection with a hit holding `text`.
fn listen(text: &'static str) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        testing::serve(
            stream,
            &ServerKey::new(SERVER.into()),
            |request, queries| {
                let Request::Search { reply, .. } = request else {
                    panic!("only searches are sent");
                };
                reply.search(queries, Ok(page(text)));
            },
        );
    });
    address
}

fn page(text: &str) -> Page {
    let hit = Hit {
        doc: DocId { lsn: Lsn(4), n: 0 },
        entry: EntryRef {
            lsn: Lsn(4),
            topic_chain: Digest::of(b"four"),
        },
        reference: Printed("zyxwvuts".to_owned()),
        text: Digest::of(text.as_bytes()),
        len: text.len() as u64,
        truncated: false,
        ts: Some(Timestamp(0)),
        session: Some(Printed("0d54d8fc".to_owned())),
        subagent: None,
        kind: Kind::ToolOutput,
        tool: None,
        call: None,
        score: None,
        snippet: Snippet {
            text: text.to_owned(),
            start: 0,
            matches: Vec::new(),
        },
    };
    Page {
        hits: vec![hit],
        at: Lsn(4),
        next: None,
    }
}

/// Writes a configuration for `server` and its credential under `dir`.
fn configure(dir: &Path, server: &str, server_key: [u8; 32]) {
    let credential = serde_json::json!({
        "identity": { "name": "cli" },
        "private_key": hex::encode([7; 32]),
        "server_key": hex::encode(server_key),
    });
    std::fs::create_dir_all(dir.join("taipe")).unwrap();
    std::fs::write(dir.join("taipe/cli.json"), credential.to_string()).unwrap();
    std::fs::write(
        dir.join("taipe/query.toml"),
        format!("server = \"{server}\"\ncredential = \"cli.json\"\n"),
    )
    .unwrap();
}

fn taipe(xdg: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(BIN);
    command.env_clear().env("XDG_CONFIG_HOME", xdg);
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    command.args(args).output().unwrap()
}

#[test]
fn searches_from_its_configuration_under_its_sandbox() {
    let xdg = tempfile::tempdir().unwrap();
    let address = listen("connection refused");
    configure(xdg.path(), &address.to_string(), PublicKey::of(&SERVER).0);
    let output = taipe(xdg.path(), &["search", "refused"]);
    let (out, err) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.status.success(), "{err}");
    assert!(out.contains("connection refused"), "{out}");
    assert!(out.contains("-- 1 hit"), "{out}");
}

#[test]
fn a_usage_error_exits_2_before_reading_any_configuration() {
    let xdg = tempfile::tempdir().unwrap();
    let output = taipe(xdg.path(), &["search", "--no-verify"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("-e --no-verify"));
}

#[test]
fn a_value_of_the_wrong_kind_exits_2_before_reading_any_configuration() {
    let xdg = tempfile::tempdir().unwrap();
    for (words, says) in [
        (
            &["session", "5f0e1c2a-8b3d-4e5f-9a6b-7c8d9e0f1a2b"][..],
            "is not a session handle; list sessions with: taipe sessions\n",
        ),
        (
            &["search", "refused", "--not-session", &"0".repeat(33)],
            "is longer than a session handle",
        ),
        (
            &["show", "0d54d8fc"],
            "to list it as a session: taipe session 0d54d8fc\n",
        ),
    ] {
        let output = taipe(xdg.path(), words);
        assert_eq!(output.status.code(), Some(2), "{words:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains(says), "{words:?}: {err}");
    }
}

#[test]
fn help_goes_to_standard_output() {
    let xdg = tempfile::tempdir().unwrap();
    let output = taipe(xdg.path(), &["search", "--help"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("--not"));
}

#[test]
fn a_missing_configuration_names_where_it_looked() {
    let xdg = tempfile::tempdir().unwrap();
    let output = taipe(xdg.path(), &["search", "refused"]);
    assert_eq!(output.status.code(), Some(1));
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("taipe/query.toml"), "{err}");
}
