//! The `taipe` binary as an agent runs it: configuration, credential and
//! sandbox, against a server made of the wire's own server ends on the
//! loopback.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

use taipe_core::index::{DocId, Kind, SessionId, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::registry::PublicKey;
use taipe_core::search::{EntryRef, Hit, Page, Snippet};
use taipe_wire::noise::{Hello, ServerHandshake, ServerKey};
use taipe_wire::query::{self, QueryServer, Request};

const BIN: &str = env!("CARGO_BIN_EXE_taipe");
const SERVER: [u8; 32] = [42; 32];

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

/// Answers every search on one connection with a hit holding `text`.
fn listen(text: &'static str) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        serve(stream, text);
    });
    address
}

fn chunk(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut chunk = vec![0; 1 << 16];
    let read = stream.read(&mut chunk).ok()?;
    chunk.truncate(read);
    (read > 0).then_some(chunk)
}

fn serve(mut stream: TcpStream, text: &str) {
    let mut handshake = ServerHandshake::new(query::SERVICE, &ServerKey::new(SERVER.into()));
    while !matches!(handshake.hello(), Hello::Arrived { .. }) {
        let Some(chunk) = chunk(&mut stream) else {
            return;
        };
        handshake.push(&chunk);
    }
    let (mut transport, reply) = handshake.accept().unwrap();
    stream.write_all(&reply).unwrap();
    let mut server = QueryServer::new(query::Hello { max_in_flight: 4 });
    loop {
        let mut plain = Vec::new();
        server.drain_output(&mut plain);
        let mut sealed = Vec::new();
        transport.seal(&plain, &mut sealed).unwrap();
        if stream.write_all(&sealed).is_err() || server.is_finished() {
            return;
        }
        let Some(chunk) = chunk(&mut stream) else {
            return;
        };
        transport.push(&chunk);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        server.push(&plain);
        while let Some(request) = server.next_request().unwrap() {
            let Request::Search { reply, .. } = request else {
                panic!("only searches are sent");
            };
            let hit = Hit {
                doc: DocId { lsn: Lsn(4), n: 0 },
                entry: EntryRef {
                    lsn: Lsn(4),
                    topic_chain: Digest::of(b"four"),
                },
                text: Digest::of(text.as_bytes()),
                len: text.len() as u64,
                truncated: false,
                ts: Some(Timestamp(0)),
                session: Some(SessionId::from("s-1")),
                agent: None,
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
            let page = Page {
                hits: vec![hit],
                at: Lsn(4),
                next: None,
                ignored: Vec::new(),
            };
            server.answer_search(reply, Ok(page));
        }
    }
}

/// Writes a configuration for `server` and its credential under `dir`.
fn configure(dir: &Path, server: &str, server_key: [u8; 32]) {
    let credential = serde_json::json!({
        "identity": { "name": "cli" },
        "private_key": hex(&[7; 32]),
        "server_key": hex(&server_key),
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
    Command::new(BIN)
        .env_clear()
        .env("XDG_CONFIG_HOME", xdg)
        .args(args)
        .output()
        .unwrap()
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
