//! The `taipe` binary as an agent runs it: configuration, credential and
//! sandbox, against a server made of the wire's own server ends on the
//! loopback.

use std::env;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

use hex::FromHex as _;
use taipe_client::testing::{self, Request};
use taipe_core::index::{Kind, Printed, Timestamp};
use taipe_core::registry::PublicKey;
use taipe_core::search::{Candidate, Hit, Input, Page, SealedCursor, Snippet};
use taipe_wire::noise::ServerKey;
use taipe_wire::query::Failure;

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
        reference: Printed("zyxwvuts".to_owned()),
        len: text.len() as u64,
        truncated: false,
        ts: Some(Timestamp(0)),
        session: Some(Printed("0d54d8fc".to_owned())),
        kind: Kind::ToolOutput,
        tool: None,
        snippet: Snippet {
            text: text.to_owned(),
            start: 0,
            matches: Vec::new(),
        },
    };
    Page {
        hits: vec![hit],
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

/// The topic every command names.
const TOPIC: &str = "00112233445566778899aabbccddeeff";

/// Runs the CLI with `args` after `--topic` and [`TOPIC`].
fn taipe(xdg: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(BIN);
    command.env_clear().env("XDG_CONFIG_HOME", xdg);
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    command
        .args(["--topic", TOPIC])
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
    assert!(out.starts_with("1. "), "{out}");
}

/// `LANDLOCK_CREATE_RULESET_VERSION` in the kernel's
/// `include/uapi/linux/landlock.h`.
const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1;

/// Returns the Landlock ABI the kernel supports, 0 without Landlock.
#[allow(unsafe_code)]
fn landlock_abi() -> i64 {
    // SAFETY: with LANDLOCK_CREATE_RULESET_VERSION the kernel reads neither
    // pointer argument and returns the ABI version.
    let abi = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<u8>(),
            0,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    abi.max(0)
}

#[test]
fn searches_through_a_unix_socket_forwarded_to_the_listener_under_its_sandbox() {
    let xdg = tempfile::tempdir().unwrap();
    let socket = xdg.path().join("query.sock");
    testing::forward(&socket, listen("forwarded"));
    configure(
        xdg.path(),
        &format!("unix:{}", socket.display()),
        PublicKey::of(&SERVER).0,
    );
    let output = taipe(xdg.path(), &["search", "forwarded"]);
    let (out, err) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.status.success(), "{err}");
    assert!(out.contains("forwarded"), "{out}");
    let abi = landlock_abi();
    assert_eq!(
        err.contains("warning: this kernel enforces no Landlock"),
        abi == 0,
        "ABI {abi}: {err}"
    );
    assert_eq!(
        err.contains(&format!(
            "warning: this kernel's Landlock cannot narrow the CLI to {}",
            socket.display()
        )),
        (1..9).contains(&abi),
        "ABI {abi}: {err}"
    );
}

#[test]
fn a_unix_socket_missing_as_it_narrows_itself_fails_the_cli() {
    let xdg = tempfile::tempdir().unwrap();
    let socket = xdg.path().join("missing.sock");
    configure(
        xdg.path(),
        &format!("unix:{}", socket.display()),
        PublicKey::of(&SERVER).0,
    );
    let output = taipe(xdg.path(), &["search", "forwarded"]);
    assert_eq!(output.status.code(), Some(1));
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.contains(&format!(
            "cannot sandbox the CLI: Landlock cannot open {}",
            socket.display()
        )),
        "{err}"
    );
}

#[test]
fn a_server_of_neither_form_is_refused_naming_the_key() {
    let xdg = tempfile::tempdir().unwrap();
    configure(xdg.path(), "taipe.example", PublicKey::of(&SERVER).0);
    let output = taipe(xdg.path(), &["search", "refused"]);
    assert_eq!(output.status.code(), Some(1));
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("`server` is neither"), "{err}");
}

#[test]
fn a_usage_error_exits_2_before_reading_any_configuration() {
    let xdg = tempfile::tempdir().unwrap();
    let output = taipe(xdg.path(), &["search", "--no-verify"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("-e --no-verify"));
}

#[test]
fn search_without_terms_exits_2_before_reading_any_configuration() {
    let xdg = tempfile::tempdir().unwrap();
    let token = taipe::token::Cursor(SealedCursor::new(b"server bytes".to_vec().into()).unwrap())
        .to_string();
    let expected = format!(
        "search requires at least one term (as a positional argument or after -e); use `session` \
         with a handle to browse one session, or list sessions with: taipe --topic {TOPIC} \
         sessions\n"
    );
    for words in [
        &["search"][..],
        &["search", "--since", "7d"],
        &["search", "--since=7d"],
        &["search", "--kind", "prompt"],
        &["search", "--tool", "Bash"],
        &["search", "--not", "panic"],
        &["search", "--cursor", &token],
    ] {
        let output = taipe(xdg.path(), words);
        assert_eq!(output.status.code(), Some(2), "{words:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), "", "{words:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            expected,
            "{words:?}"
        );
    }
    let json = taipe(xdg.path(), &["search", "--json"]);
    assert_eq!(json.status.code(), Some(2));
    assert_eq!(String::from_utf8_lossy(&json.stdout), "");
    assert_eq!(
        String::from_utf8_lossy(&json.stderr),
        format!("{} --json\n", expected.trim_end())
    );
    let mut attached_global = Command::new(BIN);
    attached_global
        .env_clear()
        .env("XDG_CONFIG_HOME", xdg.path());
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        attached_global.env(PROFILE_VAR, profile);
    }
    let attached_global = attached_global
        .args(["--config=c.toml", &format!("--topic={TOPIC}"), "search"])
        .output()
        .unwrap();
    assert_eq!(attached_global.status.code(), Some(2));
    assert_eq!(String::from_utf8_lossy(&attached_global.stdout), "");
    assert_eq!(
        String::from_utf8_lossy(&attached_global.stderr),
        format!(
            "search requires at least one term (as a positional argument or after -e); use \
             `session` with a handle to browse one session, or list sessions with: taipe \
             --config c.toml --topic {TOPIC} sessions\n"
        )
    );
}

#[test]
fn an_ambiguous_prefix_exits_1_from_the_binary() {
    let xdg = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for _ in 0..2 {
            let (stream, _) = listener.accept().unwrap();
            testing::serve(
                stream,
                &ServerKey::new(SERVER.into()),
                |request, queries| {
                    let Request::Search { reply, .. } = request else {
                        panic!("only searches are sent");
                    };
                    reply.search(
                        queries,
                        Err(Failure::Ambiguous {
                            input: Some(Input::Session(0)),
                            candidates: vec![
                                Candidate {
                                    handle: Printed("0d54d8fc".to_owned()),
                                    ts: Some(Timestamp(0)),
                                    kind: Kind::Prompt,
                                    text: "first".to_owned(),
                                    len: 5,
                                    tool: None,
                                    session: None,
                                    opens_cursor: false,
                                },
                                Candidate {
                                    handle: Printed("0d54d8fd".to_owned()),
                                    ts: Some(Timestamp(0)),
                                    kind: Kind::Prompt,
                                    text: "second".to_owned(),
                                    len: 6,
                                    tool: None,
                                    session: None,
                                    opens_cursor: false,
                                },
                            ],
                            more: false,
                        }),
                    );
                },
            );
        }
    });
    configure(xdg.path(), &address.to_string(), PublicKey::of(&SERVER).0);

    let text = taipe(xdg.path(), &["session", "0d"]);
    assert_eq!(text.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&text.stdout), "");
    assert!(
        String::from_utf8_lossy(&text.stderr).contains("`0d` starts more than one session"),
        "{}",
        String::from_utf8_lossy(&text.stderr)
    );

    let json = taipe(xdg.path(), &["session", "0d", "--json"]);
    assert_eq!(json.status.code(), Some(1));
    let parsed: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(parsed["refused"], "ambiguous");
    assert_eq!(parsed["input"], "0d");
}

#[test]
fn a_value_of_the_wrong_kind_exits_2_before_reading_any_configuration() {
    let xdg = tempfile::tempdir().unwrap();
    for (words, says) in [
        (
            &["session", "5f0e1c2a-8b3d-4e5f-9a6b-7c8d9e0f1a2b"][..],
            "is not a session handle; list sessions with: taipe --topic 00112233445566778899aabbccddeeff sessions\n",
        ),
        (
            &["search", "refused", "--not-session", &"0".repeat(33)],
            "is longer than a session handle",
        ),
        (
            &["show", "0d54d8fc"],
            "to list it as a session: taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fc\n",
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
fn a_program_name_that_is_not_utf8_prints_the_version_and_the_help() {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::process::CommandExt as _;

    let version = format!("{}\n", taipe_core::VERSION);
    for (arg, printed) in [
        ("--version", version.as_str()),
        ("--help", "Usage: taipe-\u{fffd} "),
    ] {
        let output = Command::new(BIN)
            .arg0(std::ffi::OsStr::from_bytes(b"taipe-\xff"))
            .arg(arg)
            .output()
            .unwrap();
        assert!(output.status.success(), "{arg}: {}", output.status);
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.starts_with(printed), "{arg}: {stdout}");
        assert_eq!(String::from_utf8_lossy(&output.stderr), "", "{arg}");
    }
}

#[test]
fn a_missing_configuration_names_where_it_looked() {
    let xdg = tempfile::tempdir().unwrap();
    let output = taipe(xdg.path(), &["search", "refused"]);
    assert_eq!(output.status.code(), Some(1));
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("taipe/query.toml"), "{err}");
}

#[test]
fn a_credential_that_cannot_be_loaded_names_its_file() {
    let xdg = tempfile::tempdir().unwrap();
    std::fs::create_dir(xdg.path().join("taipe")).unwrap();
    std::fs::write(
        xdg.path().join("taipe/query.toml"),
        "server = \"127.0.0.1:1\"\ncredential = \"missing.json\"\n",
    )
    .unwrap();
    let credential = xdg.path().join("taipe/missing.json");
    let output = taipe(xdg.path(), &["search", "refused"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!(
            "cannot read the credential {}: {}\n",
            credential.display(),
            std::fs::read(&credential).unwrap_err()
        )
    );
}

/// Runs `taipe keygen` with `args` after `--server-key` and the key of
/// [`SERVER`], in `dir`, with no configuration to read.
fn keygen(dir: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(BIN);
    command.env_clear().current_dir(dir);
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    command
        .args([
            "keygen",
            "--server-key",
            &hex::encode(PublicKey::of(&SERVER).0),
        ])
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn a_credential_keygen_wrote_beside_the_configuration_connects_and_is_not_overwritten() {
    let xdg = tempfile::tempdir().unwrap();
    let dir = xdg.path().join("taipe");
    std::fs::create_dir(&dir).unwrap();
    let made = keygen(&dir, &["-o", "cli.json"]);
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&made.stderr), "");
    let public = String::from_utf8(made.stdout).unwrap();
    let credential = taipe_client::Credential::load(&dir.join("cli.json")).unwrap();
    assert_eq!(
        public,
        format!("{}\n", hex::encode(credential.public_key().0))
    );
    assert_eq!(credential.server_key, PublicKey::of(&SERVER).0);
    let written = std::fs::read(dir.join("cli.json")).unwrap();

    let again = keygen(&dir, &["--output", "cli.json"]);
    assert_eq!(again.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&again.stdout), "");
    assert!(
        String::from_utf8_lossy(&again.stderr).contains("cannot write the credential cli.json"),
        "{again:?}"
    );
    assert_eq!(std::fs::read(dir.join("cli.json")).unwrap(), written);

    let address = listen("made here");
    std::fs::write(
        dir.join("query.toml"),
        format!("server = \"{address}\"\ncredential = \"cli.json\"\n"),
    )
    .unwrap();
    let output = taipe(xdg.path(), &["search", "made"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("made here"));
}

#[test]
fn a_credential_keygen_cannot_write_is_left_as_made_and_no_public_key_is_printed() {
    let dir = tempfile::tempdir().unwrap();
    let mut command = Command::new("/bin/sh");
    command.env_clear().current_dir(dir.path());
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    let output = command
        .args([
            "-c",
            "ulimit -f 0; trap '' XFSZ; exec \"$0\" \"$@\"",
            BIN,
            "keygen",
            "--server-key",
            &hex::encode(PublicKey::of(&SERVER).0),
            "-o",
            "cli.json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    // Under coverage the profiler runtime cannot write its profile under the
    // limit either, and says so on standard error.
    let own: Vec<_> = stderr
        .lines()
        .filter(|line| !line.starts_with("LLVM Profile "))
        .collect();
    assert_eq!(
        own,
        [format!(
            "cannot write the credential cli.json: {}",
            std::io::Error::from_raw_os_error(libc::EFBIG)
        )],
        "{stderr}"
    );
    assert!(stderr.ends_with('\n'), "{stderr}");
    assert_eq!(std::fs::read(dir.path().join("cli.json")).unwrap(), b"");
}

#[test]
fn keygen_given_a_configuration_or_a_topic_is_a_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    let server_key = hex::encode(PublicKey::of(&SERVER).0);
    for before in [["--config", "query.toml"], ["--topic", TOPIC]] {
        let mut command = Command::new(BIN);
        command.env_clear().current_dir(dir.path());
        if let Some(profile) = env::var_os(PROFILE_VAR) {
            command.env(PROFILE_VAR, profile);
        }
        let output = command
            .args(before)
            .args(["keygen", "--server-key", &server_key, "-o", "cli.json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{before:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), "");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("{}\n", taipe::args::Command::KEYGEN_TAKES_NEITHER)
        );
        assert!(!dir.path().join("cli.json").exists(), "{before:?}");
    }
}

/// Runs `taipe` with `args` in `dir`, through a shell that sets the umask to
/// 027, with no configuration to read.
fn local(dir: &Path, args: &[&str]) -> Output {
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .env("XDG_CONFIG_HOME", dir)
        .current_dir(dir);
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    command
        .args(["-c", "umask 027; exec \"$0\" \"$@\"", BIN])
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn skill_prints_its_text_with_no_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let output = local(dir.path(), &["skill"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, taipe::skill::Skill::TEXT.as_bytes());
    assert_eq!(String::from_utf8_lossy(&output.stderr), "");
}

#[test]
fn skill_writes_a_new_file_and_refuses_one_that_exists_or_cannot_be_made() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("SKILL.md");
    let made = local(dir.path(), &["skill", "-o", "SKILL.md"]);
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    assert_eq!((made.stdout.len(), made.stderr.len()), (0, 0));
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        taipe::skill::Skill::TEXT
    );
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o640
    );

    std::fs::write(&path, "kept").unwrap();
    let again = local(dir.path(), &["skill", "--output", "SKILL.md"]);
    assert_eq!(again.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&again.stdout), "");
    assert_eq!(
        String::from_utf8_lossy(&again.stderr),
        format!(
            "cannot write the skill SKILL.md: {}\n",
            std::io::Error::from_raw_os_error(libc::EEXIST)
        )
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "kept");

    let missing = local(dir.path(), &["skill", "-o", "missing/SKILL.md"]);
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&missing.stderr),
        format!(
            "cannot write the skill missing/SKILL.md: {}\n",
            std::io::Error::from_raw_os_error(libc::ENOENT)
        )
    );
}

#[test]
fn skill_given_a_configuration_or_a_topic_is_a_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    for before in [["--config", "query.toml"], ["--topic", TOPIC]] {
        let output = local(
            dir.path(),
            &[&before[..], &["skill", "-o", "SKILL.md"]].concat(),
        );
        assert_eq!(output.status.code(), Some(2), "{before:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), "");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            format!("{}\n", taipe::skill::Skill::TAKES_NEITHER)
        );
        assert!(!dir.path().join("SKILL.md").exists(), "{before:?}");
    }
}

#[test]
fn a_credential_keygen_printed_connects_when_the_configuration_holds_it() {
    let xdg = tempfile::tempdir().unwrap();
    let made = keygen(xdg.path(), &[]);
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    let printed: serde_json::Value = serde_json::from_slice(&made.stdout).unwrap();
    let public = String::from_utf8(made.stderr).unwrap();
    let private = <[u8; 32]>::from_hex(printed["private_key"].as_str().unwrap()).unwrap();
    assert_eq!(
        public,
        format!("{}\n", hex::encode(PublicKey::of(&private).0))
    );
    let address = listen("held inline");
    std::fs::create_dir(xdg.path().join("taipe")).unwrap();
    std::fs::write(
        xdg.path().join("taipe/query.toml"),
        format!(
            "server = \"{address}\"\n\n[credential]\nprivate_key = {}\nserver_key = {}\n",
            printed["private_key"], printed["server_key"]
        ),
    )
    .unwrap();
    let output = taipe(xdg.path(), &["search", "held"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("held inline"));
}

/// Answers one search with a hit whose text is the id of the topic it
/// names in hex, or `none`.
fn listen_echoing_topic() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        testing::serve(
            stream,
            &ServerKey::new(SERVER.into()),
            |request, queries| {
                let Request::Search { topic, reply, .. } = request else {
                    panic!("only searches are sent");
                };
                let named = topic.map_or_else(|| "none".to_owned(), |topic| hex::encode(topic.0));
                reply.search(queries, Ok(page(&named)));
            },
        );
    });
    address
}

/// Runs the CLI with `args` as they are, its configuration naming the
/// topic `configured` if any, and returns what it printed.
fn searched_with(configured: Option<&str>, args: &[&str]) -> String {
    let xdg = tempfile::tempdir().unwrap();
    let address = listen_echoing_topic();
    configure(xdg.path(), &address.to_string(), PublicKey::of(&SERVER).0);
    if let Some(topic) = configured {
        let path = xdg.path().join("taipe/query.toml");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, format!("{text}topic = \"{topic}\"\n")).unwrap();
    }
    let mut command = Command::new(BIN);
    command.env_clear().env("XDG_CONFIG_HOME", xdg.path());
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    let output = command.args(args).output().unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{err}");
    String::from_utf8(output.stdout).unwrap()
}

/// The topic [`searched_with`]'s configuration names.
const CONFIGURED: &str = "ffeeddccbbaa99887766554433221100";

#[test]
fn the_flags_topic_goes_over_the_configurations_and_the_configurations_over_none() {
    let flagged = searched_with(Some(CONFIGURED), &["--topic", TOPIC, "search", "refused"]);
    assert!(flagged.contains(TOPIC), "{flagged}");
    let configured = searched_with(Some(CONFIGURED), &["search", "refused"]);
    assert!(configured.contains(CONFIGURED), "{configured}");
    let neither = searched_with(None, &["search", "refused"]);
    assert!(neither.contains("none"), "{neither}");
}

#[test]
fn version_prints_the_line_of_the_version_file() {
    let mut command = Command::new(BIN);
    command.env_clear();
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    let run = command.arg("--version").output().unwrap();
    assert!(run.status.success(), "{}", run.status);
    let file = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../VERSION"));
    assert_eq!(String::from_utf8(run.stdout).unwrap(), file.unwrap());
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}

#[test]
fn a_version_or_help_it_cannot_write_fails_saying_so() {
    for arg in ["--version", "--help"] {
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let mut command = Command::new(BIN);
        command.env_clear();
        if let Some(profile) = env::var_os(PROFILE_VAR) {
            command.env(PROFILE_VAR, profile);
        }
        let run = command.arg(arg).stdout(full).output().unwrap();
        assert_eq!(run.status.code(), Some(1), "{arg}: {}", run.status);
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(
            stderr.starts_with("cannot write to standard output: "),
            "{arg}: {stderr}"
        );
    }
}

#[test]
fn a_version_or_help_whose_reader_closed_early_succeeds() {
    for arg in ["--version", "--help"] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let mut command = Command::new(BIN);
        command.env_clear();
        if let Some(profile) = env::var_os(PROFILE_VAR) {
            command.env(PROFILE_VAR, profile);
        }
        let run = command.arg(arg).stdout(writer).output().unwrap();
        assert!(run.status.success(), "{arg}: {}", run.status);
        assert_eq!(String::from_utf8_lossy(&run.stderr), "", "{arg}");
    }
}

#[test]
fn attached_option_values_work_through_the_binary() {
    let xdg = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        testing::serve(
            stream,
            &ServerKey::new(SERVER.into()),
            |request, queries| {
                let Request::Search {
                    topic,
                    search,
                    reply,
                } = request
                else {
                    panic!("only searches are sent");
                };
                assert_eq!(topic.map(|id| hex::encode(id.0)).as_deref(), Some(TOPIC));
                assert_eq!(search.query.terms, ["--foo"]);
                assert_eq!(search.query.limit, 5);
                reply.search(queries, Ok(page("--foo matched")));
            },
        );
    });
    configure(xdg.path(), &address.to_string(), PublicKey::of(&SERVER).0);
    let mut command = Command::new(BIN);
    command.env_clear().env("XDG_CONFIG_HOME", xdg.path());
    if let Some(profile) = env::var_os(PROFILE_VAR) {
        command.env(PROFILE_VAR, profile);
    }
    let output = command
        .args([
            &format!("--topic={TOPIC}"),
            "search",
            "-e--foo",
            "--limit=5",
        ])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{err}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("--foo matched"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    server.join().unwrap();

    let skill_dir = tempfile::tempdir().unwrap();
    let made = local(skill_dir.path(), &["skill", "-oSKILL.md"]);
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(skill_dir.path().join("SKILL.md")).unwrap(),
        taipe::skill::Skill::TEXT
    );

    let refused_switch = taipe(xdg.path(), &["search", "foo", "--json=true"]);
    assert_eq!(refused_switch.status.code(), Some(2));
    assert_eq!(String::from_utf8_lossy(&refused_switch.stdout), "");
    assert!(
        String::from_utf8_lossy(&refused_switch.stderr).contains("-e --json=true"),
        "{}",
        String::from_utf8_lossy(&refused_switch.stderr)
    );

    for (bad, flag) in [
        (&["search", "foo", "--since=bogus"][..], "--since"),
        (&["search", "foo", "--since=-5m"], "--since"),
        (&["search", "foo", "--until=-5m"], "--until"),
    ] {
        let refused = taipe(xdg.path(), bad);
        assert_eq!(refused.status.code(), Some(2), "{bad:?}");
        assert_eq!(String::from_utf8_lossy(&refused.stdout), "", "{bad:?}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains(flag), "{bad:?}: {stderr}");
        assert!(stderr.contains("neither a while ago"), "{bad:?}: {stderr}");
        assert!(!stderr.contains("-e "), "{bad:?}: {stderr}");
    }
}

#[test]
fn a_server_resetting_an_unread_hello_prints_closed_guidance() {
    let xdg = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut byte = [0; 1];
        let _ = stream.peek(&mut byte);
    });
    configure(xdg.path(), &address.to_string(), PublicKey::of(&SERVER).0);
    let output = taipe(xdg.path(), &["search", "refused"]);
    server.join().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    let err = String::from_utf8_lossy(&output.stderr);
    for expected in [
        address.to_string().as_str(),
        "closed before any handshake byte",
        "forwarder",
        "per-source handshake cap",
        "Try again",
    ] {
        assert!(err.contains(expected), "{expected}: {err}");
    }
    assert!(!err.contains("server_key"), "{err}");
    assert!(!err.contains("cannot reach"), "{err}");
}
