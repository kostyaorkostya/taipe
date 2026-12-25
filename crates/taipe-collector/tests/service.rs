use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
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
fn a_configuration_that_cannot_be_read_is_refused_naming_it() {
    let dir = TempDir::new().unwrap();
    let config = dir.path().join("collector.toml");
    let output = Command::new(BIN)
        .arg("--config")
        .arg(&config)
        .env_remove("CREDENTIALS_DIRECTORY")
        .output()
        .unwrap();
    assert_exit(output.status, Exit::Refused);
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        format!(
            "taipe-collector: the collector failed: cannot read the configuration {}: {}\n",
            config.display(),
            fs::read_to_string(&config).unwrap_err()
        )
    );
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
fn neither_a_configuration_nor_keygen_exits_as_a_configuration_refused() {
    let output = Command::new(BIN).output().unwrap();
    assert_exit(output.status, Exit::Refused);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("--config is required"),
        "{output:?}"
    );
}

#[test]
fn keygen_prints_a_credential_and_its_public_key_apart_reading_no_configuration() {
    let dir = TempDir::new().unwrap();
    let output = Command::new(BIN)
        .current_dir(dir.path())
        .args(["keygen", "--server-key", KEY])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let credential = dir.path().join("collector.json");
    fs::write(&credential, &output.stdout).unwrap();
    let credential = taipe_client::Credential::load(&credential).unwrap();
    assert_eq!(credential.server_key, [7; 32]);
    let public = credential
        .public_key()
        .0
        .iter()
        .fold(String::new(), |mut hex, byte| {
            write!(hex, "{byte:02x}").unwrap();
            hex
        });
    assert_eq!(String::from_utf8(output.stderr).unwrap(), public + "\n");
    let output = Command::new(BIN)
        .args(["keygen", "--server-key", &KEY[2..]])
        .output()
        .unwrap();
    assert_exit(output.status, Exit::Refused);
}

#[test]
fn an_argument_that_is_not_utf8_is_refused_and_nothing_is_written() {
    use std::os::unix::ffi::OsStrExt as _;

    let dir = TempDir::new().unwrap();
    let output = Command::new(BIN)
        .current_dir(dir.path())
        .args(["keygen", "--server-key", KEY, "-o"])
        .arg(std::ffi::OsStr::from_bytes(b"c\xff.json"))
        .output()
        .unwrap();
    assert_exit(output.status, Exit::Refused);
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "an argument is not UTF-8\n"
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn keygen_given_a_configuration_is_refused_and_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let output = Command::new(BIN)
        .current_dir(dir.path())
        .args([
            "--config",
            "collector.toml",
            "keygen",
            "--server-key",
            KEY,
            "-o",
            "collector.json",
        ])
        .output()
        .unwrap();
    assert_exit(output.status, Exit::Refused);
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "keygen reads no configuration, and takes no --config\n"
    );
    assert!(!dir.path().join("collector.json").exists());
}

#[test]
fn keygen_to_a_file_that_exists_fails_printing_nothing_and_leaves_it_as_it_was() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("collector.json"), "kept").unwrap();
    let output = Command::new(BIN)
        .current_dir(dir.path())
        .args(["keygen", "--server-key", KEY, "-o", "collector.json"])
        .output()
        .unwrap();
    assert_exit(output.status, Exit::Failed);
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.starts_with("cannot write the credential collector.json: "),
        "{err}"
    );
    assert_eq!(err.lines().count(), 1, "{err}");
    assert_eq!(
        fs::read_to_string(dir.path().join("collector.json")).unwrap(),
        "kept"
    );
}

#[test]
fn a_collector_holding_its_credential_inline_sends_its_hello() {
    let dir = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configure(dir.path(), &listener.local_addr().unwrap().to_string());
    fs::remove_file(dir.path().join("collector.json")).unwrap();
    let text = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        text.replace(
            "credential = \"collector.json\"",
            &format!("credential = {{ private_key = \"{KEY}\", server_key = \"{KEY}\" }}"),
        ),
    )
    .unwrap();
    let mut running = Running(Some(start(&config)));
    let (taken, hello) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut byte = [0];
        let read = stream.read(&mut byte).unwrap();
        let _ = taken.send(read);
    });
    let read = hello
        .recv_timeout(Duration::from_secs(10))
        .expect("the collector connected and sent its hello");
    assert_eq!(read, 1);
    kill_process(running.pid(), Signal::TERM).unwrap();
    assert_exit(
        exited(running.take(), Duration::from_secs(5)),
        Exit::Stopped,
    );
}

#[test]
fn a_syntax_error_is_refused_with_its_line_and_column() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        text.replace("\"claude-code-cli\"", "\"claude-code-cli"),
    )
    .unwrap();
    let (child, mut reports) = start_reporting(&config);
    assert_exit(exited(child, Duration::from_secs(10)), Exit::Refused);
    let mut reported = String::new();
    reports.read_to_string(&mut reported).unwrap();
    assert!(
        reported
            .contains("the configuration is refused: at line 10, column 27: invalid basic string"),
        "{reported}"
    );
}

#[test]
fn a_configuration_naming_a_file_and_holding_the_credential_is_refused_without_quoting_it() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let text = fs::read_to_string(&config).unwrap();
    for (changed, says) in [
        (
            text.replace(
                "[log]",
                &format!("[credential]\nprivate_key = \"{KEY}\"\nserver_key = \"{KEY}\"\n\n[log]"),
            ),
            "duplicate key",
        ),
        (
            text.replace(
                "credential = \"collector.json\"",
                &format!("credential = {{ private_key = \"{KEY}\", server_key = 5 }}"),
            ),
            "invalid type: integer `5`",
        ),
    ] {
        fs::write(&config, changed).unwrap();
        let (child, mut reports) = start_reporting(&config);
        assert_exit(exited(child, Duration::from_secs(10)), Exit::Refused);
        let mut reported = String::new();
        reports.read_to_string(&mut reported).unwrap();
        assert!(reported.contains(says), "{reported}");
        assert!(!reported.contains(&KEY[..16]), "{reported}");
    }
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

/// Starts the collector on `config` with its reports on a pipe, and returns
/// it and the reports.
fn start_reporting(config: &Path) -> (Child, BufReader<std::process::ChildStderr>) {
    let mut child = Command::new(BIN)
        .arg("--config")
        .arg(config)
        .env_remove("CREDENTIALS_DIRECTORY")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let reports = BufReader::new(child.stderr.take().unwrap());
    (child, reports)
}

/// A collector the test killed if it leaves before the collector exited.
struct Running(Option<Child>);

impl Running {
    fn pid(&self) -> Pid {
        Pid::from_child(self.0.as_ref().expect("the collector runs"))
    }

    fn take(&mut self) -> Child {
        self.0.take().expect("the collector runs")
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn a_collector_narrowed_to_a_unix_socket_sends_its_hello_through_it() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ingest.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let config = configure(dir.path(), &format!("unix:{}", path.display()));
    let (child, mut reports) = start_reporting(&config);
    let mut running = Running(Some(child));
    let (taken, hello) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut byte = [0];
        let read = stream.read(&mut byte).unwrap();
        let _ = taken.send((read, stream));
    });
    let (read, _stream) = hello
        .recv_timeout(Duration::from_secs(10))
        .expect("the collector connected and sent its hello");
    assert_eq!(read, 1);
    kill_process(running.pid(), Signal::TERM).unwrap();
    let status = exited(running.take(), Duration::from_secs(5));
    assert_exit(status, Exit::Stopped);
    let mut text = String::new();
    reports.read_to_string(&mut text).unwrap();
    let sandboxed = text
        .lines()
        .find(|line| line.contains("\"sandboxed\""))
        .expect("the collector reports how it is sandboxed");
    let partially = sandboxed.contains("\"partially\"");
    assert_eq!(
        text.contains("cannot narrow to the server's socket"),
        partially,
        "{text}"
    );
}

#[test]
fn a_unix_socket_missing_as_the_collector_narrows_itself_fails_it() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("missing.sock");
    let config = configure(dir.path(), &format!("unix:{}", path.display()));
    let (child, mut reports) = start_reporting(&config);
    let status = exited(child, Duration::from_secs(10));
    assert_exit(status, Exit::Failed);
    let mut text = String::new();
    reports.read_to_string(&mut text).unwrap();
    assert!(text.contains("Landlock cannot open"), "{text}");
}

#[test]
fn a_connect_to_the_unix_socket_refused_with_eacces_fails_the_collector() {
    if rustix::process::geteuid().is_root() {
        return;
    }
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ingest.sock");
    let _listener = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
    let config = configure(dir.path(), &format!("unix:{}", path.display()));
    let (child, mut reports) = start_reporting(&config);
    let status = exited(child, Duration::from_secs(10));
    assert_exit(status, Exit::Failed);
    let mut text = String::new();
    reports.read_to_string(&mut text).unwrap();
    assert!(text.contains("may not connect to"), "{text}");
}

#[test]
fn a_root_that_does_not_exist_fails_the_start_naming_it() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let root = dir.path().join("projects");
    fs::remove_dir(&root).unwrap();
    let (child, mut reports) = start_reporting(&config);
    assert_exit(exited(child, Duration::from_secs(10)), Exit::Failed);
    let mut text = String::new();
    reports.read_to_string(&mut text).unwrap();
    assert!(
        text.contains(&format!(
            "cannot narrow to root claude's path: Landlock cannot open {}: ",
            root.display()
        )),
        "{text}"
    );
}

#[test]
fn a_root_that_opens_as_no_readable_directory_fails_the_start_naming_it() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "127.0.0.1:1");
    let root = dir.path().join("projects");
    let fails_naming_it = || {
        let error = fs::read_dir(&root).unwrap_err();
        let (child, mut reports) = start_reporting(&config);
        assert_exit(exited(child, Duration::from_secs(10)), Exit::Failed);
        let mut text = String::new();
        reports.read_to_string(&mut text).unwrap();
        assert!(
            text.contains(&format!(
                "cannot open root claude's path {}: {error}",
                root.display()
            )),
            "{text}"
        );
    };
    if !rustix::process::geteuid().is_root() {
        fs::set_permissions(&root, fs::Permissions::from_mode(0o000)).unwrap();
        fails_naming_it();
    }
    fs::remove_dir(&root).unwrap();
    fs::write(&root, "").unwrap();
    fails_naming_it();
}

#[test]
fn a_server_of_neither_form_is_refused_as_a_configuration() {
    let dir = TempDir::new().unwrap();
    let config = configure(dir.path(), "taipe.example.net");
    let (child, mut reports) = start_reporting(&config);
    let status = exited(child, Duration::from_secs(10));
    assert_exit(status, Exit::Refused);
    let mut text = String::new();
    reports.read_to_string(&mut text).unwrap();
    assert!(text.contains("`server` is neither"), "{text}");
}

#[test]
fn version_prints_the_line_of_the_version_file() {
    let run = Command::new(BIN).arg("--version").output().unwrap();
    assert!(run.status.success(), "{}", run.status);
    let file = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../VERSION"));
    assert_eq!(String::from_utf8(run.stdout).unwrap(), file.unwrap());
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}

#[test]
fn a_version_it_cannot_write_fails_saying_so() {
    let full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let run = Command::new(BIN)
        .arg("--version")
        .stdout(full)
        .output()
        .unwrap();
    assert_exit(run.status, Exit::Failed);
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.starts_with("cannot write to standard output: "),
        "{stderr}"
    );
}

#[test]
fn a_version_whose_reader_closed_early_succeeds() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let run = Command::new(BIN)
        .arg("--version")
        .stdout(writer)
        .output()
        .unwrap();
    assert!(run.status.success(), "{}", run.status);
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}

#[test]
fn help_it_cannot_write_fails_saying_so() {
    for args in [&["--help"][..], &["keygen", "--help"]] {
        let full = fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let run = Command::new(BIN).args(args).stdout(full).output().unwrap();
        assert_exit(run.status, Exit::Failed);
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(
            stderr.starts_with("cannot write to standard output: "),
            "{args:?}: {stderr}"
        );
    }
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
        let run = Command::new(BIN)
            .arg0(std::ffi::OsStr::from_bytes(b"taipe-\xff"))
            .arg(arg)
            .output()
            .unwrap();
        assert!(run.status.success(), "{arg}: {}", run.status);
        let stdout = String::from_utf8(run.stdout).unwrap();
        assert!(stdout.starts_with(printed), "{arg}: {stdout}");
        assert_eq!(String::from_utf8_lossy(&run.stderr), "", "{arg}");
    }
}

#[test]
fn the_collector_reports_its_version_once_as_it_starts() {
    let dir = TempDir::new().unwrap();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = configure(dir.path(), &silent.local_addr().unwrap().to_string());
    let (mut child, reports) = start_reporting(&config);
    let started: Vec<String> = reports
        .lines()
        .map_while(Result::ok)
        .take_while(|line| !line.contains("resolved the server"))
        .collect();
    let _ = child.kill();
    let _ = child.wait();
    let builds: Vec<&String> = started
        .iter()
        .filter(|line| line.contains(r#""message":"build""#))
        .collect();
    assert_eq!(builds.len(), 1, "{started:?}");
    let version = format!(r#""version":"{}""#, taipe_core::VERSION);
    assert!(builds[0].contains(&version), "{}", builds[0]);
}
