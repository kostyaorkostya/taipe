//! `taipe-server --help`, and a command line it refuses.

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

#[test]
fn prints_the_help_of_the_command_it_is_given() {
    for (args, usage) in [
        (&["--help"][..], "Usage: taipe-server <command>"),
        (&["run", "--help"], "Usage: taipe-server run --config"),
    ] {
        let run = Command::new(BIN).args(args).output().unwrap();
        assert!(run.status.success(), "{args:?}: {}", run.status);
        let stdout = String::from_utf8(run.stdout).unwrap();
        assert!(stdout.starts_with(usage), "{args:?}: {stdout}");
        assert!(stdout.ends_with('\n'), "{args:?}: {stdout}");
        assert_eq!(String::from_utf8_lossy(&run.stderr), "", "{args:?}");
    }
}

#[test]
fn help_it_cannot_write_fails_saying_so() {
    for args in [&["--help"][..], &["run", "--help"]] {
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let run = Command::new(BIN).args(args).stdout(full).output().unwrap();
        assert_eq!(run.status.code(), Some(1), "{args:?}: {}", run.status);
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(
            stderr.starts_with("taipe-server: cannot write to standard output: "),
            "{args:?}: {stderr}"
        );
    }
}

#[test]
fn help_whose_reader_closed_early_succeeds() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let run = Command::new(BIN)
        .arg("--help")
        .stdout(writer)
        .output()
        .unwrap();
    assert!(run.status.success(), "{}", run.status);
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}

#[test]
fn a_refused_command_line_fails_pointing_at_the_help() {
    let run = Command::new(BIN).arg("unheard-of").output().unwrap();
    assert_eq!(run.status.code(), Some(1), "{}", run.status);
    assert_eq!(run.stdout, b"");
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.ends_with("\nRun taipe-server --help for more information.\n"),
        "{stderr}"
    );
}

#[test]
fn an_argument_that_is_not_utf8_is_refused() {
    let run = Command::new(BIN)
        .args([OsStr::new("run"), OsStr::from_bytes(b"\xff")])
        .output()
        .unwrap();
    assert_eq!(run.status.code(), Some(1), "{}", run.status);
    assert_eq!(
        String::from_utf8_lossy(&run.stderr),
        "Invalid utf8: \u{fffd}\n"
    );
}

#[test]
fn a_program_name_that_is_not_utf8_prints_the_version_and_the_help() {
    use std::os::unix::process::CommandExt as _;

    let version = format!("{}\n", taipe_core::VERSION);
    for (arg, printed) in [
        ("--version", version.as_str()),
        ("--help", "Usage: taipe-\u{fffd} <command>"),
    ] {
        let run = Command::new(BIN)
            .arg0(OsStr::from_bytes(b"taipe-\xff"))
            .arg(arg)
            .output()
            .unwrap();
        assert!(run.status.success(), "{arg}: {}", run.status);
        let stdout = String::from_utf8(run.stdout).unwrap();
        assert!(stdout.starts_with(printed), "{arg}: {stdout}");
        assert_eq!(String::from_utf8_lossy(&run.stderr), "", "{arg}");
    }
}
