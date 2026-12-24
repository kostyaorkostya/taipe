//! `taipe-server --version`, which prints the build's version.

use std::process::Command;

#[test]
fn prints_the_line_of_the_version_file() {
    let run = Command::new(env!("CARGO_BIN_EXE_taipe-server"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(run.status.success(), "{}", run.status);
    let file = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../VERSION"));
    assert_eq!(String::from_utf8(run.stdout).unwrap(), file.unwrap());
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}

#[test]
fn a_version_it_cannot_write_fails_saying_so() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_taipe-server"))
        .arg("--version")
        .stdout(full)
        .output()
        .unwrap();
    assert_eq!(run.status.code(), Some(1), "{}", run.status);
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.starts_with("taipe-server: cannot write to standard output: "),
        "{stderr}"
    );
}

#[test]
fn a_version_whose_reader_closed_early_succeeds() {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let run = Command::new(env!("CARGO_BIN_EXE_taipe-server"))
        .arg("--version")
        .stdout(writer)
        .output()
        .unwrap();
    assert!(run.status.success(), "{}", run.status);
    assert_eq!(String::from_utf8_lossy(&run.stderr), "");
}
