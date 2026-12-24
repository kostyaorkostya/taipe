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
