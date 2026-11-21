//! `taipe-server public-key`, which prints what clients pin.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

use taipe_core::registry::PublicKey;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

fn public_key(key: &Path) -> Output {
    Command::new(BIN)
        .arg("public-key")
        .arg(key)
        .output()
        .unwrap()
}

fn write_key(dir: &TempDir, name: &str, private: [u8; 32], mode: u32) -> std::path::PathBuf {
    let path = dir.path().join(name);
    fs::write(&path, private).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
    path
}

#[test]
fn prints_the_public_key_of_a_key_the_starter_takes() {
    let dir = TempDir::new().unwrap();
    let run = public_key(&write_key(&dir, "server.key", [7; 32], 0o600));
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let expected = format!("{}\n", hex::encode(PublicKey::of(&[7; 32]).0));
    assert_eq!(String::from_utf8(run.stdout).unwrap(), expected);
}

#[test]
fn refuses_a_key_the_starter_refuses_and_prints_nothing() {
    let dir = TempDir::new().unwrap();
    for path in [
        write_key(&dir, "shared.key", [7; 32], 0o640),
        dir.path().join("missing.key"),
    ] {
        let run = public_key(&path);
        assert!(!run.status.success());
        assert_eq!(run.stdout, b"");
        assert!(
            String::from_utf8_lossy(&run.stderr).contains("must be a file of 32 bytes"),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
    }
}
