//! A server binary its user cannot read. A test binary of its own, so that
//! no other test's child holds the copy open for writing as it is run
//! (`ETXTBSY`).

use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use tempfile::TempDir;

#[test]
fn a_server_binary_its_user_cannot_read_stops_the_starter_saying_so() {
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let binary = dir.path().join("taipe-server");
    std::fs::copy(env!("CARGO_BIN_EXE_taipe-server"), &binary).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o111)).unwrap();
    let run = Command::new(&binary)
        .args(["run", "--config"])
        .arg(dir.path().join("server.toml"))
        .output()
        .unwrap();
    assert!(!run.status.success());
    let stderr = String::from_utf8_lossy(&run.stderr);
    if rustix::process::geteuid().is_root() {
        assert!(!stderr.contains("must be readable"), "{stderr}");
        return;
    }
    assert_eq!(
        stderr.trim_end(),
        format!(
            "taipe-starter: the server did not start: the server's executable {} must be \
             readable by the user the server runs as: Permission denied (os error 13)",
            binary.display()
        )
    );
}
