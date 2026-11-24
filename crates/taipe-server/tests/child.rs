//! A process run as the starter runs it, alone, to see what it refuses of
//! what it was handed.
//!
//! The descriptors a process inherits must lose `FD_CLOEXEC` before it is
//! spawned, and a process spawned meanwhile from any other thread inherits
//! them too. So this binary spawns nothing else, and runs one process at a
//! time.

use std::io::Write;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use rustix::io::{FdFlags, fcntl_setfd};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");
/// The byte that tells a process to start, `Control::Start`.
const START: u8 = 1;
const ALL_SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK)
    .union(SealFlags::SEAL);

/// Held while a process is spawned and runs, so that no two tests hand
/// descriptors at once.
static SPAWNING: Mutex<()> = Mutex::new(());

/// Returns a memfd holding `bytes`, sealed with `seals`.
fn memfd(bytes: &[u8], seals: SealFlags) -> OwnedFd {
    let fd = memfd_create("test", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap();
    let mut file = std::fs::File::from(fd);
    file.write_all(bytes).unwrap();
    let fd = OwnedFd::from(file);
    fcntl_add_seals(&fd, seals).unwrap();
    fd
}

/// Runs `role` as the starter does, handing it a configuration of its own,
/// its control channel and the descriptors `named`, with
/// `TAIPE_SERVER_KEY` unless `server_key` is false; starts it, and returns
/// what it wrote to standard error by the time it exited, which it must do
/// with a failure.
fn run_child(role: &str, named: Vec<(&str, OwnedFd)>, server_key: bool) -> String {
    let dir = TempDir::new().unwrap();
    let data = dir.path().join("data");
    taipe_sqlite::Trees::of(&data).create().unwrap();
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
             [ingest.worker]\nrules = []\n",
            data.display()
        ),
    )
    .unwrap();
    let (control, theirs) = UnixStream::pair().unwrap();
    let mut handed: Vec<(&str, OwnedFd)> = vec![
        ("control", OwnedFd::from(theirs)),
        (
            "config",
            OwnedFd::from(std::fs::File::open(&config).unwrap()),
        ),
    ];
    handed.extend(named);
    let mut command = Command::new(BIN);
    command
        .args(["process", role])
        .env("TAIPE_STARTER", std::process::id().to_string())
        .env("TAIPE_INCARNATION", hex::encode([3; 32]))
        .env_remove("TAIPE_SERVER_KEY")
        .env_remove("TAIPE_RESTORE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    if server_key {
        command.env("TAIPE_SERVER_KEY", hex::encode([9; 32]));
    }
    let spawning = SPAWNING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let listed: Vec<String> = handed
        .iter()
        .map(|(name, fd)| {
            fcntl_setfd(fd, FdFlags::empty()).unwrap();
            format!("{name}:{}", fd.as_raw_fd())
        })
        .collect();
    let child = command.env("TAIPE_FDS", listed.join(",")).spawn().unwrap();
    drop(handed);
    (&control).write_all(&[START]).unwrap();
    let ran = child.wait_with_output().unwrap();
    drop(spawning);
    assert!(!ran.status.success());
    String::from_utf8(ran.stderr).unwrap()
}

/// Returns each set of seals short of the starter's: each three of the
/// four, and none.
fn partial_seals() -> Vec<SealFlags> {
    let mut partial: Vec<SealFlags> = ALL_SEALS
        .iter()
        .map(|missing| ALL_SEALS.difference(missing))
        .collect();
    partial.push(SealFlags::empty());
    partial
}

#[test]
fn an_acl_server_handed_a_ticket_key_not_as_the_starter_makes_it_stops() {
    let size = "`ticket-key` is not of a size the starter makes it";
    let seals = "`ticket-key` is not sealed as the starter seals it";
    let mut cases = vec![(&[5; 31][..], ALL_SEALS, size), (&[5; 33], ALL_SEALS, size)];
    cases.extend(
        partial_seals()
            .into_iter()
            .map(|partial| (&[5; 32][..], partial, seals)),
    );
    for (key, sealed, error) in cases {
        let (_front, theirs) = UnixStream::pair().unwrap();
        let reported = run_child(
            "ingest-acl",
            vec![
                ("front", OwnedFd::from(theirs)),
                ("ticket-key", memfd(key, sealed)),
            ],
            true,
        );
        assert!(reported.contains(error), "{sealed:?}: {reported}");
    }
}

#[test]
fn a_ticket_key_in_a_file_that_cannot_be_sealed_stops_a_key_holder() {
    let dir = TempDir::new().unwrap();
    let key = dir.path().join("key");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&key)
        .unwrap();
    file.write_all(&[7; 32]).unwrap();
    let unsealable = dir.path().join("ticket-key");
    std::fs::write(&unsealable, [5; 32]).unwrap();
    let (_front, theirs) = UnixStream::pair().unwrap();
    let reported = run_child(
        "ingest-key-holder",
        vec![
            ("key", OwnedFd::from(std::fs::File::open(&key).unwrap())),
            ("front", OwnedFd::from(theirs)),
            (
                "ticket-key",
                OwnedFd::from(std::fs::File::open(&unsealable).unwrap()),
            ),
        ],
        true,
    );
    assert!(
        reported.contains("`ticket-key` is not sealed as the starter seals it"),
        "{reported}"
    );
}

#[test]
fn an_acl_server_without_the_servers_public_key_stops() {
    let (_front, theirs) = UnixStream::pair().unwrap();
    let reported = run_child(
        "query-acl",
        vec![
            ("front", OwnedFd::from(theirs)),
            ("ticket-key", memfd(&[5; 32], ALL_SEALS)),
        ],
        false,
    );
    assert!(
        reported.contains("TAIPE_SERVER_KEY is not set as the starter sets it"),
        "{reported}"
    );
}

#[test]
fn a_front_handed_public_keys_not_as_the_starter_makes_them_stops() {
    let size = "`public-keys` is not of a size the starter makes it";
    let seals = "`public-keys` is not sealed as the starter seals it";
    let mut cases = vec![(&[][..], ALL_SEALS, size), (&[7; 33], ALL_SEALS, size)];
    cases.extend(
        partial_seals()
            .into_iter()
            .map(|partial| (&[7; 32][..], partial, seals)),
    );
    for (keys, sealed, error) in cases {
        let reported = run_child(
            "ingest-front",
            vec![("public-keys", memfd(keys, sealed))],
            true,
        );
        assert!(reported.contains(error), "{sealed:?}: {reported}");
    }
}
