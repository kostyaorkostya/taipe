//! Restores through the admin CLI, against a server in restore mode.

use std::fs;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use taipe_backup::{Convert, Event, Kind, Reader, Writer};
use taipe_core::index::Timestamp;
use taipe_core::log::section::Section;
use taipe_core::log::{self, IdentityId};
use taipe_core::registry::{Capabilities, Change, PublicKey, RegistryWrite};
use taipe_proto::backup::v1::{Record, record};
use taipe_sqlite::{SqliteRegistry, restoring_marker};
use tempfile::TempDir;

mod support;

/// Identities each backup holds beside the collector's, enough that their
/// audit records take more than one replay.
const IDENTITIES: u16 = 300;

use support::{BIN, Collector, Server, WITHIN, register};

fn admin(dir: &Path) -> Command {
    let mut command = Command::new(BIN);
    command
        .arg("admin")
        .arg("--socket")
        .arg(dir.join("admin.sock"))
        .arg("--backup-socket")
        .arg(dir.join("backup.sock"));
    command
}

fn ran(command: &mut Command) -> Output {
    command.stdin(Stdio::null()).output().unwrap()
}

fn succeeded(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn wait_for(mut done: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + WITHIN;
    while !done() {
        assert!(Instant::now() < deadline, "no {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until `server` reports it is starting, past which its sockets
/// take connections.
fn ready(server: &Server) {
    server.reported("starting", 1);
}

/// Returns a line of about `len` letters no compressor shortens much,
/// different for each `seed`.
fn noise(seed: u64, len: usize) -> String {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'a' + u8::try_from(state % 26).unwrap())
        })
        .collect()
}

/// Returns every record of the file at `path`, read strictly.
fn records(path: &Path) -> Vec<Record> {
    let mut reader = Reader::new();
    reader.push(&fs::read(path).unwrap());
    let mut records = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        let Event::Record(record) = event else {
            panic!("{event:?}");
        };
        records.push(record);
    }
    reader.finish().unwrap();
    records
}

/// Writes `records` at `path` as a backup, with a header and a trailer of
/// the writer's own in place of theirs.
fn rewritten(path: &Path, records: &[Record]) {
    let mut writer = Writer::new(Kind::Backup).unwrap();
    for record in records {
        if !matches!(
            record.body,
            Some(record::Body::Header(_) | record::Body::Trailer(_))
        ) {
            writer.push(record).unwrap();
        }
    }
    writer.finish().unwrap();
    let mut out = Vec::new();
    writer.drain_output(&mut out);
    fs::write(path, out).unwrap();
}

/// Makes a backup at `file` of a server holding the topic of [`register`],
/// another topic, and entries in the first, of 60 kB each if `large`, and
/// returns the head its collector reached.
async fn backed_up(file: &Path, large: bool) -> log::Head {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let mut registry = SqliteRegistry::open(dir.path().join("data")).unwrap();
    for n in 0..IDENTITIES {
        let mut key = [7; 32];
        key[..2].copy_from_slice(&n.to_le_bytes());
        let added = Change::AddIdentity {
            id: IdentityId([key[0], key[1], 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9]),
            name: format!("identity-{n}"),
            key: PublicKey(key),
            capabilities: Capabilities {
                read: true,
                ..Capabilities::default()
            },
            topic: Some(support::TOPIC),
        };
        registry.apply(added, Timestamp(1)).unwrap();
    }
    drop(registry);
    let server = Server::start_with_backup(dir.path(), "");
    ready(&server);
    succeeded(&ran(admin(dir.path()).args(["topic", "create", "other"])));
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for n in 0..if large { 30 } else { 10 } {
        let pad = if large {
            noise(n, 60_000)
        } else {
            String::new()
        };
        head = collector
            .append(head, &format!("{{\"n\":{n},\"pad\":\"{pad}\"}}\n"))
            .await;
    }
    collector.finish().await;
    succeeded(&ran(admin(dir.path()).arg("backup").arg(file)));
    head
}

/// Starts a server in restore mode on a fresh directory without a data
/// directory, and returns both once it serves.
fn restoring() -> (TempDir, Server) {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    ready(&server);
    (dir, server)
}

fn restore(dir: &Path, file: &Path) -> Output {
    ran(admin(dir).arg("restore").arg(file))
}

#[compio::test]
async fn a_backup_restored_and_backed_up_again_is_the_same_bytes() {
    let source = TempDir::new().unwrap();
    let first = source.path().join("first.backup");
    let head = backed_up(&first, false).await;

    let (dir, server) = restoring();
    let marker = restoring_marker(&dir.path().join("data"));
    wait_for(|| marker.exists(), "the marker of a restore");
    let restored = restore(dir.path(), &first);
    succeeded(&restored);
    let printed: serde_json::Value = serde_json::from_slice(&restored.stdout).unwrap();
    assert_eq!(printed["sections"], 2);
    let audit_records = records(&first)
        .iter()
        .filter(|record| matches!(record.body, Some(record::Body::AuditRecord(_))))
        .count();
    assert!(audit_records > usize::from(IDENTITIES));
    assert_eq!(printed["audit_records"], audit_records);
    wait_for(|| !marker.exists(), "the marker's removal");
    let worker = server.pid_of("ingest-worker");
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(worker).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    wait_for(
        || {
            server.reported("spawned", 1).iter().any(|line| {
                line["fields"]["role"] == "ingest-worker" && line["fields"]["pid"] != worker
            })
        },
        "the ingest worker spawned again",
    );
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !marker.exists(),
        "a restarted worker marked the restore again"
    );
    drop(server);

    let again = Server::start_restoring(dir.path(), "");
    let error = again.error_of("the server did not start");
    assert!(error.contains("missing or empty"), "{error}");
    drop(again);

    let server = Server::start_with_backup(dir.path(), "");
    ready(&server);
    let second = source.path().join("second.backup");
    succeeded(&ran(admin(dir.path()).arg("backup").arg(&second)));
    assert!(fs::read(&first).unwrap() == fs::read(&second).unwrap());
    let mut collector = Collector::connect(&server).await;
    collector.append(head, "{\"n\":10}\n").await;
    collector.finish().await;
}

#[compio::test]
async fn a_restore_left_unfinished_keeps_its_marker_and_the_server_from_serving() {
    let source = TempDir::new().unwrap();
    let file = source.path().join("whole.backup");
    backed_up(&file, true).await;
    let records = records(&file);
    let first_section = records
        .iter()
        .position(|record| matches!(record.body, Some(record::Body::SectionStart(_))))
        .unwrap();
    let first_end = records
        .iter()
        .position(|record| matches!(record.body, Some(record::Body::SectionEnd(_))))
        .unwrap();

    let missing = source.path().join("missing.backup");
    let mut without = records.clone();
    without.drain(first_section..=first_end);
    rewritten(&missing, &without);
    let short = source.path().join("short.backup");
    let mut shortened = records.clone();
    let last_entry = (first_section..first_end)
        .rev()
        .find(|&at| matches!(shortened[at].body, Some(record::Body::Entry(_))))
        .unwrap();
    shortened.remove(last_entry);
    rewritten(&short, &shortened);
    let cut = source.path().join("cut.backup");
    let whole = fs::read(&file).unwrap();
    assert!(whole.len() > 1 << 20, "{} bytes", whole.len());
    fs::write(&cut, &whole[..whole.len() * 3 / 4]).unwrap();

    let archive = source.path().join("archive");
    let mut writer = Writer::new(Kind::ArchiveFile).unwrap();
    let empty = Section {
        topic: support::TOPIC,
        end: log::End {
            lsn: log::Lsn(0),
            topic_chain: support::TOPIC.seed(),
        },
    };
    for body in [
        record::Body::SectionStart(empty.into_record()),
        record::Body::SectionEnd(empty.into_record()),
    ] {
        writer.push(&Record { body: Some(body) }).unwrap();
    }
    writer.finish().unwrap();
    let mut out = Vec::new();
    writer.drain_output(&mut out);
    fs::write(&archive, out).unwrap();

    for (path, said) in [
        (&archive, "is not a backup"),
        (&missing, "has no section stored to its end"),
        (&short, "does not end at LSN"),
        (&cut, "cannot read the file back"),
    ] {
        let (dir, server) = restoring();
        let refused = restore(dir.path(), path);
        assert_eq!(refused.status.code(), Some(1), "{said}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains(said), "{said}: {stderr}");
        let marker = restoring_marker(&dir.path().join("data"));
        assert!(marker.exists(), "{said}");
        drop(server);

        let serving = Server::start_with_backup(dir.path(), "");
        let error = serving.error_of("the server did not start");
        assert!(error.contains("was not finished"), "{said}: {error}");
        assert!(!serving.wait().success());
    }
}
