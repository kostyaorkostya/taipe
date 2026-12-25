//! Backups and archiving through the admin CLI, against a running server.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use strum::VariantArray;
use taipe_backup::{Convert, Kind};
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::APPENDED;
use taipe_core::log::section::{self, Section};
use taipe_core::log::{self, LogRead, Lsn, ReadLimit, TopicId};
use taipe_core::registry::{Audited, RegistryWrite, TopicState};
use taipe_proto::backup::v1::{Record, record};
use taipe_server::Process;
use taipe_sqlite::{SqliteLog, SqliteReader, SqliteRegistry, index_path, log_path};
use tempfile::TempDir;

mod support;

use support::{
    BIN, Collector, Polling, Server, TOPIC, WITHIN, admin, noise, prompt, query_cli, ran, records,
    register, rewritten, succeeded, wait_for,
};

/// Starts a server with a backup server on a fresh data directory holding
/// the topic and its writer of [`register`].
fn serving() -> (TempDir, Server) {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start_with_backup(dir.path(), "");
    wait_for(
        || dir.path().join("backup.sock").exists(),
        "a backup socket",
    );
    (dir, server)
}

/// Appends `count` lines to the topic, numbered from `first`, after `head`.
async fn append(server: &Server, head: log::Head, first: usize, count: usize) -> log::Head {
    let mut collector = Collector::connect(server).await;
    let mut head = head;
    for n in first..first + count {
        head = collector.append(head, &format!("{{\"n\":{n}}}\n")).await;
    }
    collector.finish().await;
    head
}

/// Returns the sections of `records`, each with the entries it holds.
fn sections(records: &[Record]) -> Vec<(Section, Vec<section::Entry>)> {
    let mut sections = Vec::new();
    for record in records {
        match &record.body {
            Some(record::Body::SectionStart(start)) => {
                sections.push((Section::from_record(start.clone()).unwrap(), Vec::new()));
            }
            Some(record::Body::Entry(entry)) => {
                let entry = section::Entry::from_record(entry.clone()).unwrap();
                sections.last_mut().unwrap().1.push(entry);
            }
            _ => {}
        }
    }
    sections
}

fn audited(records: &[Record]) -> Vec<Audited> {
    records
        .iter()
        .filter_map(|record| match &record.body {
            Some(record::Body::AuditRecord(audited)) => {
                Some(Audited::from_record(audited.clone()).unwrap())
            }
            _ => None,
        })
        .collect()
}

/// Returns the entries of the topic's log up to `lsn`, as a section holds
/// them.
fn logged(dir: &Path, topic: TopicId, upto: Lsn) -> Vec<section::Entry> {
    let reader = SqliteReader::open(log_path(&dir.join("data"), topic)).unwrap();
    reader
        .read(Lsn(1), ReadLimit::UNLIMITED)
        .unwrap()
        .into_iter()
        .filter(|entry| entry.lsn <= upto)
        .map(section::Entry::from)
        .collect()
}

#[compio::test]
async fn a_backup_of_a_serving_server_holds_the_registry_and_each_log_up_to_its_end() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 20).await;
    let file = dir.path().join("backup");
    let mut backing_up = admin(dir.path())
        .arg("backup")
        .arg(&file)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    append(&server, head, 20, 20).await;
    let output = wait_output(&mut backing_up);
    succeeded(&output);

    let records = records(&file);
    let registry = SqliteRegistry::open(dir.path().join("data")).unwrap();
    assert_eq!(audited(&records), registry.audit(0, 100).unwrap());
    let sections = sections(&records);
    assert_eq!(sections.len(), 1);
    let (section, entries) = &sections[0];
    assert_eq!(section.topic, TOPIC);
    assert!(section.end.lsn >= Lsn(20));
    assert_eq!(*entries, logged(dir.path(), TOPIC, section.end.lsn));
    let printed: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(printed["sections"], 1);
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(!said.contains("lost entries"), "{said}");
}

fn wait_output(child: &mut Child) -> Output {
    let deadline = SystemClock.now() + WITHIN;
    while child.try_wait().unwrap().is_none() {
        assert!(SystemClock.now() < deadline, "the admin CLI did not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    std::io::Read::read_to_end(child.stdout.as_mut().unwrap(), &mut stdout).unwrap();
    std::io::Read::read_to_end(child.stderr.as_mut().unwrap(), &mut stderr).unwrap();
    Output {
        status: child.wait().unwrap(),
        stdout,
        stderr,
    }
}

#[compio::test]
async fn two_backups_of_unchanged_storage_are_the_same_bytes() {
    let (dir, server) = serving();
    append(&server, log::Head::empty(0), 0, 30).await;
    let files: Vec<PathBuf> = ["one", "two"]
        .iter()
        .map(|name| dir.path().join(name))
        .collect();
    for file in &files {
        succeeded(&ran(admin(dir.path()).arg("backup").arg(file)));
    }
    assert_eq!(fs::read(&files[0]).unwrap(), fs::read(&files[1]).unwrap());
    let stdout = ran(admin(dir.path()).args(["backup", "--", "-"]));
    succeeded(&stdout);
    assert_eq!(stdout.stdout, fs::read(&files[0]).unwrap());
}

/// Returns the admin CLI of [`admin`], run through a shell that first sets
/// the umask to `umask`, so that the test process keeps its own.
fn admin_under_umask(dir: &Path, umask: &str) -> Command {
    let mut shell = Command::new("/bin/sh");
    shell
        .arg("-c")
        .arg(format!("umask {umask}; exec \"$0\" \"$@\""))
        .arg(BIN)
        .arg("admin")
        .arg("--socket")
        .arg(dir.join("admin.sock"))
        .arg("--backup-socket")
        .arg(dir.join("backup.sock"));
    shell
}

fn mode_of(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

/// Backs a server up to a new file under `umask` and returns the file's mode.
async fn backed_up_under(umask: &str) -> u32 {
    let (dir, server) = serving();
    append(&server, log::Head::empty(0), 0, 1).await;
    let file = dir.path().join("backup");
    succeeded(&ran(admin_under_umask(dir.path(), umask)
        .arg("backup")
        .arg(&file)));
    mode_of(&file)
}

/// Archives the topic to a new file under `umask` and returns the file's
/// mode.
async fn archived_under(umask: &str) -> u32 {
    let (dir, server) = serving();
    append(&server, log::Head::empty(0), 0, 1).await;
    let file = dir.path().join("topic.archive");
    succeeded(&ran(admin_under_umask(dir.path(), umask)
        .args(["topic", "archive", "topic", "--yes"])
        .arg(&file)));
    mode_of(&file)
}

#[compio::test]
async fn a_backup_file_has_mode_0600_under_umask_022() {
    assert_eq!(backed_up_under("022").await, 0o600);
}

#[compio::test]
async fn a_backup_file_has_mode_0600_under_umask_000() {
    assert_eq!(backed_up_under("000").await, 0o600);
}

#[compio::test]
async fn an_archive_file_has_mode_0600_under_umask_022() {
    assert_eq!(archived_under("022").await, 0o600);
}

#[compio::test]
async fn an_archive_file_has_mode_0600_under_umask_000() {
    assert_eq!(archived_under("000").await, 0o600);
}

#[compio::test]
async fn a_backup_file_is_written_under_a_umask_that_clears_its_owners_read() {
    assert_eq!(backed_up_under("400").await, 0o200);
}

#[compio::test]
async fn an_archive_file_is_written_and_checked_under_a_umask_that_clears_its_owners_read() {
    assert_eq!(archived_under("400").await, 0o200);
}

#[test]
fn the_same_entries_appended_at_other_times_back_up_to_other_bytes() {
    let lines: Vec<log::Line> = (0..30)
        .map(|n| log::Line::Whole(format!("{{\"n\":{n}}}\n").into()))
        .collect();
    let backups = [APPENDED, Timestamp(APPENDED.0 + 86_400_000)].map(|at| {
        let dir = TempDir::new().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        register(dir.path());
        written(dir.path(), "/a.jsonl", "h", lines.clone(), at);
        let log = SqliteReader::open(log_path(&dir.path().join("data"), TOPIC)).unwrap();
        let stream = log::StreamId::new(support::WRITER, "/a.jsonl");
        assert_eq!(log.streams(None, 2).unwrap(), [(stream, at)]);
        drop(log);
        let _server = Server::start_with_backup(dir.path(), "");
        wait_for(
            || dir.path().join("backup.sock").exists(),
            "a backup socket",
        );
        let file = dir.path().join("backup");
        succeeded(&ran(admin(dir.path()).arg("backup").arg(&file)));
        fs::read(file).unwrap()
    });
    assert_ne!(backups[0], backups[1]);
}

#[compio::test]
async fn an_archiving_removes_the_log_and_index_and_denies_every_access() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 10).await;
    let data = dir.path().join("data");
    wait_for(|| index_path(&data, TOPIC).exists(), "index");
    let file = dir.path().join("topic.archive");
    let archived = ran(admin(dir.path())
        .args(["topic", "archive", "topic"])
        .arg(&file)
        .arg("--yes"));
    succeeded(&archived);
    let printed: serde_json::Value = serde_json::from_slice(&archived.stdout).unwrap();
    assert_eq!(printed["state"], "archived");
    assert_eq!(printed["end"]["lsn"], 10);

    let records = records(&file);
    let sections = sections(&records);
    assert_eq!(sections.len(), 1);
    assert_eq!(sections[0].1.len(), 10);
    let registry = SqliteRegistry::open(&data).unwrap().registry().unwrap();
    assert_eq!(
        registry.topic(TOPIC).unwrap().state,
        TopicState::Archived(sections[0].0.end)
    );
    assert_eq!(registry.operation(), None);
    wait_for(|| !log_path(&data, TOPIC).exists(), "removal of the log");
    wait_for(
        || !index_path(&data, TOPIC).exists(),
        "removal of the index",
    );

    let mut collector = Collector::connect(&server).await;
    let append = log::Append::continuing(
        head,
        log::Harness::from("claude-code-cli"),
        vec![log::Line::Whole("{}\n".into())],
    );
    collector.client.append(b"/s.jsonl", &append).unwrap();
    assert!(matches!(
        collector.event().await,
        Some(taipe_wire::ingest::Event::Append {
            answer: Err(taipe_wire::ingest::AppendFailure::Failure(
                taipe_wire::ingest::Failure::Denied
            )),
            ..
        })
    ));
}

#[compio::test]
async fn an_archiving_not_confirmed_leaves_the_topic_written() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 5).await;
    let file = dir.path().join("topic.archive");
    let declined = ran(admin(dir.path())
        .args(["topic", "archive", "topic"])
        .arg(&file));
    assert_eq!(declined.status.code(), Some(1));
    let said = String::from_utf8_lossy(&declined.stderr);
    assert!(said.contains("not confirmed"), "{said}");
    assert!(file.exists());
    let registry = SqliteRegistry::open(dir.path().join("data"))
        .unwrap()
        .registry()
        .unwrap();
    assert_eq!(
        registry.topic(TOPIC).unwrap().state,
        TopicState::Live { unarchived: None }
    );
    written_again(dir.path(), &server, head).await;
}

/// Returns the two ends of a fresh pseudo-terminal: the side a test drives,
/// and the terminal a command reads as its standard input.
fn terminal() -> (fs::File, fs::File) {
    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    let controller = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&controller).unwrap();
    unlockpt(&controller).unwrap();
    let name = ptsname(&controller, Vec::new()).unwrap();
    let terminal = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(name.to_str().unwrap())
        .unwrap();
    (fs::File::from(controller), terminal)
}

/// Starts an archiving of the topic to `file` on a terminal, and returns
/// it once it asks whether to go on, with the terminal's side to answer on.
fn asking(dir: &Path, file: &Path) -> (Child, fs::File) {
    let (controller, terminal) = terminal();
    let mut archiving = admin(dir)
        .args(["topic", "archive", "topic"])
        .arg(file)
        .stdin(Stdio::from(terminal))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = archiving.stderr.take().unwrap();
    let mut said = Vec::new();
    let deadline = SystemClock.now() + WITHIN;
    while !String::from_utf8_lossy(&said).contains("[y/N]") {
        assert!(SystemClock.now() < deadline, "the CLI never asked");
        let mut chunk = [0; 256];
        let read = std::io::Read::read(&mut stderr, &mut chunk).unwrap();
        assert_ne!(read, 0, "the CLI ended: {}", String::from_utf8_lossy(&said));
        said.extend_from_slice(&chunk[..read]);
    }
    std::thread::spawn(move || {
        let mut chunk = [0; 256];
        while std::io::Read::read(&mut stderr, &mut chunk).is_ok_and(|read| read > 0) {}
    });
    (archiving, controller)
}

/// Waits until the topic's log holds no record of a stop, and appends to
/// it after `head`.
async fn written_again(dir: &Path, server: &Server, head: log::Head) {
    let path = log_path(&dir.join("data"), TOPIC);
    wait_for(
        || {
            SqliteReader::open(&path)
                .and_then(|reader| LogRead::stopped(&reader))
                .is_ok_and(|stopped| stopped.is_none())
        },
        "the log resumed",
    );
    let registry = || {
        SqliteRegistry::open(dir.join("data"))
            .unwrap()
            .registry()
            .unwrap()
    };
    wait_for(|| registry().operation().is_none(), "the operation's end");
    assert_eq!(
        registry().topic(TOPIC).unwrap().state,
        TopicState::Live { unarchived: None }
    );
    append(server, head, 100, 1).await;
}

#[compio::test]
async fn an_archiving_whose_cli_is_killed_once_its_file_is_written_leaves_the_topic_written() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 5).await;
    let file = dir.path().join("topic.archive");
    let (mut archiving, _controller) = asking(dir.path(), &file);
    assert_eq!(sections(&records(&file))[0].1.len(), 5);
    archiving.kill().unwrap();
    archiving.wait().unwrap();
    written_again(dir.path(), &server, head).await;
}

#[compio::test]
async fn an_archiving_whose_admin_server_is_killed_leaves_the_topic_written() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 5).await;
    let file = dir.path().join("topic.archive");
    let (mut archiving, mut controller) = asking(dir.path(), &file);
    let admin_server = server.pid_of("admin");
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(admin_server).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    wait_for(
        || server.pid_of("admin") != admin_server,
        "a new admin server",
    );
    written_again(dir.path(), &server, head).await;
    std::io::Write::write_all(&mut controller, b"y\n").unwrap();
    let status = archiving.wait().unwrap();
    assert_eq!(status.code(), Some(1));
    let registry = SqliteRegistry::open(dir.path().join("data"))
        .unwrap()
        .registry()
        .unwrap();
    assert_eq!(
        registry.topic(TOPIC).unwrap().state,
        TopicState::Live { unarchived: None }
    );
}

#[compio::test]
async fn a_command_during_a_backup_is_refused_as_busy() {
    use taipe_wire::admin::{AdminClient, AdminRequest};
    let (dir, _server) = serving();
    let mut held = std::os::unix::net::UnixStream::connect(dir.path().join("admin.sock")).unwrap();
    let mut client = AdminClient::new();
    client.send(AdminRequest::BeginBackup).unwrap();
    let mut out = Vec::new();
    client.drain_output(&mut out);
    std::io::Write::write_all(&mut held, &out).unwrap();
    let mut chunk = [0; 4096];
    while client.next_event().unwrap().is_none() {
        let read = std::io::Read::read(&mut held, &mut chunk).unwrap();
        assert_ne!(read, 0);
        client.push(&chunk[..read]);
    }

    let refused = ran(admin(dir.path()).args(["topic", "list"]));
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("serves another connection"), "{said}");
    drop(held);
}

#[compio::test]
async fn an_archiving_to_a_file_already_there_or_without_a_backup_server_leaves_the_topic_written()
{
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 2).await;
    let file = dir.path().join("taken");
    fs::write(&file, b"kept").unwrap();
    let refused = ran(admin(dir.path())
        .args(["topic", "archive", "topic", "--yes"])
        .arg(&file));
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("taken"), "{said}");
    assert_eq!(fs::read(&file).unwrap(), b"kept");

    let unreachable = ran(Command::new(BIN)
        .arg("admin")
        .arg("--socket")
        .arg(dir.path().join("admin.sock"))
        .arg("--backup-socket")
        .arg(dir.path().join("absent.sock"))
        .args(["backup", "elsewhere"]));
    assert_eq!(unreachable.status.code(), Some(1));
    let said = String::from_utf8_lossy(&unreachable.stderr);
    assert!(said.contains("backup server"), "{said}");
    written_again(dir.path(), &server, head).await;
}

#[compio::test]
async fn a_backup_to_a_file_already_there_is_refused_leaving_it_as_it_was() {
    let (dir, server) = serving();
    append(&server, log::Head::empty(0), 0, 1).await;
    let file = dir.path().join("taken");
    fs::write(&file, b"kept").unwrap();
    let refused = ran(admin(dir.path()).arg("backup").arg(&file));
    assert_eq!(refused.status.code(), Some(1));
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("taken"), "{said}");
    assert_eq!(fs::read(&file).unwrap(), b"kept");
}

/// Archives the topic to `file`, waiting until its log is removed.
fn archived(dir: &Path, file: &Path) {
    succeeded(&ran(admin(dir)
        .args(["topic", "archive", "topic", "--yes"])
        .arg(file)));
    let data = dir.join("data");
    wait_for(|| !log_path(&data, TOPIC).exists(), "removal of the log");
}

fn unarchive(dir: &Path, file: &Path) -> Output {
    ran(admin(dir).args(["topic", "unarchive", "topic"]).arg(file))
}

#[compio::test]
async fn an_unarchiving_gives_back_every_entry_and_head_it_archived() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 10).await;
    let file = dir.path().join("topic.archive");
    archived(dir.path(), &file);

    let unarchived = unarchive(dir.path(), &file);
    succeeded(&unarchived);
    let printed: serde_json::Value = serde_json::from_slice(&unarchived.stdout).unwrap();
    assert_eq!(printed["state"], "live");
    let (section, entries) = sections(&records(&file)).remove(0);
    assert_eq!(logged(dir.path(), TOPIC, Lsn::MAX), entries);
    let data = dir.path().join("data");
    let reader = SqliteReader::open(log_path(&data, TOPIC)).unwrap();
    assert_eq!(LogRead::end(&reader).unwrap(), section.end);
    let registry = SqliteRegistry::open(&data).unwrap().registry().unwrap();
    assert_eq!(
        registry.topic(TOPIC).unwrap().state,
        TopicState::Live {
            unarchived: Some(section.end)
        }
    );
    assert_eq!(registry.operation(), None);
    append(&server, head, 10, 1).await;
}

/// Leaves the topic of [`register`] live with an end it was unarchived at
/// and no log, as an unarchiving completed before its log is in place does,
/// and returns that end.
fn strand(dir: &Path) -> log::End {
    let mut registry = SqliteRegistry::open(dir.join("data")).unwrap();
    let end = log::End {
        lsn: Lsn(3),
        topic_chain: TOPIC.seed(),
    };
    registry
        .apply(
            taipe_core::registry::Change::ArchiveTopic { id: TOPIC, end },
            taipe_core::index::Timestamp(1),
        )
        .unwrap();
    registry
        .begin(taipe_core::registry::Operation::Unarchiving {
            id: taipe_core::registry::OperationId([9; 16]),
            topic: TOPIC,
            end,
        })
        .unwrap();
    registry
        .apply(
            taipe_core::registry::Change::UnarchiveTopic { id: TOPIC },
            taipe_core::index::Timestamp(2),
        )
        .unwrap();
    end
}

#[compio::test]
async fn a_topic_unarchived_without_its_log_is_neither_written_archived_nor_backed_up() {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let end = strand(dir.path());
    let server = Server::start_with_backup(dir.path(), "");
    wait_for(
        || dir.path().join("backup.sock").exists(),
        "a backup socket",
    );
    let data = dir.path().join("data");

    let file = dir.path().join("topic.archive");
    for _ in 0..2 {
        let started = SystemClock.now();
        let archived = ran(admin(dir.path())
            .args(["topic", "archive", "topic"])
            .arg(&file)
            .arg("--yes"));
        assert_eq!(archived.status.code(), Some(1));
        let said = String::from_utf8_lossy(&archived.stderr);
        assert!(said.contains("unarchived without its log"), "{said}");
        assert!((SystemClock.now() - started) < WITHIN);
        assert!(!file.exists());
        let registry = || SqliteRegistry::open(&data).unwrap().registry().unwrap();
        wait_for(|| registry().operation().is_none(), "the operation's end");
        assert_eq!(
            registry().topic(TOPIC).unwrap().state,
            TopicState::Live {
                unarchived: Some(end)
            }
        );
    }
    let backed_up = ran(admin(dir.path())
        .arg("backup")
        .arg(dir.path().join("backup")));
    assert_eq!(backed_up.status.code(), Some(1));

    let mut collector = Collector::connect(&server).await;
    let append = log::Append::continuing(
        log::Head::empty(0),
        log::Harness::from("claude-code-cli"),
        vec![log::Line::Whole("{}\n".into())],
    );
    collector.client.append(b"/s.jsonl", &append).unwrap();
    assert!(matches!(
        collector.event().await,
        Some(taipe_wire::ingest::Event::Append {
            answer: Err(taipe_wire::ingest::AppendFailure::Failure(
                taipe_wire::ingest::Failure::Unavailable
            )),
            ..
        })
    ));
    assert!(!log_path(&data, TOPIC).exists());
}

/// Waits until no operation is in progress, and checks that the topic is
/// archived with no log left of it, staged or in place.
fn still_archived(dir: &Path) {
    let data = dir.join("data");
    let registry = || SqliteRegistry::open(&data).unwrap().registry().unwrap();
    wait_for(|| registry().operation().is_none(), "the operation's end");
    assert!(matches!(
        registry().topic(TOPIC).unwrap().state,
        TopicState::Archived(_)
    ));
    let left = || -> Vec<_> {
        fs::read_dir(data.join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    };
    wait_for(|| left().is_empty(), "no log left");
}

#[compio::test]
async fn an_archive_file_of_another_topic_or_end_changed_or_cut_short_is_refused() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 5).await;
    let file = dir.path().join("topic.archive");
    archived(dir.path(), &file);
    let records = records(&file);

    let moved = |change: fn(&mut Section)| {
        let mut moved = records.clone();
        for record in &mut moved {
            if let Some(record::Body::SectionStart(section) | record::Body::SectionEnd(section)) =
                &mut record.body
            {
                let mut changed = Section::from_record(section.clone()).unwrap();
                change(&mut changed);
                *section = changed.into_record();
            }
        }
        moved
    };
    let elsewhere = moved(|section| section.topic = TopicId([2; 16]));
    let earlier = moved(|section| section.end.lsn = Lsn(4));
    let mut malformed = records.clone();
    for record in &mut malformed {
        if let Some(record::Body::SectionStart(section) | record::Body::SectionEnd(section)) =
            &mut record.body
        {
            section.topic.truncate(3);
        }
    }
    let mut changed = records.clone();
    let Some(record::Body::Entry(entry)) = &mut changed[3].body else {
        panic!("{:?}", changed[3]);
    };
    entry.redacted = !entry.redacted;
    let whole = fs::read(&file).unwrap();
    for (name, said) in [
        ("elsewhere", "not an archive file of the topic"),
        ("earlier", "not an archive file of the topic"),
        (
            "changed",
            "does not end at the LSN and topic chain it names, LSN 5",
        ),
        (
            "malformed",
            "the file holds a malformed record: an id is not 16 bytes",
        ),
        ("short", "not an archive file of the topic"),
    ] {
        let path = dir.path().join(name);
        match name {
            "elsewhere" => rewritten(&path, Kind::ArchiveFile, &elsewhere),
            "earlier" => rewritten(&path, Kind::ArchiveFile, &earlier),
            "changed" => rewritten(&path, Kind::ArchiveFile, &changed),
            "malformed" => rewritten(&path, Kind::ArchiveFile, &malformed),
            _ => fs::write(&path, &whole[..whole.len() / 2]).unwrap(),
        }
        let refused = unarchive(dir.path(), &path);
        assert_eq!(refused.status.code(), Some(1), "{name}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains(said), "{name}: {stderr}");
        still_archived(dir.path());
    }
    succeeded(&unarchive(dir.path(), &file));
    append(&server, head, 5, 1).await;
}

#[compio::test]
async fn an_unarchiving_whose_cli_is_killed_mid_section_leaves_the_topic_archived() {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let server = Server::start_with_backup(dir.path(), "[backup]\nbatch_bytes = 65536\n");
    wait_for(
        || dir.path().join("backup.sock").exists(),
        "a backup socket",
    );
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for n in 0..40 {
        let line = format!("{{\"n\":{n},\"pad\":\"{}\"}}\n", noise(n, 60_000));
        head = collector.append(head, &line).await;
    }
    collector.finish().await;
    let file = dir.path().join("topic.archive");
    archived(dir.path(), &file);
    let whole = fs::read(&file).unwrap();
    assert!(whole.len() > 1 << 20, "{} bytes", whole.len());

    let mut unarchiving = admin(dir.path())
        .args(["topic", "unarchive", "topic", "--", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = unarchiving.stdin.take().unwrap();
    std::io::Write::write_all(&mut stdin, &whole[..whole.len() / 2]).unwrap();
    let logs = dir.path().join("data/logs");
    let staged = || {
        fs::read_dir(&logs).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains("unarchive")
        })
    };
    wait_for(staged, "a staged log");
    unarchiving.kill().unwrap();
    unarchiving.wait().unwrap();
    drop(stdin);
    still_archived(dir.path());

    succeeded(&unarchive(dir.path(), &file));
    let (_, entries) = sections(&records(&file)).remove(0);
    assert_eq!(logged(dir.path(), TOPIC, Lsn::MAX), entries);
    append(&server, head, 40, 1).await;
}

/// Stops or continues the process `pid` with `signal`.
fn signal(pid: i32, signal: rustix::process::Signal) {
    rustix::process::kill_process(rustix::process::Pid::from_raw(pid).unwrap(), signal).unwrap();
}

#[compio::test]
async fn an_unarchiving_begun_before_the_archived_log_was_removed_replaces_it() {
    let (dir, server) = serving();
    let head = append(&server, log::Head::empty(0), 0, 5).await;
    let file = dir.path().join("topic.archive");
    let (mut archiving, mut terminal) = asking(dir.path(), &file);
    let worker = server.pid_of("ingest-worker");
    signal(worker, rustix::process::Signal::STOP);
    std::io::Write::write_all(&mut terminal, b"y\n").unwrap();
    assert!(archiving.wait().unwrap().success());
    let data = dir.path().join("data");
    let registry = || SqliteRegistry::open(&data).unwrap().registry().unwrap();
    assert!(matches!(
        registry().topic(TOPIC).unwrap().state,
        TopicState::Archived(_)
    ));
    assert!(log_path(&data, TOPIC).exists());

    let unarchiving = admin(dir.path())
        .args(["topic", "unarchive", "topic"])
        .arg(&file)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for(|| registry().operation().is_some(), "the unarchiving");
    signal(worker, rustix::process::Signal::CONT);
    succeeded(&unarchiving.wait_with_output().unwrap());
    let (section, entries) = sections(&records(&file)).remove(0);
    assert_eq!(logged(dir.path(), TOPIC, Lsn::MAX), entries);
    assert_eq!(
        registry().topic(TOPIC).unwrap().state,
        TopicState::Live {
            unarchived: Some(section.end)
        }
    );
    append(&server, head, 5, 1).await;
}

/// Searches the topic for `text` until a hit shows it, and returns the
/// first hit's reference.
fn found(dial: &mut Polling, text: &str) -> String {
    let deadline = SystemClock.now() + WITHIN;
    loop {
        let (ok, out, err) = query_cli(dial, &["search", text]);
        if ok && out.contains(text) {
            let first = out.lines().next().unwrap();
            return first.strip_prefix("1. ").unwrap_or(first).to_owned();
        }
        assert!(
            SystemClock.now() < deadline,
            "{text} never found: {out}{err}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[compio::test]
async fn a_topic_archived_and_unarchived_twice_is_searched_and_written_again() {
    let (dir, server) = serving();
    let issued =
        ran(admin(dir.path()).args(["identity", "issue", "agent", "--allow", "topic=read,search"]));
    succeeded(&issued);
    let credential = dir.path().join("agent.json");
    fs::write(&credential, &issued.stdout).unwrap();
    let address = server.address("query");
    let mut dial = Polling::new(
        taipe::TcpDial {
            server: address.to_string(),
            addresses: vec![address],
            credential: taipe_client::Credential::load(&credential).unwrap(),
            random: std::sync::Arc::new(taipe_wire::OsRandom),
            clock: std::rc::Rc::new(taipe_core::clock::SystemClock),
        },
        &credential,
    );

    let mut collector = Collector::connect_as(&server, &support::WRITER_KEY).await;
    let mut head = log::Head::empty(0);
    for (uuid, ts, text) in [
        ("u-1", "2026-11-09T10:00:00Z", "set up the build"),
        (
            "u-2",
            "2026-11-09T10:01:00Z",
            "zigbuild says connection refused",
        ),
        ("u-3", "2026-11-09T10:02:00Z", "try the other port"),
    ] {
        head = collector.append(head, &prompt(uuid, ts, text)).await;
    }
    collector.finish().await;
    found(&mut dial, "other port");

    for round in 0..2 {
        let file = dir.path().join(format!("topic-{round}.archive"));
        archived(dir.path(), &file);
        succeeded(&unarchive(dir.path(), &file));
        let named = found(&mut dial, "connection refused");
        let (ok, shown, err) = query_cli(&mut dial, &["show", &named, "-C", "1"]);
        assert!(ok, "{err}");
        assert!(shown.contains("set up the build"), "{shown}");
        assert!(shown.contains("try the other port"), "{shown}");
    }

    let mut collector = Collector::connect_as(&server, &support::WRITER_KEY).await;
    collector
        .append(
            head,
            &prompt("u-4", "2026-11-09T10:03:00Z", "the port was taken"),
        )
        .await;
    collector.finish().await;
    found(&mut dial, "port was taken");
}

/// Appends lines of transcripts to the topic until its trainable bytes pass
/// the first training's threshold, and returns the head reached.
async fn trainable(server: &Server) -> log::Head {
    let mut collector = Collector::connect(server).await;
    let mut head = log::Head::empty(0);
    for line in taipe_core::log::conformance::records(0, 700) {
        head = collector
            .append(head, std::str::from_utf8(&line).unwrap())
            .await;
    }
    collector.finish().await;
    head
}

#[compio::test]
async fn an_unarchived_log_has_a_dictionary_once_its_section_passes_the_training_threshold() {
    let (dir, server) = serving();
    trainable(&server).await;
    let file = dir.path().join("topic.archive");
    archived(dir.path(), &file);
    succeeded(&unarchive(dir.path(), &file));
    drop(server);
    let log = SqliteLog::open(log_path(&dir.path().join("data"), TOPIC)).unwrap();
    assert!(log::LogWrite::trainable(&log).unwrap().trained > 0);
}

/// Writes `lines` to the topic's log as a stream of `path` in `harness`,
/// appended at `at`.
fn written(dir: &Path, path: &str, harness: &str, lines: Vec<log::Line>, at: Timestamp) {
    let file = log_path(&dir.join("data"), TOPIC);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    let mut log = SqliteLog::create(file, TOPIC).unwrap();
    let stream = log::StreamId::new(support::WRITER, path.to_owned());
    let mut head = log::Head::empty(0);
    let mut lines = lines.into_iter().peekable();
    while lines.peek().is_some() {
        let append: Vec<log::Line> = lines.by_ref().take(4096).collect();
        let next = head.extended(&append);
        let append = log::Append::continuing(head, log::Harness::from(harness), append);
        let appended = log::LogWrite::append(&mut log, &stream, append, &log::Unredacted, at);
        assert_eq!(appended.unwrap().0, log::Appended::Committed(next));
        head = next;
    }
}

/// Starts a server with a backup server, outside any cgroup, checks that
/// the backup server's `RLIMIT_DATA` is its floor, and returns the floor.
fn serving_at_the_floor(dir: &Path) -> (Server, u64) {
    let server = Server::start_with_backup(dir, "[starter]\ncgroups = \"off\"\n");
    wait_for(|| dir.join("backup.sock").exists(), "a backup socket");
    let limits = server.reported("limits", Process::VARIANTS.len());
    let backup = Process::Backup.name();
    let floor = limits
        .iter()
        .find(|line| line["fields"]["role"] == backup)
        .unwrap()["fields"]["memory"]
        .as_u64()
        .unwrap();
    let listed = fs::read_to_string(format!("/proc/{}/limits", server.pid_of(backup))).unwrap();
    let data = listed
        .lines()
        .find(|line| line.starts_with("Max data size"))
        .unwrap();
    let limit = floor.to_string();
    assert_eq!(
        data.split_whitespace().collect::<Vec<_>>(),
        ["Max", "data", "size", &limit, &limit, "bytes"]
    );
    (server, floor)
}

/// Backs the topic up and checks that the file holds each of its entries,
/// up to `end`.
fn backed_up(dir: &Path, end: Lsn) {
    let file = dir.join("backup");
    succeeded(&ran(admin(dir).arg("backup").arg(&file)));
    let (section, entries) = sections(&records(&file)).remove(0);
    assert_eq!(section.end.lsn, end);
    assert_eq!(entries, logged(dir, TOPIC, end));
}

#[test]
fn a_backup_of_one_byte_lines_of_the_longest_path_and_harness_stays_within_the_backup_servers_limit()
 {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let count = 2 * taipe_roles::backup::Backup::READ_ENTRIES + 1;
    let path = format!("/{}", "p".repeat(taipe_wire::ingest::MAX_PATH - 1));
    let harness = "h".repeat(taipe_wire::ingest::MAX_HARNESS);
    let line = log::Line::Whole(bytes::Bytes::from_static(b"\n"));
    written(dir.path(), &path, &harness, vec![line; count], APPENDED);
    let (_server, _) = serving_at_the_floor(dir.path());
    backed_up(dir.path(), Lsn(u64::try_from(count).unwrap()));
}

#[test]
fn a_backup_of_a_stub_of_a_line_longer_than_the_backup_servers_limit_stays_within_it() {
    let dir = TempDir::new().unwrap();
    fs::create_dir(dir.path().join("data")).unwrap();
    register(dir.path());
    let line = vec![b'x'; (256 << 20) + 1];
    let len = line.len() as u64;
    let stub = log::stub::Stub::of(&line, 64 << 10, 1).unwrap();
    drop(line);
    written(
        dir.path(),
        "/s.jsonl",
        "claude-code-cli",
        vec![log::Line::Stub(stub)],
        APPENDED,
    );
    let (_server, floor) = serving_at_the_floor(dir.path());
    assert!(len > floor, "{len} {floor}");
    backed_up(dir.path(), Lsn(1));
}
