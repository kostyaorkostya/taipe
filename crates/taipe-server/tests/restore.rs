//! Restores through the admin CLI, against a server in restore mode.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;

use taipe_backup::{Convert, Kind, Writer};
use taipe_core::index::Timestamp;
use taipe_core::log::section::Section;
use taipe_core::log::{
    self, IdentityId, LogRead, Lsn, Problem, ProblemKind, ReadLimit, Scrub, TopicId,
};
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, MAX_FIRST_ALLOWANCES, PublicKey, RegistryWrite, Topic,
};
use taipe_proto::backup::v1::{Record, record};
use taipe_sqlite::{SqliteLog, SqliteReader, SqliteRegistry, log_path, restoring_marker};
use tempfile::TempDir;

mod support;

/// Identities each backup holds beside the collector's, enough that their
/// audit records take more than one replay.
const IDENTITIES: u16 = 300;

/// The name each backup's server grants twice, the second time replacing
/// the first identity.
const REPLACED: &str = "replaced";

use support::{
    Collector, Server, admin, noise, ran, records, register, rewritten, succeeded, wait_for,
};

/// Waits until `server` reports it is starting, past which its sockets
/// take connections.
fn ready(server: &Server) {
    server.reported("starting", 1);
}

/// Returns the topics and identities the registry under `dir` holds.
fn held(dir: &Path) -> (Vec<Topic>, Vec<Identity>) {
    let registry = SqliteRegistry::open(dir.join("data"))
        .unwrap()
        .registry()
        .unwrap();
    (
        registry.topics().cloned().collect(),
        registry.identities().cloned().collect(),
    )
}

/// Applies to `registry` an identity added with the most first allowances,
/// of topics deleted since, then allowed and disallowed a topic and `list`.
fn allow_and_disallow(registry: &mut SqliteRegistry) {
    let topics: Vec<TopicId> = (0..MAX_FIRST_ALLOWANCES)
        .map(|n| {
            let mut id = [5; 16];
            id[..8].copy_from_slice(&u64::try_from(n).unwrap().to_le_bytes());
            TopicId(id)
        })
        .collect();
    let id = IdentityId([8; 16]);
    let mut changes: Vec<Change> = topics
        .iter()
        .zip(0..)
        .map(|(topic, n)| Change::CreateTopic {
            id: *topic,
            name: format!("gone-{n}"),
        })
        .collect();
    changes.push(Change::AddIdentity {
        id,
        name: "agent".into(),
        key: PublicKey([8; 32]),
        write_topic: None,
        allowances: topics
            .iter()
            .map(|topic| (*topic, Capabilities::ALL))
            .collect(),
        list: true,
    });
    changes.extend([
        Change::Allow {
            id,
            allowance: Some((support::TOPIC, Capabilities::SEARCH)),
        },
        Change::Disallow {
            id,
            topic: Some(topics[0]),
        },
        Change::Disallow { id, topic: None },
        Change::Allow {
            id,
            allowance: None,
        },
    ]);
    changes.extend(
        topics
            .iter()
            .map(|topic| Change::DeleteTopic { id: *topic }),
    );
    for change in changes {
        registry.apply(change, Timestamp(2)).unwrap();
    }
}

/// Makes a backup at `file` of a server holding the topic of [`register`],
/// another topic, and entries in the first, of 60 kB each if `large`, and
/// returns the head its collector reached, with the topics and identities
/// its registry held.
async fn backed_up(file: &Path, large: bool) -> (log::Head, (Vec<Topic>, Vec<Identity>)) {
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
            write_topic: None,
            allowances: [(support::TOPIC, Capabilities::READ)].into(),
            list: n % 2 == 1,
        };
        registry.apply(added, Timestamp(1)).unwrap();
    }
    allow_and_disallow(&mut registry);
    drop(registry);
    let server = Server::start_with_backup(dir.path(), "");
    ready(&server);
    succeeded(&ran(admin(dir.path()).args(["topic", "create", "other"])));
    for (key, replace) in [(1, &[][..]), (2, &["--replace"][..])] {
        let key = hex::encode(PublicKey::of(&[key; 32]).0);
        let grant = ["identity", "grant", REPLACED, "--key", &key];
        succeeded(&ran(admin(dir.path())
            .args(grant)
            .args(["--allow", "other=read"])
            .args(replace)));
    }
    let audit = SqliteRegistry::open(dir.path().join("data"))
        .unwrap()
        .audit(0, usize::MAX)
        .unwrap();
    let [.., granted, revoked, added] = &audit[..] else {
        panic!("{audit:?}");
    };
    let Change::AddIdentity { id: first, key, .. } = &granted.change else {
        panic!("{granted:?}");
    };
    assert_eq!(*key, PublicKey::of(&[1; 32]));
    assert_eq!(revoked.change, Change::RevokeIdentity { id: *first });
    assert!(
        matches!(added.change, Change::AddIdentity { key, .. } if key == PublicKey::of(&[2; 32]))
    );
    assert_eq!(
        (revoked.seq + 1, revoked.at, revoked.uid),
        (added.seq, added.at, added.uid)
    );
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
    (head, held(dir.path()))
}

/// Starts a server in restore mode on a fresh directory without a data
/// directory, and returns both once it serves.
fn restoring() -> (TempDir, Server) {
    let dir = TempDir::new().unwrap();
    let server = Server::start_restoring(dir.path(), "");
    ready(&server);
    (dir, server)
}

#[test]
fn a_restoring_ingest_worker_is_handed_no_group_key() {
    let (_dir, server) = restoring();
    let fds = server
        .environment("ingest-worker")
        .into_iter()
        .find_map(|var| var.strip_prefix("TAIPE_FDS=").map(str::to_owned))
        .unwrap();
    let names: Vec<&str> = fds
        .split(',')
        .map(|named| named.split_once(':').unwrap().0)
        .collect();
    for key in ["ticket-key", "voucher-key", "connection-key-root"] {
        assert!(!names.contains(&key), "{names:?}");
    }
    assert!(names.contains(&"control"), "{names:?}");
}

fn restore(dir: &Path, file: &Path) -> Output {
    ran(admin(dir).arg("restore").arg(file))
}

#[compio::test]
async fn a_backup_restored_and_backed_up_again_is_the_same_bytes() {
    let source = TempDir::new().unwrap();
    let first = source.path().join("first.backup");
    let (head, registry) = backed_up(&first, false).await;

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

    assert_eq!(held(dir.path()), registry);
    let replaced: Vec<_> = registry
        .1
        .iter()
        .filter(|identity| identity.name == REPLACED)
        .map(|identity| (identity.key, identity.revoked))
        .collect();
    assert_eq!(replaced.len(), 2, "{replaced:?}");
    for (key, revoked) in [(1, true), (2, false)] {
        assert!(
            replaced.contains(&(PublicKey::of(&[key; 32]), revoked)),
            "{replaced:?}"
        );
    }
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
    let section_start = records
        .iter()
        .position(|record| {
            matches!(&record.body, Some(record::Body::SectionStart(section))
                if section.topic[..] == support::TOPIC.0)
        })
        .unwrap();
    let section_end = section_start
        + records[section_start..]
            .iter()
            .position(|record| matches!(record.body, Some(record::Body::SectionEnd(_))))
            .unwrap();

    let missing = source.path().join("missing.backup");
    let mut without = records.clone();
    without.drain(section_start..=section_end);
    rewritten(&missing, Kind::Backup, &without);
    let unarchived = source.path().join("unarchived.backup");
    let mut stranded = without.clone();
    let last_audited = stranded
        .iter()
        .rposition(|record| matches!(record.body, Some(record::Body::AuditRecord(_))))
        .unwrap();
    let Some(record::Body::AuditRecord(last)) = &stranded[last_audited].body else {
        unreachable!();
    };
    let last = Audited::from_record(last.clone()).unwrap();
    let Some(record::Body::SectionStart(section)) = &records[section_start].body else {
        unreachable!();
    };
    let end = Section::from_record(section.clone()).unwrap().end;
    let changes = [
        Change::ArchiveTopic {
            id: support::TOPIC,
            end,
        },
        Change::UnarchiveTopic { id: support::TOPIC },
    ];
    for (n, change) in (1..).zip(changes) {
        let audited = Audited {
            seq: last.seq + n,
            change,
            ..last.clone()
        };
        stranded.insert(
            last_audited + usize::try_from(n).unwrap(),
            Record::from(record::Body::AuditRecord(audited.into_record())),
        );
    }
    rewritten(&unarchived, Kind::Backup, &stranded);
    let short = source.path().join("short.backup");
    let mut shortened = records.clone();
    let last_entry = (section_start..section_end)
        .rev()
        .find(|&at| matches!(shortened[at].body, Some(record::Body::Entry(_))))
        .unwrap();
    shortened.remove(last_entry);
    rewritten(&short, Kind::Backup, &shortened);
    let unchanged = source.path().join("unchanged.backup");
    let mut changeless = records.clone();
    let Some(record::Body::AuditRecord(audited)) = &mut changeless[1].body else {
        panic!("{:?}", changeless[1]);
    };
    audited.change = None;
    rewritten(&unchanged, Kind::Backup, &changeless);
    let topicless = source.path().join("topicless.backup");
    let mut malformed = records.clone();
    for record in &mut malformed[section_start..=section_end] {
        if let Some(record::Body::SectionStart(section) | record::Body::SectionEnd(section)) =
            &mut record.body
        {
            section.topic.truncate(3);
        }
    }
    rewritten(&topicless, Kind::Backup, &malformed);
    let cut = source.path().join("cut.backup");
    let whole = fs::read(&file).unwrap();
    assert!(whole.len() > 1 << 20, "{} bytes", whole.len());
    fs::write(&cut, &whole[..whole.len() * 3 / 4]).unwrap();

    for (path, said) in [
        (&missing, "has no section stored to its end"),
        (&unarchived, "has no section stored to its end"),
        (&short, "does not end at the LSN and topic chain it names"),
        (&cut, "cannot read the file"),
        (&unchanged, "the file holds a malformed record"),
        (
            &topicless,
            "the file holds a malformed record: an id is not 16 bytes",
        ),
    ] {
        let (dir, server) = restoring();
        let refused = restore(dir.path(), path);
        assert_eq!(refused.status.code(), Some(1), "{said}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains(said), "{said}: {stderr}");
        assert!(
            stderr.contains("the restore failed after it began"),
            "{said}: {stderr}"
        );
        let marker = restoring_marker(&dir.path().join("data"));
        assert!(marker.exists(), "{said}");
        let again = restore(dir.path(), &file);
        assert_eq!(again.status.code(), Some(1), "{said}");
        let stderr = String::from_utf8_lossy(&again.stderr);
        assert!(
            stderr.contains("a restore has begun in the data directory"),
            "{said}: {stderr}"
        );
        assert!(!stderr.contains("the restore "), "{said}: {stderr}");
        assert!(marker.exists(), "{said}");
        assert!(
            !server
                .lines
                .lock()
                .unwrap()
                .iter()
                .any(|line| line["fields"]["message"] == "the unarchived topic has no log"),
            "{said}"
        );
        drop(server);

        let serving = Server::start_with_backup(dir.path(), "");
        let error = serving.error_of("the server did not start");
        assert!(error.contains("was not finished"), "{said}: {error}");
        assert!(!serving.wait().success());
    }
}

#[test]
fn a_restore_opens_its_file_before_it_reaches_the_admin_server() {
    let dir = TempDir::new().unwrap();
    let refused = restore(dir.path(), &dir.path().join("missing.backup"));
    assert_eq!(refused.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("cannot open"), "{stderr}");
}

/// The empty section of the topic of [`register`].
fn empty_section() -> Section {
    Section {
        topic: support::TOPIC,
        end: log::End::start(support::TOPIC),
    }
}

/// Writes at `path` a backup of no audit records and `sections`, each
/// empty.
fn backup_file(path: &Path, sections: usize) {
    let mut records = Vec::new();
    for _ in 0..sections {
        records.extend([
            Record::from(record::Body::SectionStart(empty_section().into_record())),
            Record::from(record::Body::SectionEnd(empty_section().into_record())),
        ]);
    }
    rewritten(path, Kind::Backup, &records);
}

/// Asserts that `refused`, a restore of `file`, failed with `said` after
/// the restore began, and that the server of `dir` then refuses another
/// restore of it before it begins, saying a restore has begun.
fn failed_after_it_began(dir: &Path, file: &Path, refused: &Output, said: &str) {
    assert_eq!(refused.status.code(), Some(1), "{said}");
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains(&format!("the restore failed after it began: {said}")),
        "{stderr}"
    );
    let again = restore(dir, file);
    assert_eq!(again.status.code(), Some(1), "{said}");
    let stderr = String::from_utf8_lossy(&again.stderr);
    assert!(
        stderr.contains("a restore has begun in the data directory"),
        "{said}: {stderr}"
    );
    assert!(!stderr.contains("the restore "), "{said}: {stderr}");
}

#[test]
fn a_restore_with_no_admin_server_is_refused_naming_its_socket() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("empty.backup");
    backup_file(&file, 0);
    let refused = restore(dir.path(), &file);
    assert_eq!(refused.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    let said = format!(
        "cannot reach the admin server at {}",
        dir.path().join("admin.sock").display()
    );
    assert!(stderr.contains(&said), "{stderr}");
    assert!(!stderr.contains("the restore "), "{stderr}");
}

#[test]
fn a_backup_cut_short_after_its_header_fails_after_the_restore_began() {
    let (dir, server) = restoring();
    let mut writer = Writer::new(Kind::Backup).unwrap();
    let start = record::Body::SectionStart(empty_section().into_record());
    writer.push(&Record::from(start)).unwrap();
    let mut header = Vec::new();
    writer.drain_output(&mut header);
    let cut = dir.path().join("cut.backup");
    fs::write(&cut, &header).unwrap();

    let refused = restore(dir.path(), &cut);
    let said = format!("{} is not a backup", cut.display());
    failed_after_it_began(dir.path(), &cut, &refused, &said);
    drop(server);
}

#[test]
fn a_restore_whose_backup_server_is_unreachable_fails_after_it_began() {
    for sections in [0, 1] {
        let (dir, server) = restoring();
        let file = dir.path().join("whole.backup");
        backup_file(&file, sections);
        let nowhere = dir.path().join("nowhere.sock");
        let refused = ran(Command::new(support::BIN)
            .arg("admin")
            .arg("--socket")
            .arg(dir.path().join("admin.sock"))
            .arg("--backup-socket")
            .arg(&nowhere)
            .arg("restore")
            .arg(&file));
        let said = format!("cannot reach the backup server at {}", nowhere.display());
        failed_after_it_began(dir.path(), &file, &refused, &said);
        drop(server);
    }
}

/// Writes at `path` an archive file of the topic of [`register`], empty.
fn archive_file(path: &Path) {
    let mut writer = Writer::new(Kind::ArchiveFile).unwrap();
    let empty = empty_section();
    for body in [
        record::Body::SectionStart(empty.into_record()),
        record::Body::SectionEnd(empty.into_record()),
    ] {
        writer.push(&Record::from(body)).unwrap();
    }
    writer.finish().unwrap();
    let mut out = Vec::new();
    writer.drain_output(&mut out);
    fs::write(path, out).unwrap();
}

#[compio::test]
async fn a_file_refused_before_the_restore_begins_leaves_the_server_to_take_one() {
    let source = TempDir::new().unwrap();
    let file = source.path().join("whole.backup");
    let (_, registry) = backed_up(&file, false).await;
    let missing = source.path().join("missing.backup");
    let archive = source.path().join("archive");
    archive_file(&archive);
    let text = source.path().join("text");
    fs::write(&text, "not a backup\n".repeat(100)).unwrap();
    let empty = source.path().join("empty");
    fs::write(&empty, "").unwrap();
    let directory = source.path().join("directory");
    fs::create_dir(&directory).unwrap();
    let unreadable = source.path().join("unreadable.backup");
    fs::copy(&file, &unreadable).unwrap();
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();

    let (dir, server) = restoring();
    for (path, said) in [
        (&missing, "cannot open"),
        (&unreadable, "cannot open"),
        (&archive, "is not a backup"),
        (&text, "cannot read the file"),
        (&directory, "directory: Is a directory"),
        (&empty, "is not a backup"),
    ] {
        let refused = restore(dir.path(), path);
        assert_eq!(refused.status.code(), Some(1), "{said}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains(said), "{said}: {stderr}");
        assert!(!stderr.contains("the restore "), "{said}: {stderr}");
    }
    let piped = admin(dir.path())
        .args(["restore", "--", "-"])
        .stdin(fs::File::open(&archive).unwrap())
        .output()
        .unwrap();
    assert_eq!(piped.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&piped.stderr);
    assert!(
        stderr.contains("standard input is not a backup"),
        "{stderr}"
    );

    let restored = restore(dir.path(), &file);
    succeeded(&restored);
    let printed: serde_json::Value = serde_json::from_slice(&restored.stdout).unwrap();
    assert_eq!(printed["sections"], 2);
    let marker = restoring_marker(&dir.path().join("data"));
    wait_for(|| !marker.exists(), "the marker's removal");
    drop(server);
    assert_eq!(held(dir.path()), registry);
}

#[compio::test]
async fn a_second_restore_after_one_of_an_empty_backup_is_refused_and_leaves_no_trace() {
    let source = TempDir::new().unwrap();
    let full = source.path().join("full.backup");
    backed_up(&full, false).await;
    let empty = source.path().join("empty.backup");
    {
        let dir = TempDir::new().unwrap();
        let server = Server::start_with_backup(dir.path(), "");
        ready(&server);
        succeeded(&ran(admin(dir.path()).arg("backup").arg(&empty)));
    }

    let (dir, server) = restoring();
    let data = dir.path().join("data");
    let marker = restoring_marker(&data);
    wait_for(|| marker.exists(), "the marker of a restore");
    let restored = restore(dir.path(), &empty);
    succeeded(&restored);
    let printed: serde_json::Value = serde_json::from_slice(&restored.stdout).unwrap();
    assert_eq!(
        (&printed["audit_records"], &printed["sections"]),
        (&0.into(), &0.into())
    );
    wait_for(|| !marker.exists(), "the marker's removal");

    let second = restore(dir.path(), &full);
    assert_eq!(second.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("a restore has begun in the data directory"),
        "{stderr}"
    );
    assert!(!stderr.contains("the restore "), "{stderr}");
    drop(server);

    let server = Server::start_with_backup(dir.path(), "");
    ready(&server);
    let listed = ran(admin(dir.path()).args(["topic", "list"]));
    succeeded(&listed);
    let topics: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(topics, serde_json::json!([]), "{topics}");
    drop(server);
    let registry = SqliteRegistry::open(&data).unwrap();
    assert_eq!(registry.audit(0, 10).unwrap(), []);
    assert_eq!(registry.registry().unwrap().topics().count(), 0);
    let logs: Vec<_> = fs::read_dir(data.join("logs"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| !name.to_string_lossy().starts_with('.'))
        .collect();
    assert_eq!(logs, Vec::<std::ffi::OsString>::new());
}

#[compio::test]
async fn a_restored_log_has_a_dictionary_once_its_section_passes_the_training_threshold() {
    let source = TempDir::new().unwrap();
    fs::create_dir(source.path().join("data")).unwrap();
    register(source.path());
    let server = Server::start_with_backup(source.path(), "");
    ready(&server);
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for line in log::conformance::records(0, 700) {
        head = collector
            .append(head, std::str::from_utf8(&line).unwrap())
            .await;
    }
    collector.finish().await;
    let file = source.path().join("trainable.backup");
    succeeded(&ran(admin(source.path()).arg("backup").arg(&file)));
    drop(server);

    let (dir, server) = restoring();
    succeeded(&restore(dir.path(), &file));
    drop(server);
    let restored = SqliteLog::open(log_path(&dir.path().join("data"), support::TOPIC)).unwrap();
    assert!(log::LogWrite::trainable(&restored).unwrap().trained > 0);
}

#[compio::test]
async fn an_entry_whose_bytes_do_not_decode_is_backed_up_and_restored_as_lost() {
    let source = TempDir::new().unwrap();
    fs::create_dir(source.path().join("data")).unwrap();
    register(source.path());
    let server = Server::start_with_backup(source.path(), "");
    ready(&server);
    let mut collector = Collector::connect(&server).await;
    let mut head = log::Head::empty(0);
    for n in 0..5 {
        head = collector.append(head, &format!("{{\"n\":{n}}}\n")).await;
    }
    collector.finish().await;
    let source_log = log_path(&source.path().join("data"), support::TOPIC);
    rusqlite::Connection::open(&source_log)
        .unwrap()
        .execute(
            "UPDATE entries SET codec = 1, dictionary = NULL, bytes = x'28b52ffd00' WHERE lsn = 3",
            [],
        )
        .unwrap();
    let first = source.path().join("first.backup");
    let backed_up = ran(admin(source.path()).arg("backup").arg(&first));
    succeeded(&backed_up);
    drop(server);
    let said = String::from_utf8(backed_up.stderr).unwrap();
    let lost = format!(
        "the section of topic {} holds 1 lost entries",
        hex::encode(support::TOPIC.0)
    );
    assert!(said.contains(&lost), "{said}");
    let original = SqliteReader::open(&source_log)
        .unwrap()
        .read(Lsn(1), ReadLimit::UNLIMITED)
        .unwrap();
    assert!(original[2].kept.is_lost());

    let (dir, server) = restoring();
    let restored = restore(dir.path(), &first);
    succeeded(&restored);
    let said = String::from_utf8(restored.stderr).unwrap();
    assert!(said.contains(&lost), "{said}");
    wait_for(
        || !restoring_marker(&dir.path().join("data")).exists(),
        "the marker's removal",
    );
    drop(server);
    let reader = SqliteReader::open(log_path(&dir.path().join("data"), support::TOPIC)).unwrap();
    assert_eq!(reader.read(Lsn(1), ReadLimit::UNLIMITED).unwrap(), original);
    let report = reader.scrub().unwrap();
    assert_eq!(report.topic_problems, []);
    assert!(
        matches!(
            report.problems[..],
            [Problem {
                kind: ProblemKind::Lost { seq: 2 },
                ..
            }]
        ),
        "{:?}",
        report.problems
    );
    drop(reader);

    let server = Server::start_with_backup(dir.path(), "");
    ready(&server);
    let second = source.path().join("second.backup");
    succeeded(&ran(admin(dir.path()).arg("backup").arg(&second)));
    assert!(fs::read(&first).unwrap() == fs::read(&second).unwrap());
}
