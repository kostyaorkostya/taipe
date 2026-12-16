//! A backup restored through the roles alone, over the in-memory stores,
//! and backed up again.

use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_roles::Mode;

use taipe_backup::{Convert, Event, Kind, Reader, Writer};
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{APPENDED, RedactSecretTwice, SECRET, push, stream};
use taipe_core::log::section::Section;
use taipe_core::log::stub::Stub;
use taipe_core::log::{
    Append, End, Harness, Head, Kept, Line, LogRead, LogWrite, Logs, Lsn, MemoryLogs, ReadLimit,
    StorageError, TopicId,
};
use taipe_core::registry::{Audited, MemoryRegistry, RegistryRead, Topic};
use taipe_core::search::{Readers, SearchIndex};
use taipe_proto::backup::v1::{Record, record};
use taipe_roles::admin::{Admin, Stamp};
use taipe_roles::backup::{Backup, Batching, Finishing, InFlight, Storing};
use taipe_roles::ingest::{BackupShare, Config, RestoreMarker, Worker};
use taipe_wire::admin::{AdminAnswer, AdminRequest, Begun, Listed};
use taipe_wire::backup::BackupAnswer;

const SERVER_KEY: [u8; 32] = [3; 32];
#[path = "backup_server/direct.rs"]
mod direct;
#[path = "wall/mod.rs"]
pub mod wall;

use direct::Direct;

const BATCHING: Batching = Batching {
    batch_bytes: 200,
    in_flight_bytes: 400,
};
const TIMEOUT: Duration = Duration::from_secs(30);
/// The time of day of the restore, a day after [`APPENDED`].
const RESTORED: Timestamp = Timestamp(APPENDED.0 + 86_400_000);

/// The marker of a restore in progress, until it is removed.
struct Marker(bool);

impl RestoreMarker for Marker {
    fn is_present(&self) -> Result<bool, StorageError> {
        Ok(self.0)
    }

    fn remove(&mut self) -> Result<(), StorageError> {
        self.0 = false;
        Ok(())
    }
}

fn stamp(at: i64) -> Stamp {
    Stamp {
        uid: Some(1000),
        at: Timestamp(at),
    }
}

/// Reads the logs of `MemoryLogs`, with no index.
struct LogsOf<'a>(&'a MemoryLogs);

impl Readers for LogsOf<'_> {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(self.0.get(topic).map(|log| log as &dyn LogRead))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(None)
    }
}

/// Returns every page of what `list` asks, as `ask` answers it.
fn all<T: Clone>(
    mut ask: impl FnMut(Option<&T>) -> AdminAnswer,
    unwrap: impl Fn(AdminAnswer) -> Listed<T>,
) -> Vec<T> {
    let mut items: Vec<T> = Vec::new();
    loop {
        let page = unwrap(ask(items.last()));
        items.extend(page.items);
        if !page.more {
            return items;
        }
    }
}

/// Returns a backup of `registry` and `logs`, as the admin CLI makes one.
fn backup(registry: &mut MemoryRegistry, logs: &MemoryLogs) -> Vec<u8> {
    let mut reader = registry.reader();
    let mut admin = Admin::new(registry, SERVER_KEY, Mode::Serving, &taipe_wire::OsRandom);
    let AdminAnswer::Begun(Begun { operation, .. }) =
        admin.answer(AdminRequest::BeginBackup, stamp(9)).unwrap()
    else {
        panic!("not begun");
    };
    let audited = all(
        |last: Option<&Audited>| {
            let after = last.map_or(0, |record| record.seq);
            admin
                .answer(AdminRequest::ReadAudit { after }, stamp(9))
                .unwrap()
        },
        |answer| match answer {
            AdminAnswer::Audit(page) => page,
            other => panic!("{other:?}"),
        },
    );
    let topics = all(
        |last: Option<&Topic>| {
            let after = last.map(|topic| topic.id);
            admin
                .answer(AdminRequest::ListTopics { after }, stamp(9))
                .unwrap()
        },
        |answer| match answer {
            AdminAnswer::Topics(page) => page,
            other => panic!("{other:?}"),
        },
    );
    let mut writer = Writer::new(Kind::Backup).unwrap();
    for audited in audited {
        writer
            .push(&Record::from(record::Body::AuditRecord(
                audited.into_record(),
            )))
            .unwrap();
    }
    let mut readers = LogsOf(logs);
    let mut backup = Backup::new(&mut readers, &mut reader);
    for topic in topics.iter().filter(|topic| topic.is_live()) {
        let answered = backup.read_end(operation, topic.id);
        let Ok(BackupAnswer::End(end)) = answered else {
            panic!("{answered:?}");
        };
        let section = Section {
            topic: topic.id,
            end,
        };
        writer
            .push(&Record::from(record::Body::SectionStart(
                section.into_record(),
            )))
            .unwrap();
        let mut after = Lsn(0);
        while after < end.lsn {
            let mut records = Vec::new();
            let answered = backup.read_section(operation, topic.id, after, end.lsn, &mut |read| {
                records.push(read);
            });
            let Ok(BackupAnswer::Read { stopped }) = answered else {
                panic!("{answered:?}");
            };
            for read in records {
                writer.push(&read).unwrap();
            }
            after = stopped;
        }
        writer
            .push(&Record::from(record::Body::SectionEnd(
                section.into_record(),
            )))
            .unwrap();
    }
    writer.finish().unwrap();
    let mut out = Vec::new();
    writer.drain_output(&mut out);
    out
}

/// Restores `file` into a fresh registry and logs, as the admin CLI does
/// against a server in restore mode, through the backup server's calls to
/// the ingest worker, and returns them.
fn restore(file: &[u8]) -> (MemoryRegistry, MemoryLogs) {
    let mut registry = MemoryRegistry::new();
    let mut logs = MemoryLogs::default();
    let mut worker_reader = registry.reader();
    let mut backup_reader = registry.reader();
    let config = Config {
        rules: Vec::new(),
        sync: Duration::from_secs(1),
        backup_share: BackupShare::default(),
    };
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Restore,
        &taipe_wire::OsRandom,
    );
    let AdminAnswer::Begun(Begun { operation, .. }) =
        admin.answer(AdminRequest::BeginRestore, stamp(20)).unwrap()
    else {
        panic!("not begun");
    };
    let mut worker = Worker::new(&mut logs, &mut worker_reader, config)
        .unwrap()
        .restoring();
    let mut marker = Marker(true);
    let wall = wall::Wall::at(RESTORED);
    let mut service = worker.serving_restore(&mut marker, &wall);
    let mut channel = Direct::new(&mut service);
    let mut in_flight = InFlight::new(BATCHING);
    let none = MemoryLogs::default();
    let mut readers = LogsOf(&none);
    let mut backup = Backup::new(&mut readers, &mut backup_reader);
    let now = SystemClock.now();

    let mut reader = Reader::new();
    reader.push(file);
    let mut records = Vec::new();
    while let Some(Event::Record(read)) = reader.next_event().unwrap() {
        records.push(*read);
    }
    reader.finish().unwrap();
    let mut audited = Vec::new();
    let mut storing = None;
    for read in records {
        match read.body {
            Some(record::Body::AuditRecord(record)) => {
                audited.push(Audited::from_record(record).unwrap());
            }
            Some(record::Body::SectionStart(start)) => {
                if !audited.is_empty() {
                    let records = std::mem::take(&mut audited);
                    admin
                        .answer(AdminRequest::Replay { records }, stamp(21))
                        .unwrap();
                }
                let start = Section::from_record(start).unwrap();
                let admitted = backup.admit_store(operation, start);
                let id = in_flight.request_id();
                storing = Some(Storing::new(
                    id,
                    operation,
                    start,
                    admitted,
                    BATCHING.batch_bytes,
                    TIMEOUT,
                ));
            }
            Some(record::Body::Entry(_) | record::Body::SectionEnd(_)) => {
                let ends = matches!(read.body, Some(record::Body::SectionEnd(_)));
                let taking = storing.as_mut().expect("a section is stored");
                assert!(taking.wants_record(&in_flight));
                taking.record(read, &mut in_flight, now);
                in_flight.send(&mut channel).unwrap();
                for (_, answer) in in_flight.take(&mut channel, now) {
                    taking.answered(direct::of_store(answer), &mut in_flight);
                }
                if ends {
                    let stored = taking.outcome(&mut in_flight, now);
                    assert_eq!(stored, Some(Ok(BackupAnswer::Stored)));
                    storing = None;
                }
            }
            _ => {}
        }
    }
    assert!(storing.is_none());
    admin.answer(AdminRequest::EndReplay, stamp(22)).unwrap();
    backup.admit_finish(operation).unwrap();
    let id = in_flight.request_id();
    let mut finishing = Finishing::new(id, operation, &mut in_flight, now, TIMEOUT);
    in_flight.send(&mut channel).unwrap();
    for (_, answer) in in_flight.take(&mut channel, now) {
        finishing.answered(direct::of_finish(answer));
    }
    assert_eq!(
        finishing.outcome(&mut in_flight, now),
        Some(Ok(BackupAnswer::Finished))
    );
    drop((backup, channel, admin));
    assert!(!marker.0, "the marker is removed");
    drop(worker);
    (registry, logs)
}

#[test]
fn a_backup_restored_through_the_roles_and_backed_up_again_is_the_same_bytes() {
    let mut registry = MemoryRegistry::new();
    let mut logs = MemoryLogs::default();
    let mut admin = Admin::new(
        &mut registry,
        SERVER_KEY,
        Mode::Serving,
        &taipe_wire::OsRandom,
    );
    let mut ids = Vec::new();
    for (at, name) in ["work", "notes", "gone"].into_iter().enumerate() {
        let AdminAnswer::Topic(topic) = admin
            .answer(
                AdminRequest::CreateTopic {
                    name: name.to_owned(),
                },
                stamp(i64::try_from(at).unwrap()),
            )
            .unwrap()
        else {
            panic!("no topic");
        };
        ids.push(topic.id);
    }
    admin
        .answer(
            AdminRequest::DeleteTopic {
                name: "gone".to_owned(),
            },
            stamp(5),
        )
        .unwrap();
    drop(admin);
    let log = Logs::create(&mut logs, ids[0]).unwrap();
    let s = stream(1, "a");
    push(
        log,
        &s,
        "h",
        &["one\n", "two\n", "three\n", "four\n", "five\n"],
    );
    let notes = Logs::create(&mut logs, ids[1]).unwrap();
    let proven = Stub::of(&b"a long line ".repeat(300), 1024, 3600 - 3072).unwrap();
    let secrets = Stub::of(SECRET.repeat(512).as_bytes(), 1024, 1024).unwrap();
    let stubs = Append::continuing(
        Head::empty(0),
        Harness::from("h"),
        vec![Line::Stub(proven), Line::Stub(secrets)],
    );
    notes
        .append(&s, stubs, &RedactSecretTwice, APPENDED)
        .unwrap();
    let stored = logs
        .get(ids[1])
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap();
    assert!(
        matches!(&stored[0].kept, Kept::Stub { chaining_values, .. } if !chaining_values.is_empty())
    );
    assert!(stored[1].redacted && stored[1].kept.len() > stored[1].len);
    let unarchived = LogWrite::end(logs.get(ids[1]).unwrap()).unwrap();
    archive_and_unarchive(&mut registry, "notes", unarchived);

    let first = backup(&mut registry, &logs);
    let (mut restored, mut restored_logs) = restore(&first);
    let second = backup(&mut restored, &restored_logs);
    assert!(first == second, "the restored backup differs");
    assert_eq!(
        LogWrite::end(restored_logs.get(ids[0]).unwrap()).unwrap(),
        LogWrite::end(logs.get(ids[0]).unwrap()).unwrap()
    );
    assert_eq!(
        restored_logs
            .get(ids[1])
            .unwrap()
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap(),
        stored
    );
    assert!(stored.iter().all(|entry| entry.stored == APPENDED));
    let restored_log = restored_logs.get(ids[1]).unwrap();
    assert!(
        restored_log
            .streams(None, usize::MAX)
            .unwrap()
            .iter()
            .all(|(_, at)| *at == RESTORED)
    );
    assert!(restored_logs.get(ids[2]).is_none());
    written_after(&mut restored, &mut restored_logs, ids[1], unarchived);
}

/// Archives the topic `name` at `end` and unarchives it, as the admin CLI
/// does once its log is in place.
fn archive_and_unarchive(registry: &mut MemoryRegistry, name: &str, end: End) {
    let mut admin = Admin::new(registry, SERVER_KEY, Mode::Serving, &taipe_wire::OsRandom);
    for request in [
        AdminRequest::BeginArchiving { name: name.into() },
        AdminRequest::CompleteArchiving { end },
        AdminRequest::BeginUnarchiving { name: name.into() },
        AdminRequest::CompleteUnarchiving,
    ] {
        admin.answer(request, stamp(6)).unwrap();
    }
}

/// Checks that the restored `topic` keeps the end `unarchived`, that the
/// ingest worker finds its log and creates none, and that it takes an
/// append past that end.
fn written_after(
    restored: &mut MemoryRegistry,
    restored_logs: &mut MemoryLogs,
    topic: TopicId,
    unarchived: End,
) {
    assert_eq!(
        restored
            .reader()
            .refresh()
            .unwrap()
            .unwrap()
            .topic(topic)
            .unwrap()
            .unarchived(),
        Some(unarchived)
    );
    let mut reader = restored.reader();
    let config = Config {
        rules: Vec::new(),
        sync: Duration::from_secs(1),
        backup_share: BackupShare::default(),
    };
    let mut worker = Worker::new(restored_logs, &mut reader, config).unwrap();
    let synced = worker.sync();
    assert_eq!((synced.created, synced.stranded), (vec![], vec![]));
    drop(worker);
    let log = Logs::log(restored_logs, topic).unwrap().unwrap();
    push(log, &stream(1, "a"), "h", &["six\n"]);
    assert!(LogWrite::end(log).unwrap().lsn > unarchived.lsn);
}
