use bytes::Bytes;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{APPENDED, push, stream};
use taipe_core::log::{End, LogWrite, Lsn, MemoryLog, StorageError, TopicId};
use taipe_core::registry::conformance::Unreadable;
use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
use taipe_core::search::MemoryReaders;
use taipe_proto::backup::v1::{Record, record};
use taipe_roles::backup::Backup;
use taipe_wire::backup::{BackupAnswer, BackupRequest, Failure};

mod reported;

use reported::Log;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const OPERATION: OperationId = OperationId([7; 16]);

fn registry(topics: &[TopicId]) -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    for &topic in topics {
        registry
            .apply(
                Change::CreateTopic {
                    id: topic,
                    name: format!("{topic:?}"),
                },
                Timestamp(0),
            )
            .unwrap();
    }
    registry
}

/// Answers `request` for `operation`, returning the records it yields with
/// the answer.
fn answer(
    readers: &mut MemoryReaders,
    registry: &MemoryRegistry,
    operation: OperationId,
    request: &BackupRequest,
) -> (Vec<Record>, Result<BackupAnswer, Failure>) {
    let mut reader = registry.reader();
    let mut backup = Backup::new(readers, &mut reader);
    let mut yielded = Vec::new();
    let answer = match *request {
        BackupRequest::ReadEnd { topic } => backup.read_end(operation, topic),
        BackupRequest::ReadSection { topic, after, upto } => {
            backup.read_section(operation, topic, after, upto, &mut |record| {
                yielded.push(record);
            })
        }
        BackupRequest::StoreSection { .. } | BackupRequest::FinishRestore => {
            panic!("{request:?} is not a read")
        }
    };
    (yielded, answer)
}

fn read_end(topic: TopicId) -> BackupRequest {
    BackupRequest::ReadEnd { topic }
}

fn read(topic: TopicId, after: u64, upto: u64) -> BackupRequest {
    BackupRequest::ReadSection {
        topic,
        after: Lsn(after),
        upto: Lsn(upto),
    }
}

fn backup(registry: &mut MemoryRegistry) {
    registry.begin(Operation::Backup { id: OPERATION }).unwrap();
}

/// Returns the length of each entry of `records`.
fn lengths(records: &[Record]) -> Vec<u64> {
    records
        .iter()
        .map(|record| match &record.body {
            Some(record::Body::Entry(entry)) => entry.len,
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn a_request_naming_no_operation_in_progress_or_one_that_does_not_admit_it_is_refused() {
    let mut readers = MemoryReaders::default();
    let mut registry = registry(&[TOPIC, OTHER]);
    let refused = Err(Failure::NoSuchOperation);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        refused
    );
    backup(&mut registry);
    let other = OperationId([8; 16]);
    assert_eq!(
        answer(&mut readers, &registry, other, &read_end(TOPIC)).1,
        refused
    );
    let unknown = TopicId([3; 16]);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(unknown)).1,
        refused
    );
    {
        let mut reader = registry.reader();
        let mut backup = Backup::new(&mut readers, &mut reader);
        let section = taipe_core::log::section::Section {
            topic: TOPIC,
            end: End::start(TOPIC),
        };
        assert_eq!(
            backup.admit_store(OPERATION, section),
            Err(Failure::NoSuchOperation)
        );
        assert_eq!(
            backup.admit_finish(OPERATION),
            Err(Failure::NoSuchOperation)
        );
    }
    registry.end_operation().unwrap();

    registry
        .begin(Operation::Archiving {
            id: OPERATION,
            topic: TOPIC,
        })
        .unwrap();
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(OTHER)).1,
        refused
    );
    registry.end_operation().unwrap();

    let end = End::start(OTHER);
    registry
        .apply(Change::ArchiveTopic { id: OTHER, end }, Timestamp(1))
        .unwrap();
    for operation in [
        Operation::Restore { id: OPERATION },
        Operation::Unarchiving {
            id: OPERATION,
            topic: OTHER,
            end,
        },
    ] {
        registry.begin(operation).unwrap();
        assert_eq!(
            answer(&mut readers, &registry, OPERATION, &read(TOPIC, 0, 1)).1,
            refused
        );
        registry.end_operation().unwrap();
    }

    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    backup(&mut registry);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        refused
    );
}

#[test]
fn a_store_is_admitted_only_for_the_unarchiving_of_its_topic_at_its_end_or_a_restore_of_a_live_topic()
 {
    let mut readers = MemoryReaders::default();
    let mut registry = registry(&[TOPIC, OTHER]);
    let archived = End {
        lsn: Lsn(3),
        ..End::start(TOPIC)
    };
    registry
        .apply(
            Change::ArchiveTopic {
                id: TOPIC,
                end: archived,
            },
            Timestamp(1),
        )
        .unwrap();
    registry
        .begin(Operation::Unarchiving {
            id: OPERATION,
            topic: TOPIC,
            end: archived,
        })
        .unwrap();
    let section = |topic, end| taipe_core::log::section::Section { topic, end };
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader);
    assert_eq!(
        backup.admit_store(OPERATION, section(TOPIC, archived)),
        Ok(())
    );
    assert!(matches!(
        backup.admit_store(OPERATION, section(TOPIC, End::start(TOPIC))),
        Err(Failure::Invalid(_))
    ));
    assert_eq!(
        backup.admit_store(OPERATION, section(OTHER, End::start(OTHER))),
        Err(Failure::NoSuchOperation)
    );
    assert_eq!(
        backup.admit_finish(OPERATION),
        Err(Failure::NoSuchOperation)
    );
    drop(backup);
    registry.end_operation().unwrap();
    registry
        .begin(Operation::Restore { id: OPERATION })
        .unwrap();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader);
    assert_eq!(
        backup.admit_store(OPERATION, section(OTHER, End::start(OTHER))),
        Ok(())
    );
    assert_eq!(
        backup.admit_store(OPERATION, section(TOPIC, archived)),
        Err(Failure::NoSuchOperation),
        "an archived topic"
    );
    assert_eq!(backup.admit_finish(OPERATION), Ok(()));
}

#[test]
fn a_backup_reads_where_each_live_topic_ends() {
    let mut readers = MemoryReaders::default();
    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &["one\n", "two\n"]);
    let end = LogWrite::end(&log).unwrap();
    readers.insert(TOPIC, log, None);
    let mut registry = registry(&[TOPIC, OTHER]);
    backup(&mut registry);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Ok(BackupAnswer::End(end))
    );
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(OTHER)).1,
        Ok(BackupAnswer::End(End::start(OTHER)))
    );
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read(OTHER, 0, 0)),
        (Vec::new(), Ok(BackupAnswer::Read { stopped: Lsn(0) }))
    );
}

#[test]
fn an_archivings_end_is_pending_until_the_log_stopped_for_it() {
    let mut readers = MemoryReaders::default();
    let mut registry = registry(&[TOPIC]);
    registry
        .begin(Operation::Archiving {
            id: OPERATION,
            topic: TOPIC,
        })
        .unwrap();
    let pending = Err(Failure::EndPending);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        pending
    );

    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &["one\n"]);
    log.stop(OperationId([9; 16])).unwrap();
    readers.insert(TOPIC, log, None);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        pending
    );

    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &["one\n"]);
    let stopped = log.stop(OPERATION).unwrap();
    push_after_stop(&mut log);
    readers.insert(TOPIC, log, None);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Ok(BackupAnswer::End(stopped.end))
    );
}

/// Returns a registry where `topic` was archived and then unarchived
/// without its log being put in place, and `other` was created live.
fn stranded(topic: TopicId, other: TopicId) -> MemoryRegistry {
    let mut registry = registry(&[topic, other]);
    let end = End {
        lsn: Lsn(3),
        topic_chain: topic.seed(),
    };
    registry
        .apply(Change::ArchiveTopic { id: topic, end }, Timestamp(1))
        .unwrap();
    registry
        .begin(Operation::Unarchiving {
            id: OperationId([9; 16]),
            topic,
            end,
        })
        .unwrap();
    registry
        .apply(Change::UnarchiveTopic { id: topic }, Timestamp(2))
        .unwrap();
    registry
}

#[test]
fn a_backup_of_a_topic_unarchived_without_its_log_is_unavailable() {
    let mut readers = MemoryReaders::default();
    let mut registry = stranded(TOPIC, OTHER);
    backup(&mut registry);
    let unavailable = Err(Failure::Unavailable);
    for request in [read_end(TOPIC), read(TOPIC, 0, 3)] {
        let log = Log::start();
        let answered = answer(&mut readers, &registry, OPERATION, &request);
        let logged = log.take();
        assert_eq!(answered, (Vec::new(), unavailable.clone()));
        assert!(
            logged.contains("the unarchived topic has no log"),
            "{logged}"
        );
        assert!(logged.contains("ERROR"), "{logged}");
    }
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(OTHER)).1,
        Ok(BackupAnswer::End(End::start(OTHER)))
    );

    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &["one\n"]);
    let end = log.end().unwrap();
    readers.insert(TOPIC, log, None);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Ok(BackupAnswer::End(end))
    );
}

#[test]
fn an_archiving_of_a_topic_unarchived_without_its_log_is_unavailable_at_once() {
    let mut readers = MemoryReaders::default();
    let mut registry = stranded(TOPIC, OTHER);
    registry
        .begin(Operation::Archiving {
            id: OPERATION,
            topic: TOPIC,
        })
        .unwrap();
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Err(Failure::Unavailable)
    );
}

#[test]
fn an_archiving_of_a_topic_created_live_whose_log_is_not_created_yet_is_pending_until_it_stops() {
    let mut readers = MemoryReaders::default();
    let mut registry = stranded(OTHER, TOPIC);
    registry
        .begin(Operation::Archiving {
            id: OPERATION,
            topic: TOPIC,
        })
        .unwrap();
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Err(Failure::EndPending)
    );
    let mut log = MemoryLog::new(TOPIC);
    let stopped = log.stop(OPERATION).unwrap();
    readers.insert(TOPIC, log, None);
    assert_eq!(
        answer(&mut readers, &registry, OPERATION, &read_end(TOPIC)).1,
        Ok(BackupAnswer::End(stopped.end))
    );
}

/// Tries to append to a stopped log, which stores nothing.
fn push_after_stop(log: &mut MemoryLog) {
    let head = log.head(&stream(1, "a")).unwrap().unwrap();
    let append = taipe_core::log::Append::continuing(
        head,
        taipe_core::log::Harness::from("h"),
        vec![taipe_core::log::Line::Whole(Bytes::from_static(b"two\n"))],
    );
    assert!(
        log.append(
            &stream(1, "a"),
            append,
            &taipe_core::log::Unredacted,
            APPENDED,
        )
        .is_err()
    );
}

/// Returns a log of entries of lengths 1 to 6.
fn six_entries() -> MemoryLog {
    let mut log = MemoryLog::new(TOPIC);
    push(
        &mut log,
        &stream(1, "a"),
        "h",
        &["\n", "a\n", "ab\n", "abc\n", "abcd\n", "abcde\n"],
    );
    log
}

#[test]
fn a_read_yields_entries_up_to_its_end_and_reads_in_pieces_yield_the_same() {
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, six_entries(), None);
    let mut registry = registry(&[TOPIC]);
    backup(&mut registry);

    let (whole, answered) = answer(&mut readers, &registry, OPERATION, &read(TOPIC, 0, 5));
    assert_eq!(answered, Ok(BackupAnswer::Read { stopped: Lsn(5) }));
    assert_eq!(lengths(&whole), [1, 2, 3, 4, 5]);

    let mut pieces = Vec::new();
    let mut after = 0;
    for upto in [2, 3, 5] {
        let (yielded, answered) = answer(
            &mut readers,
            &registry,
            OPERATION,
            &read(TOPIC, after, upto),
        );
        assert_eq!(answered, Ok(BackupAnswer::Read { stopped: Lsn(upto) }));
        pieces.extend(yielded);
        after = upto;
    }
    assert_eq!(pieces, whole);
}

#[test]
fn a_read_stops_after_the_entry_that_brings_it_past_its_bytes() {
    let mut log = MemoryLog::new(TOPIC);
    let mut big = vec![b'x'; usize::try_from(Backup::READ_BYTES / 2).unwrap()];
    big.push(b'\n');
    let lines = [big.clone(), big.clone(), big];
    push(&mut log, &stream(1, "a"), "h", &lines);
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, None);
    let mut registry = registry(&[TOPIC]);
    backup(&mut registry);
    let (yielded, answered) = answer(&mut readers, &registry, OPERATION, &read(TOPIC, 0, 3));
    let stopped = match answered {
        Ok(BackupAnswer::Read { stopped }) => stopped,
        other => panic!("{other:?}"),
    };
    assert_eq!(stopped, Lsn(2));
    assert_eq!(yielded.len(), 2);
}

#[test]
fn a_read_of_one_byte_lines_stops_at_its_entries_and_reads_after_it_take_the_rest() {
    let total = 2 * Backup::READ_ENTRIES + 1;
    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &vec!["\n"; total]);
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, None);
    let mut registry = registry(&[TOPIC]);
    backup(&mut registry);
    let end = u64::try_from(total).unwrap();
    let mut read_in = Vec::new();
    let mut after = 0;
    while after < end {
        let (yielded, answered) =
            answer(&mut readers, &registry, OPERATION, &read(TOPIC, after, end));
        let Ok(BackupAnswer::Read { stopped }) = answered else {
            panic!("{answered:?}");
        };
        assert!(stopped.0 > after, "{stopped:?}");
        assert_eq!(stopped.0 - after, u64::try_from(yielded.len()).unwrap());
        read_in.push(yielded.len());
        after = stopped.0;
    }
    assert_eq!(read_in, [Backup::READ_ENTRIES, Backup::READ_ENTRIES, 1]);
}

#[test]
fn a_registry_that_cannot_be_read_fails_the_request_as_unavailable() {
    let mut readers = MemoryReaders::default();
    let mut unreadable = Unreadable;
    let mut backup = Backup::new(&mut readers, &mut unreadable);
    assert_eq!(backup.read_end(OPERATION, TOPIC), Err(Failure::Unavailable));
    let section = taipe_core::log::section::Section {
        topic: TOPIC,
        end: End::start(TOPIC),
    };
    assert_eq!(
        backup.admit_store(OPERATION, section),
        Err(Failure::Unavailable)
    );
    assert_eq!(backup.admit_finish(OPERATION), Err(Failure::Unavailable));
}

struct Unopenable;

impl taipe_core::search::Readers for Unopenable {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn taipe_core::log::LogRead>, StorageError> {
        Err(StorageError::new("unopenable"))
    }

    fn index(
        &mut self,
        _: TopicId,
    ) -> Result<Option<&dyn taipe_core::search::SearchIndex>, StorageError> {
        Err(StorageError::new("unopenable"))
    }
}

#[test]
fn a_log_that_cannot_be_opened_fails_the_request_as_unavailable() {
    let mut registry = registry(&[TOPIC]);
    backup(&mut registry);
    let mut reader = registry.reader();
    let mut unopenable = Unopenable;
    let mut backup = Backup::new(&mut unopenable, &mut reader);
    assert_eq!(backup.read_end(OPERATION, TOPIC), Err(Failure::Unavailable));
    assert_eq!(
        backup.read_section(OPERATION, TOPIC, Lsn(0), Lsn(1), &mut |_| {}),
        Err(Failure::Unavailable)
    );
}
