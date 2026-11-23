use bytes::Bytes;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{End, LogWrite, Lsn, MemoryLog, StorageError, TopicId};
use taipe_core::registry::{
    Change, MemoryRegistry, Operation, OperationId, Registry, RegistryRead, RegistryWrite,
};
use taipe_core::search::MemoryReaders;
use taipe_proto::backup::v1::{Record, record};
use taipe_roles::backup::{Backup, Batching};
use taipe_roles::handover::MemoryHandover;
use taipe_wire::backup::{BackupAnswer, BackupRequest, Failure};

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const OPERATION: OperationId = OperationId([7; 16]);
const BATCHING: Batching = Batching {
    batch_bytes: 1 << 20,
    incoming_bytes: 64 << 20,
};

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
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(readers, &mut reader, &mut handover, BATCHING);
    let mut yielded = Vec::new();
    let answer = backup.answer(operation, request, &mut |record| yielded.push(record));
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

/// Returns, for each record, the LSN of an entry, or the trained total of a
/// dictionary as a negative number.
fn places(records: &[Record]) -> Vec<i64> {
    records
        .iter()
        .map(|record| match &record.body {
            Some(record::Body::Entry(entry)) => i64::try_from(entry.len).unwrap(),
            Some(record::Body::Dictionary(dictionary)) => {
                -i64::try_from(dictionary.trained).unwrap()
            }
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
    for store in [
        BackupRequest::FinishRestore,
        BackupRequest::StoreSection {
            section: taipe_core::log::section::Section {
                topic: TOPIC,
                end: End {
                    lsn: Lsn(0),
                    topic_chain: TOPIC.seed(),
                },
            },
        },
    ] {
        assert_eq!(
            answer(&mut readers, &registry, OPERATION, &store).1,
            refused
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

    for operation in [
        Operation::Restore { id: OPERATION },
        Operation::Unarchiving {
            id: OPERATION,
            topic: TOPIC,
        },
    ] {
        registry.begin(operation).unwrap();
        assert_eq!(
            answer(&mut readers, &registry, OPERATION, &read(TOPIC, 0, 1)).1,
            refused
        );
        assert_eq!(
            answer(
                &mut readers,
                &registry,
                OPERATION,
                &BackupRequest::FinishRestore
            )
            .1,
            Err(Failure::Unsupported)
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
        Ok(BackupAnswer::End(End {
            lsn: Lsn(0),
            topic_chain: OTHER.seed(),
        }))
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

/// Tries to append to a stopped log, which stores nothing.
fn push_after_stop(log: &mut MemoryLog) {
    let head = log.head(&stream(1, "a")).unwrap().unwrap();
    let append = taipe_core::log::Append::continuing(
        head,
        taipe_core::log::Harness::from("h"),
        vec![taipe_core::log::Line::Whole(Bytes::from_static(b"two\n"))],
    );
    assert!(
        log.append(&stream(1, "a"), append, &taipe_core::log::Unredacted)
            .is_err()
    );
}

/// Returns a log of entries of lengths 1 to 6, with a dictionary trained at
/// 10 placed before the first, and at 20 before the fourth.
fn log_with_dictionaries() -> MemoryLog {
    let mut log = MemoryLog::new(TOPIC);
    let s = stream(1, "a");
    log.store_dictionary(10, Bytes::from_static(b"first"))
        .unwrap();
    push(&mut log, &s, "h", &["\n", "a\n", "ab\n"]);
    log.store_dictionary(20, Bytes::from_static(b"second"))
        .unwrap();
    push(&mut log, &s, "h", &["abc\n", "abcd\n", "abcde\n"]);
    log
}

#[test]
fn a_read_yields_entries_up_to_its_end_with_each_dictionary_before_the_entry_after_it() {
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log_with_dictionaries(), None);
    let mut registry = registry(&[TOPIC]);
    backup(&mut registry);

    let (whole, answered) = answer(&mut readers, &registry, OPERATION, &read(TOPIC, 0, 5));
    assert_eq!(answered, Ok(BackupAnswer::Read { stopped: Lsn(5) }));
    assert_eq!(places(&whole), [-10, 1, 2, 3, -20, 4, 5]);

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

struct Unreadable;

impl RegistryRead for Unreadable {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        Err(StorageError::new("unreadable"))
    }
}

#[test]
fn a_registry_that_cannot_be_read_fails_the_request_as_unavailable() {
    let mut readers = MemoryReaders::default();
    let mut unreadable = Unreadable;
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut unreadable, &mut handover, BATCHING);
    assert_eq!(
        backup.answer(OPERATION, &read_end(TOPIC), &mut |_| {}),
        Err(Failure::Unavailable)
    );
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
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut unopenable, &mut reader, &mut handover, BATCHING);
    for request in [read_end(TOPIC), read(TOPIC, 0, 1)] {
        assert_eq!(
            backup.answer(OPERATION, &request, &mut |_| {}),
            Err(Failure::Unavailable)
        );
    }
}
