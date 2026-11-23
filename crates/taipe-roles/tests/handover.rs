use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use taipe_core::registry::conformance::Unreadable;

use bytes::Bytes;
use taipe_backup::Convert;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::section::{self, Section};
use taipe_core::log::{
    End, LogRead, LogWrite, Logs, Lsn, MemoryLog, MemoryLogs, ReadLimit, StorageError, TopicId,
};
use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
use taipe_core::search::MemoryReaders;
use taipe_proto::backup::v1::{Record, record};
use taipe_roles::backup::{Backup, Batching};
use taipe_roles::handover::{Batch, Batches, Handed, Handover, MemoryHandover, Outcome, Outcomes};
use taipe_roles::ingest::{Config, Taken, Worker};
use taipe_wire::backup::{BackupAnswer, BackupRequest, Failure};

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const BACKUP: OperationId = OperationId([7; 16]);
const UNARCHIVING: OperationId = OperationId([8; 16]);
const WIDE: Batching = Batching {
    batch_bytes: 5,
    incoming_bytes: 1 << 30,
};

fn config() -> Config {
    Config {
        rules: Vec::new(),
        sync: Duration::from_secs(1),
    }
}

/// Returns a log of entries of lengths 1 to 6, with a dictionary trained at
/// 10 placed before the first, and at 20 before the fourth.
fn source() -> MemoryLog {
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

/// Returns the records of the whole section of [`source`]'s log, as a
/// backup holds them, and where it ends.
fn section() -> (Vec<Record>, Section) {
    let log = source();
    let end = LogWrite::end(&log).unwrap();
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, None);
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    registry.begin(Operation::Backup { id: BACKUP }).unwrap();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    let mut records = Vec::new();
    let read = BackupRequest::ReadSection {
        topic: TOPIC,
        after: Lsn(0),
        upto: end.lsn,
    };
    backup
        .answer(BACKUP, &read, &mut |record| records.push(record))
        .unwrap();
    let section = Section { topic: TOPIC, end };
    records.push(section_end(section));
    (records, section)
}

fn section_end(section: Section) -> Record {
    Record {
        body: Some(record::Body::SectionEnd(section.into_record())),
    }
}

fn create(registry: &mut MemoryRegistry, topic: TopicId) {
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

/// Returns a registry where `TOPIC` is archived at `end` and being
/// unarchived, and `OTHER` is live.
fn unarchiving(end: End) -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    create(&mut registry, OTHER);
    registry
        .apply(Change::ArchiveTopic { id: TOPIC, end }, Timestamp(1))
        .unwrap();
    registry
        .begin(Operation::Unarchiving {
            id: UNARCHIVING,
            topic: TOPIC,
        })
        .unwrap();
    registry
}

/// Stores `records` through `backup`, letting `worker` take what is handed
/// over whenever the backup server waits, and returns the answer.
fn store(
    backup: &mut Backup<'_>,
    worker: &mut Worker<'_>,
    section: Section,
    records: Vec<Record>,
) -> Result<BackupAnswer, Failure> {
    store_for(UNARCHIVING, backup, worker, section, records)
}

/// Stores `records` for `operation` as [`store`] does.
fn store_for(
    operation: OperationId,
    backup: &mut Backup<'_>,
    worker: &mut Worker<'_>,
    section: Section,
    records: Vec<Record>,
) -> Result<BackupAnswer, Failure> {
    backup.begin_store(operation, section)?;
    for record in records {
        while !backup.flush()? {
            worker.take();
        }
        backup.store(record)?;
    }
    while !backup.flush()? {
        worker.take();
    }
    for _ in 0..100 {
        if let Some(answer) = backup.stored()? {
            return Ok(answer);
        }
        worker.take();
    }
    panic!("the section was never stored");
}

fn assert_holds(logs: &mut MemoryLogs, source: &MemoryLog) {
    let log = logs.get(TOPIC).expect("the log is in place");
    assert_eq!(
        log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(),
        source.read(Lsn(0), ReadLimit::UNLIMITED).unwrap()
    );
    assert_eq!(
        log.dictionaries(Lsn(0)..Lsn::MAX).unwrap(),
        source.dictionaries(Lsn(0)..Lsn::MAX).unwrap()
    );
    assert_eq!(log.trainable().unwrap(), source.trainable().unwrap());
    let s = stream(1, "a");
    assert_eq!(log.head(&s).unwrap(), source.head(&s).unwrap());
}

#[test]
fn an_unarchived_section_ends_up_in_place_as_its_source_was() {
    let source = source();
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    let mut reader = registry.reader();
    let mut taker = handover.clone();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut taker, config()).unwrap();
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);

    assert_eq!(
        store(&mut backup, &mut worker, section, records),
        Ok(BackupAnswer::Stored)
    );
    drop(worker);
    assert_holds(&mut logs, &source);
    assert_eq!(logs.staged_topics().unwrap(), []);
    assert_eq!(Batches::list(&handover).unwrap(), []);
    assert_eq!(
        Outcomes::outcome(&handover, UNARCHIVING, Some(TOPIC)).unwrap(),
        Some(Outcome::Stored {
            number: 3,
            end: Some(section.end)
        })
    );
}

/// Returns the batches handed over, in order.
fn handed(handover: &MemoryHandover) -> Vec<Batch> {
    Batches::list(handover)
        .unwrap()
        .into_iter()
        .map(|handed| handover.read(handed).unwrap().unwrap())
        .collect()
}

#[test]
fn a_batch_ends_before_each_dictionary_and_after_the_entry_that_brings_it_to_its_bytes() {
    let source = source();
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    backup.begin_store(UNARCHIVING, section).unwrap();
    for record in records {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    assert!(backup.flush().unwrap());
    assert_eq!(backup.stored(), Ok(None));
    drop(backup);

    let batches = handed(&handover);
    let shape: Vec<_> = batches
        .iter()
        .map(|batch| {
            (
                batch.number,
                batch.after.lsn.0,
                batch
                    .dictionary
                    .as_ref()
                    .map(|dictionary| dictionary.trained),
                batch
                    .entries
                    .iter()
                    .map(|entry| entry.len)
                    .collect::<Vec<_>>(),
                batch.end.map(|end| end.lsn.0),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (0, 0, Some(10), vec![1, 2, 3], None),
            (1, 3, Some(20), vec![4, 5], None),
            (2, 5, None, vec![6], None),
            (3, 6, None, vec![], Some(6)),
        ]
    );
    let chain = source.topic_chain(Lsn(3)).unwrap().unwrap();
    assert_eq!(batches[1].after.topic_chain, chain);
    assert_eq!(batches[3].end, Some(section.end));
}

#[test]
fn the_backup_server_waits_while_the_batches_handed_over_hold_its_bytes() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let one = Batching {
        batch_bytes: 5,
        incoming_bytes: 1,
    };
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, one);
    backup.begin_store(UNARCHIVING, section).unwrap();
    let mut records = records.into_iter();
    while backup.flush().unwrap() {
        backup.store(records.next().unwrap()).unwrap();
    }
    assert!(!backup.flush().unwrap());
    drop(backup);
    assert_eq!(handed(&handover).len(), 1);
}

#[test]
fn the_backup_server_refuses_a_section_it_cannot_store() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);

    for refused in [
        Section {
            topic: OTHER,
            ..section
        },
        Section {
            topic: TOPIC,
            end: End {
                lsn: Lsn(5),
                ..section.end
            },
        },
    ] {
        assert!(backup.begin_store(UNARCHIVING, refused).is_err());
        assert_eq!(backup.store(records[1].clone()), Err(Failure::Unavailable));
    }
    assert_eq!(
        backup.begin_store(BACKUP, section),
        Err(Failure::NoSuchOperation)
    );

    let mut changed = records.clone();
    let Some(record::Body::Entry(entry)) = &mut changed[2].body else {
        panic!("{:?}", changed[2]);
    };
    entry.redacted = !entry.redacted;
    backup.begin_store(UNARCHIVING, section).unwrap();
    let mut failed = None;
    for record in changed {
        assert!(backup.flush().unwrap());
        if let Err(failure) = backup.store(record) {
            failed = Some(failure);
            break;
        }
    }
    assert!(matches!(failed, Some(Failure::Invalid(_))), "{failed:?}");

    backup.begin_store(UNARCHIVING, section).unwrap();
    let out_of_place = Record {
        body: Some(record::Body::SectionStart(section.into_record())),
    };
    assert!(matches!(
        backup.store(out_of_place),
        Err(Failure::Invalid(_))
    ));
    let wrong_end = Record {
        body: Some(record::Body::SectionEnd(
            Section {
                topic: OTHER,
                ..section
            }
            .into_record(),
        )),
    };
    assert!(matches!(backup.store(wrong_end), Err(Failure::Invalid(_))));
    assert_eq!(backup.stored(), Err(Failure::Unavailable));
}

/// Batches that fail to record an outcome once `fail` reaches 0, counting
/// down at each, as a worker killed between storing a batch and recording
/// its outcome leaves them.
struct Unrecorded {
    batches: MemoryHandover,
    fail: u32,
}

impl Outcomes for Unrecorded {
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        Outcomes::outcome(&self.batches, operation, topic)
    }
}

impl Batches for Unrecorded {
    fn list(&self) -> Result<Vec<Handed>, StorageError> {
        self.batches.list()
    }

    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError> {
        self.batches.read(handed)
    }

    fn record(
        &mut self,
        operation: OperationId,
        topic: Option<TopicId>,
        outcome: &Outcome,
    ) -> Result<(), StorageError> {
        let fail = self.fail;
        self.fail = fail.saturating_sub(1);
        if fail == 0 {
            return Err(StorageError::new("killed"));
        }
        self.batches.record(operation, topic, outcome)
    }

    fn remove_outcomes(&mut self, keep: Option<OperationId>) -> Result<(), StorageError> {
        self.batches.remove_outcomes(keep)
    }
}

/// Hands over every batch of `records` without a worker.
fn hand_over(registry: &MemoryRegistry, handover: &mut MemoryHandover, records: Vec<Record>) {
    let section = match &records.last().unwrap().body {
        Some(record::Body::SectionEnd(end)) => Section::from_record(end.clone()).unwrap(),
        other => panic!("{other:?}"),
    };
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, handover, WIDE);
    backup.begin_store(UNARCHIVING, section).unwrap();
    for record in records {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    assert!(backup.flush().unwrap());
}

#[test]
fn a_worker_restarted_before_recording_a_batch_finds_it_held() {
    let source = source();
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut handover = MemoryHandover::default();
    hand_over(&registry, &mut handover, records);
    let mut logs = MemoryLogs::default();
    let mut killed = Unrecorded {
        batches: handover.clone(),
        fail: 1,
    };
    let taken = take_from(&mut logs, &registry, &mut killed);
    assert_eq!(taken.failed.len(), 1, "{taken:?}");
    assert_eq!(taken.stored, [(TOPIC, 0)]);

    let taken = take_from(&mut logs, &registry, &mut handover);
    assert!(taken.failed.is_empty(), "{taken:?}");
    assert_eq!(taken.held, [(TOPIC, 1)]);
    assert_eq!(taken.stored, [(TOPIC, 2), (TOPIC, 3)]);
    assert_eq!(taken.moved, [TOPIC]);
    assert_eq!(
        Outcomes::outcome(&handover, UNARCHIVING, Some(TOPIC)).unwrap(),
        Some(Outcome::Stored {
            number: 3,
            end: Some(section.end)
        })
    );
    assert_holds(&mut logs, &source);
}

#[test]
fn a_worker_restarted_after_moving_the_log_finds_the_last_batch_held() {
    let source = source();
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut handover = MemoryHandover::default();
    hand_over(&registry, &mut handover, records);
    let mut logs = MemoryLogs::default();
    let mut killed = Unrecorded {
        batches: handover.clone(),
        fail: 3,
    };
    let taken = take_from(&mut logs, &registry, &mut killed);
    assert_eq!(taken.failed.len(), 1, "{taken:?}");
    assert_eq!(taken.moved, [TOPIC]);
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert_eq!(taken.held, [(TOPIC, 3)]);
    assert_eq!(taken.moved, []);
    assert_holds(&mut logs, &source);
}

/// Puts `batch` into a fresh handover.
fn handing(batch: &Batch) -> MemoryHandover {
    let mut handover = MemoryHandover::default();
    handover.put(batch).unwrap();
    handover
}

fn first_batch(section: Section) -> Batch {
    Batch {
        operation: UNARCHIVING,
        topic: TOPIC,
        number: 0,
        after: End::start(TOPIC),
        dictionary: None,
        entries: Vec::new(),
        end: Some(section.end),
    }
}

#[test]
fn the_worker_refuses_a_batch_its_staged_log_would_not_take_and_records_why() {
    let source = source();
    let (_, section) = section();
    let registry = unarchiving(section.end);
    let entries: Vec<section::Entry> = taipe_core::log::conformance::section_of(&source);

    let elsewhere = Batch {
        number: 0,
        after: section.end,
        end: None,
        ..first_batch(section)
    };
    let short = Batch {
        entries: entries[..2].to_vec(),
        ..first_batch(section)
    };
    let changed = {
        let mut entries = entries.clone();
        entries[3].generation = 7;
        Batch {
            entries,
            ..first_batch(section)
        }
    };
    let misnamed = Batch {
        topic: OTHER,
        ..first_batch(section)
    };
    for batch in [elsewhere, short, changed] {
        let mut logs = MemoryLogs::default();
        let mut handover = handing(&batch);
        let taken = take_from(&mut logs, &registry, &mut handover);
        assert_eq!(taken.refused.len(), 1, "{batch:?}: {taken:?}");
        assert!(matches!(
            Outcomes::outcome(&handover, UNARCHIVING, Some(TOPIC)).unwrap(),
            Some(Outcome::Refused { number: 0, .. })
        ));
        assert!(logs.log(TOPIC).unwrap().is_none());
        assert!(
            taken.refused[0].2.contains("LSN") || taken.refused[0].2.contains("generation"),
            "{taken:?}"
        );
        let again = take_from(&mut logs, &registry, &mut handover);
        assert!(again.refused.is_empty() && again.stored.is_empty());
    }
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    handover.put(&misnamed).unwrap();
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert_eq!(taken.refused, []);
    assert_eq!(taken.stored, []);
}

#[test]
fn a_batch_of_another_operation_or_out_of_order_waits_untaken() {
    let (_, section) = section();
    let registry = unarchiving(section.end);
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    handover
        .put(&Batch {
            operation: BACKUP,
            ..first_batch(section)
        })
        .unwrap();
    handover
        .put(&Batch {
            number: 1,
            ..first_batch(section)
        })
        .unwrap();
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert!(
        taken.stored.is_empty() && taken.refused.is_empty(),
        "{taken:?}"
    );
    assert_eq!(Batches::list(&handover).unwrap().len(), 2);
    assert_eq!(logs.staged_topics().unwrap(), []);
}

#[test]
fn a_refused_batch_fails_the_store_and_its_batches_are_removed() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut logs = MemoryLogs::default();
    logs.staged(TOPIC).unwrap();
    push(
        logs.staged(TOPIC).unwrap(),
        &stream(2, "b"),
        "h",
        &["in the way\n"],
    );
    let mut handover = MemoryHandover::default();
    let mut reader = registry.reader();
    let mut taker = handover.clone();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut taker, config()).unwrap();
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    let answer = store(&mut backup, &mut worker, section, records);
    assert!(
        matches!(&answer, Err(Failure::Refused(reason)) if reason.contains("LSN")),
        "{answer:?}"
    );
    assert_eq!(
        backup.begin_store(UNARCHIVING, section),
        Err(Failure::Invalid(
            "the operation stored the section before".into()
        ))
    );
    drop(backup);
    assert_eq!(Batches::list(&handover).unwrap(), []);
}

#[test]
fn outcomes_of_an_operation_no_longer_in_progress_are_removed() {
    let (records, section) = section();
    let mut registry = unarchiving(section.end);
    let mut handover = MemoryHandover::default();
    hand_over(&registry, &mut handover, records);
    let mut logs = MemoryLogs::default();
    take_from(&mut logs, &registry, &mut handover);
    assert!(
        Outcomes::outcome(&handover, UNARCHIVING, Some(TOPIC))
            .unwrap()
            .is_some()
    );
    registry.end_operation().unwrap();
    take_from(&mut logs, &registry, &mut handover);
    assert_eq!(
        Outcomes::outcome(&handover, UNARCHIVING, Some(TOPIC)).unwrap(),
        None
    );
}

#[test]
fn a_batch_ends_before_a_dictionary_that_follows_entries() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let wide = Batching {
        batch_bytes: 1 << 20,
        incoming_bytes: 1 << 30,
    };
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, wide);
    backup.begin_store(UNARCHIVING, section).unwrap();
    assert!(backup.flush().unwrap());
    assert_eq!(backup.stored(), Err(Failure::Unavailable));
    for record in records {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    assert!(backup.flush().unwrap());
    assert!(backup.flush().unwrap());
    drop(backup);
    let shape: Vec<_> = handed(&handover)
        .iter()
        .map(|batch| {
            (
                batch.after.lsn.0,
                batch
                    .dictionary
                    .as_ref()
                    .map(|dictionary| dictionary.trained),
                batch.entries.len(),
                batch.end.is_some(),
            )
        })
        .collect();
    assert_eq!(shape, [(0, Some(10), 3, false), (3, Some(20), 3, true)]);
}

#[test]
fn records_no_log_would_store_are_refused() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);

    let mut keepless = records[1].clone();
    let mut skipping = records[1].clone();
    for (record, change) in [(&mut keepless, 0), (&mut skipping, 1)] {
        let Some(record::Body::Entry(entry)) = &mut record.body else {
            panic!("{record:?}");
        };
        if change == 0 {
            entry.kept = None;
        } else {
            entry.generation = 5;
        }
    }
    let mut unnamed = section.into_record();
    unnamed.topic = vec![1; 3].into();
    let unnamed = Record {
        body: Some(record::Body::SectionEnd(unnamed)),
    };
    for refused in [keepless, skipping, unnamed] {
        backup.begin_store(UNARCHIVING, section).unwrap();
        assert!(matches!(
            backup.store(refused.clone()),
            Err(Failure::Invalid(_))
        ));
    }

    backup.begin_store(UNARCHIVING, section).unwrap();
    backup.store(records[0].clone()).unwrap();
    assert!(backup.flush().unwrap());
    assert!(matches!(
        backup.store(records[0].clone()),
        Err(Failure::Invalid(_))
    ));
}

const RESTORE: OperationId = OperationId([9; 16]);

/// Returns a registry where `TOPIC` and `OTHER` are live, and a restore is
/// in progress.
fn restoring() -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    create(&mut registry, OTHER);
    registry.begin(Operation::Restore { id: RESTORE }).unwrap();
    registry
}

/// Returns the empty section of `OTHER`, as its records.
fn empty_section() -> (Vec<Record>, Section) {
    let section = Section {
        topic: OTHER,
        end: End::start(OTHER),
    };
    (vec![section_end(section)], section)
}

/// Finishes the restore through `backup`, letting `worker` take what is
/// handed over meanwhile.
fn finish(backup: &mut Backup<'_>, worker: &mut Worker<'_>) -> Result<BackupAnswer, Failure> {
    backup.begin_finish(RESTORE)?;
    for _ in 0..100 {
        if let Some(answer) = backup.finished(RESTORE)? {
            return Ok(answer);
        }
        worker.take();
    }
    panic!("the restore was never finished");
}

#[test]
fn a_restore_stores_each_live_topics_section_and_finishes() {
    let source = source();
    let (records, section) = section();
    let (empty, nothing) = empty_section();
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    let mut reader = registry.reader();
    let mut taker = handover.clone();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut taker, config())
        .unwrap()
        .restoring();
    assert_eq!(worker.sync().created, []);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);

    for (section, records) in [(section, records), (nothing, empty)] {
        assert_eq!(
            store_for(RESTORE, &mut backup, &mut worker, section, records),
            Ok(BackupAnswer::Stored)
        );
    }
    assert_eq!(finish(&mut backup, &mut worker), Ok(BackupAnswer::Finished));
    assert!(
        worker.take().finished,
        "a worker restarted finds it finished"
    );
    drop(worker);
    assert_holds(&mut logs, &source);
    for topic in [TOPIC, OTHER] {
        assert_eq!(logs.get(topic).unwrap().syncs(), 1, "{topic:?}");
    }
    assert_eq!(
        LogWrite::end(logs.get(OTHER).unwrap()).unwrap(),
        nothing.end
    );
    assert_eq!(Batches::list(&handover).unwrap(), []);
}

#[test]
fn a_restore_without_a_live_topics_section_is_refused_its_finish() {
    let (empty, nothing) = empty_section();
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    let mut reader = registry.reader();
    let mut taker = handover.clone();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut taker, config())
        .unwrap()
        .restoring();
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    store_for(RESTORE, &mut backup, &mut worker, nothing, empty).unwrap();
    let refused = Err(Failure::Refused(format!(
        "topic {} has no section stored to its end",
        "01".repeat(16)
    )));
    assert_eq!(finish(&mut backup, &mut worker), refused);
    assert_eq!(finish(&mut backup, &mut worker), refused);
}

#[test]
fn a_restore_outside_restore_mode_stores_and_finishes_nothing() {
    let (empty, nothing) = empty_section();
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut handover = MemoryHandover::default();
    let mut reader = registry.reader();
    let mut taker = handover.clone();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut taker, config()).unwrap();
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    let refused = |reason: &str| Err(Failure::Refused(reason.to_owned()));
    assert_eq!(
        store_for(RESTORE, &mut backup, &mut worker, nothing, empty),
        refused("the server is not in restore mode")
    );
    assert_eq!(
        finish(&mut backup, &mut worker),
        refused("the server is not in restore mode")
    );
    assert_eq!(
        backup.begin_finish(UNARCHIVING),
        Err(Failure::NoSuchOperation)
    );
}

#[test]
fn a_restore_finishes_only_once_no_batch_waits_and_every_log_ends_as_its_section() {
    let registry = restoring();
    let (_, nothing) = empty_section();
    let elsewhere = End {
        lsn: Lsn(3),
        topic_chain: TOPIC.seed(),
    };
    let mut handover = handing(&Batch {
        operation: RESTORE,
        topic: OTHER,
        number: 0,
        ..first_batch(nothing)
    });
    handover.put_finish(RESTORE).unwrap();
    let mut logs = MemoryLogs::default();
    Logs::create(&mut logs, TOPIC).unwrap();
    let stored = Outcome::Stored {
        number: 0,
        end: Some(elsewhere),
    };
    handover.record(RESTORE, Some(TOPIC), &stored).unwrap();
    handover
        .record(
            RESTORE,
            Some(OTHER),
            &Outcome::Stored {
                number: 0,
                end: None,
            },
        )
        .unwrap();
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert_eq!((taken.finished, &taken.finish_refused), (false, &None));
    assert_eq!(Outcomes::outcome(&handover, RESTORE, None).unwrap(), None);

    Handover::remove(&mut handover, RESTORE, OTHER, 0).unwrap();
    let mut reader = registry.reader();
    let taken = Worker::new(&mut logs, &mut reader, &mut handover, config())
        .unwrap()
        .restoring()
        .take();
    assert_eq!(
        taken.finish_refused,
        Some(format!(
            "the log of topic {} does not end where its section did",
            "01".repeat(16)
        ))
    );

    let mut handover = MemoryHandover::default();
    handover.put_finish(RESTORE).unwrap();
    let at_start = Outcome::Stored {
        number: 0,
        end: Some(End::start(TOPIC)),
    };
    handover.record(RESTORE, Some(TOPIC), &at_start).unwrap();
    let unended = Outcome::Stored {
        number: 0,
        end: None,
    };
    handover.record(RESTORE, Some(OTHER), &unended).unwrap();
    let mut reader = registry.reader();
    let taken = Worker::new(&mut logs, &mut reader, &mut handover, config())
        .unwrap()
        .restoring()
        .take();
    assert_eq!(
        taken.finish_refused,
        Some(format!(
            "topic {} has no section stored to its end",
            "02".repeat(16)
        ))
    );

    let mut registry = unarchiving(elsewhere);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    assert_eq!(
        backup.begin_finish(UNARCHIVING),
        Err(Failure::NoSuchOperation)
    );
    drop(backup);
    registry.end_operation().unwrap();
}

#[test]
fn a_restore_refuses_a_section_of_a_topic_not_live_or_not_from_its_start() {
    let source = source();
    let (_, section) = section();
    let mut registry = restoring();
    registry
        .apply(Change::DeleteTopic { id: OTHER }, Timestamp(1))
        .unwrap();
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut handover = MemoryHandover::default();
    let mut backup = Backup::new(&mut readers, &mut reader, &mut handover, WIDE);
    let (_, nothing) = empty_section();
    assert_eq!(
        backup.begin_store(RESTORE, nothing),
        Err(Failure::NoSuchOperation)
    );
    drop(backup);

    let entries = taipe_core::log::conformance::section_of(&source);
    let restored = |batch: Batch| Batch {
        operation: RESTORE,
        ..batch
    };
    let cases = [
        (
            restored(Batch {
                topic: OTHER,
                ..first_batch(nothing)
            }),
            "the topic is not live",
        ),
        (
            restored(Batch {
                number: 1,
                end: None,
                ..first_batch(section)
            }),
            "the topic has no log for the batch to continue",
        ),
        (
            restored(Batch {
                entries: entries[..2].to_vec(),
                ..first_batch(section)
            }),
            "not at LSN 6 as it names",
        ),
    ];
    for (batch, said) in cases {
        let mut handover = handing(&batch);
        if batch.number == 1 {
            let stored = Outcome::Stored {
                number: 0,
                end: None,
            };
            handover.record(RESTORE, Some(TOPIC), &stored).unwrap();
        }
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let taken = Worker::new(&mut logs, &mut reader, &mut handover, config())
            .unwrap()
            .restoring()
            .take();
        assert_eq!(taken.refused.len(), 1, "{said}: {taken:?}");
        assert!(taken.refused[0].2.contains(said), "{said}: {taken:?}");
    }
}

/// Fails if `fails` names `method`, as each fake below does the method it
/// is set to fail.
fn fail(fails: &Cell<&'static str>, method: &str) -> Result<(), StorageError> {
    if fails.get() == method {
        Err(StorageError::new(format!("{method} failed")))
    } else {
        Ok(())
    }
}

/// Both sides of a memory handover, failing the method named in `fails`.
struct Failing {
    handover: MemoryHandover,
    fails: Rc<Cell<&'static str>>,
}

impl Failing {
    fn new(handover: &MemoryHandover) -> (Self, Rc<Cell<&'static str>>) {
        let fails = Rc::new(Cell::new(""));
        let failing = Self {
            handover: handover.clone(),
            fails: fails.clone(),
        };
        (failing, fails)
    }
}

impl Outcomes for Failing {
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        fail(&self.fails, "outcome")?;
        Outcomes::outcome(&self.handover, operation, topic)
    }
}

impl Handover for Failing {
    fn put(&mut self, batch: &Batch) -> Result<(), StorageError> {
        fail(&self.fails, "put")?;
        self.handover.put(batch)
    }

    fn put_finish(&mut self, operation: OperationId) -> Result<(), StorageError> {
        self.handover.put_finish(operation)
    }

    fn waiting(&self) -> Result<u64, StorageError> {
        fail(&self.fails, "waiting")?;
        self.handover.waiting()
    }

    fn remove(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        upto: u64,
    ) -> Result<(), StorageError> {
        fail(&self.fails, "remove")?;
        Handover::remove(&mut self.handover, operation, topic, upto)
    }

    fn clear(&mut self) -> Result<(), StorageError> {
        self.handover.clear()
    }
}

impl Batches for Failing {
    fn list(&self) -> Result<Vec<Handed>, StorageError> {
        fail(&self.fails, "list")?;
        self.handover.list()
    }

    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError> {
        fail(&self.fails, "read")?;
        let read = self.handover.read(handed)?;
        Ok(match self.fails.get() {
            "vanish" => None,
            "misname" => read.map(|batch| Batch {
                number: batch.number + 1,
                ..batch
            }),
            _ => read,
        })
    }

    fn record(
        &mut self,
        operation: OperationId,
        topic: Option<TopicId>,
        outcome: &Outcome,
    ) -> Result<(), StorageError> {
        fail(&self.fails, "record")?;
        self.handover.record(operation, topic, outcome)
    }

    fn remove_outcomes(&mut self, keep: Option<OperationId>) -> Result<(), StorageError> {
        fail(&self.fails, "remove_outcomes")?;
        self.handover.remove_outcomes(keep)
    }
}

#[test]
fn a_handover_that_fails_fails_the_store_as_unavailable_and_keeps_its_batch() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut memory = MemoryHandover::default();
    let (mut failing, fails) = Failing::new(&memory);
    let mut backup = Backup::new(&mut readers, &mut reader, &mut failing, WIDE);
    let unavailable = Failure::Unavailable;

    fails.set("outcome");
    assert_eq!(
        backup.begin_store(UNARCHIVING, section),
        Err(unavailable.clone())
    );
    fails.set("");
    backup.begin_store(UNARCHIVING, section).unwrap();
    let mut records = records.into_iter();
    for record in records.by_ref().take(4) {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    for method in ["waiting", "put", "outcome"] {
        fails.set(method);
        assert_eq!(backup.flush(), Err(unavailable.clone()), "{method}");
    }
    fails.set("");
    assert!(backup.flush().unwrap());
    assert_eq!(handed(&memory).len(), 1);

    memory
        .record(
            UNARCHIVING,
            Some(TOPIC),
            &Outcome::Stored {
                number: 0,
                end: None,
            },
        )
        .unwrap();
    for record in records.by_ref().take(3) {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    fails.set("remove");
    assert_eq!(backup.flush(), Err(unavailable.clone()));
    fails.set("");
    for record in records {
        assert!(backup.flush().unwrap());
        backup.store(record).unwrap();
    }
    assert!(backup.flush().unwrap());
    assert_eq!(
        Batches::list(&memory).unwrap().len(),
        3,
        "batch 0 removed, as stored"
    );
    assert_eq!(backup.stored_batch(), Some(0));
    memory
        .record(
            UNARCHIVING,
            Some(TOPIC),
            &Outcome::Stored {
                number: 1,
                end: None,
            },
        )
        .unwrap();
    assert_eq!(backup.stored(), Ok(None));
    assert_eq!(backup.stored_batch(), Some(1));

    memory
        .record(
            UNARCHIVING,
            Some(TOPIC),
            &Outcome::Stored {
                number: 3,
                end: Some(section.end),
            },
        )
        .unwrap();
    for method in ["outcome", "remove"] {
        fails.set(method);
        assert_eq!(backup.stored(), Err(unavailable.clone()), "{method}");
    }
    fails.set("");
    assert_eq!(backup.stored(), Ok(Some(BackupAnswer::Stored)));
    assert_eq!(Batches::list(&memory).unwrap(), []);
}

#[test]
fn a_store_abandoned_or_refused_holds_nothing_more() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let mut memory = MemoryHandover::default();
    let (mut failing, fails) = Failing::new(&memory);
    let mut backup = Backup::new(&mut readers, &mut reader, &mut failing, WIDE);

    backup.begin_store(UNARCHIVING, section).unwrap();
    fails.set("remove");
    backup.abandon();
    fails.set("");
    assert_eq!(backup.store(records[0].clone()), Err(Failure::Unavailable));

    backup.begin_store(UNARCHIVING, section).unwrap();
    for record in records.iter().take(4) {
        assert!(backup.flush().unwrap());
        backup.store(record.clone()).unwrap();
    }
    assert!(backup.flush().unwrap());
    backup.store(records[4].clone()).unwrap();
    backup.store(records[5].clone()).unwrap();
    backup.store(records[6].clone()).unwrap();
    memory
        .record(
            UNARCHIVING,
            Some(TOPIC),
            &Outcome::Refused {
                number: 0,
                reason: "no room".into(),
            },
        )
        .unwrap();
    assert_eq!(backup.flush(), Err(Failure::Refused("no room".into())));
    assert_eq!(backup.store(records[7].clone()), Err(Failure::Unavailable));
    drop(backup);
    assert_eq!(Batches::list(&memory).unwrap(), []);
}

#[test]
fn finishing_waits_in_the_handover_until_its_operation_ends_or_it_is_cleared() {
    let (_, section) = section();
    let mut handover = handing(&first_batch(section));
    handover.put_finish(UNARCHIVING).unwrap();
    handover.put_finish(BACKUP).unwrap();
    Handover::remove(&mut handover, UNARCHIVING, TOPIC, 0).unwrap();
    assert_eq!(
        Batches::list(&handover).unwrap(),
        [Handed::Finish {
            operation: UNARCHIVING
        }]
    );
    assert_eq!(
        Batches::read(
            &handover,
            Handed::Finish {
                operation: UNARCHIVING
            }
        )
        .unwrap(),
        None
    );
    handover.clear().unwrap();
    assert_eq!(Batches::list(&handover).unwrap(), []);
}

/// A log that fails the method named in `fails`, and is a memory log
/// besides.
struct FaultyLog {
    log: MemoryLog,
    fails: Rc<Cell<&'static str>>,
}

impl FaultyLog {}

impl LogWrite for FaultyLog {
    fn head(
        &self,
        stream: &taipe_core::log::StreamId,
    ) -> Result<Option<taipe_core::log::Head>, StorageError> {
        self.log.head(stream)
    }

    fn end(&self) -> Result<End, StorageError> {
        fail(&self.fails, "end")?;
        LogWrite::end(&self.log)
    }

    fn digests(
        &self,
        stream: &taipe_core::log::StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<taipe_core::log::Digest>>, StorageError> {
        self.log.digests(stream, generation, offset, count)
    }

    fn store(
        &mut self,
        commit: &taipe_core::log::backend::Commit,
    ) -> Result<taipe_core::log::Stored, StorageError> {
        fail(&self.fails, "store")?;
        self.log.store(commit)
    }

    fn store_dictionary(&mut self, trained: u64, bytes: Bytes) -> Result<(), StorageError> {
        fail(&self.fails, "store_dictionary")?;
        self.log.store_dictionary(trained, bytes)
    }

    fn stop(&mut self, operation: OperationId) -> Result<taipe_core::log::Stopped, StorageError> {
        self.log.stop(operation)
    }

    fn resume(&mut self) -> Result<(), StorageError> {
        self.log.resume()
    }

    fn stopped(&self) -> Result<Option<taipe_core::log::Stopped>, StorageError> {
        LogWrite::stopped(&self.log)
    }

    fn trainable(&self) -> Result<taipe_core::log::Trainable, StorageError> {
        self.log.trainable()
    }

    fn train(
        &mut self,
        trained: u64,
        sample: u64,
    ) -> Result<Option<taipe_core::log::Trained>, taipe_core::log::TrainError> {
        self.log.train(trained, sample)
    }
}

/// Memory logs of `TOPIC` whose staged log is a [`FaultyLog`], failing the
/// method named in `fails`.
struct FaultyLogs {
    logs: MemoryLogs,
    staged: Option<FaultyLog>,
    fails: Rc<Cell<&'static str>>,
}

impl FaultyLogs {
    fn new() -> (Self, Rc<Cell<&'static str>>) {
        let fails = Rc::new(Cell::new(""));
        let logs = Self {
            logs: MemoryLogs::default(),
            staged: None,
            fails: fails.clone(),
        };
        (logs, fails)
    }
}

impl Logs for FaultyLogs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        fail(&self.fails, "log")?;
        self.logs.log(topic)
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Logs::create(&mut self.logs, topic)
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(topic)
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.topics()
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        fail(&self.fails, "staged")?;
        let fails = self.fails.clone();
        Ok(self.staged.get_or_insert_with(|| FaultyLog {
            log: MemoryLog::new(topic),
            fails,
        }))
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        fail(&self.fails, "move_staged")?;
        let staged = self
            .staged
            .take()
            .ok_or_else(|| StorageError::new("nothing staged"))?;
        *self.logs.create(topic) = staged.log;
        Ok(())
    }

    fn remove_staged(&mut self, _: TopicId) -> Result<(), StorageError> {
        fail(&self.fails, "remove_staged")?;
        self.staged = None;
        Ok(())
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        fail(&self.fails, "staged_topics")?;
        Ok(self.staged.iter().map(|_| TOPIC).collect())
    }
}

/// Takes what `batches` hold for the registry's operation, with a worker
/// started afresh over `logs`.
fn take_from(logs: &mut dyn Logs, registry: &MemoryRegistry, batches: &mut dyn Batches) -> Taken {
    let mut reader = registry.reader();
    Worker::new(logs, &mut reader, batches, config())
        .unwrap()
        .take()
}

#[test]
fn a_storage_failure_while_taking_a_batch_is_tried_again_rather_than_refused() {
    let source = source();
    let (records, section) = section();
    let registry = unarchiving(section.end);
    for method in [
        "staged",
        "end",
        "store_dictionary",
        "store",
        "staged_topics",
        "move_staged",
    ] {
        let mut handover = MemoryHandover::default();
        hand_over(&registry, &mut handover, records.clone());
        let (mut logs, fails) = FaultyLogs::new();
        fails.set(method);
        let taken = take_from(&mut logs, &registry, &mut handover);
        assert_eq!(taken.failed.len(), 1, "{method}: {taken:?}");
        assert_eq!(taken.refused, [], "{method}");
        fails.set("");
        let taken = take_from(&mut logs, &registry, &mut handover);
        assert_eq!(taken.moved, [TOPIC], "{method}: {taken:?}");
        assert_holds(&mut logs.logs, &source);
    }
}

#[test]
fn a_storage_failure_at_a_sections_end_is_tried_again_rather_than_refused() {
    let source = source();
    let (_, section) = section();
    let registry = unarchiving(section.end);
    let entries = taipe_core::log::conformance::section_of(&source);
    let short = Batch {
        entries: entries[..2].to_vec(),
        ..first_batch(section)
    };
    for (method, batch) in [("log", first_batch(section)), ("remove_staged", short)] {
        let mut handover = handing(&batch);
        let (mut logs, fails) = FaultyLogs::new();
        fails.set(method);
        let taken = take_from(&mut logs, &registry, &mut handover);
        assert_eq!(taken.failed.len(), 1, "{method}: {taken:?}");
        assert_eq!(taken.refused, [], "{method}");
        fails.set("");
        let taken = take_from(&mut logs, &registry, &mut handover);
        assert_eq!(taken.refused.len(), 1, "{method}: {taken:?}");
        assert!(logs.staged.is_none(), "{method}");
    }
}

#[test]
fn batches_that_fail_to_be_read_or_recorded_are_tried_again() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let elsewhere = Batch {
        after: section.end,
        end: None,
        ..first_batch(section)
    };
    for method in ["remove_outcomes", "outcome", "list", "read", "record"] {
        let mut memory = MemoryHandover::default();
        if method == "record" {
            memory.put(&elsewhere).unwrap();
        } else {
            hand_over(&registry, &mut memory, records.clone());
        }
        let (mut failing, fails) = Failing::new(&memory);
        fails.set(method);
        let mut logs = MemoryLogs::default();
        let taken = take_from(&mut logs, &registry, &mut failing);
        assert_eq!(taken.failed.len(), 1, "{method}: {taken:?}");
        assert_eq!(taken.refused, [], "{method}");
        let stored = if method == "remove_outcomes" { 4 } else { 0 };
        assert_eq!(taken.stored.len(), stored, "{method}");
    }

    let mut memory = MemoryHandover::default();
    let mut logs = MemoryLogs::default();
    let taken = Worker::new(&mut logs, &mut Unreadable, &mut memory, config())
        .unwrap()
        .take();
    assert_eq!(taken.failed.len(), 1, "{taken:?}");
}

#[test]
fn a_batch_gone_or_not_the_one_its_name_says_is_not_stored() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    for method in ["vanish", "misname"] {
        let mut memory = MemoryHandover::default();
        hand_over(&registry, &mut memory, records.clone());
        memory.put_finish(UNARCHIVING).unwrap();
        let (mut failing, fails) = Failing::new(&memory);
        fails.set(method);
        let mut logs = MemoryLogs::default();
        let taken = take_from(&mut logs, &registry, &mut failing);
        assert_eq!(taken.stored, [], "{method}");
        let refused: Vec<_> = taken
            .refused
            .iter()
            .map(|refused| refused.2.as_str())
            .collect();
        let expected: &[&str] = if method == "misname" {
            &["the batch is not the one its name says"]
        } else {
            &[]
        };
        assert_eq!(refused, expected, "{method}");
    }

    let mut memory = MemoryHandover::default();
    hand_over(&registry, &mut memory, records);
    memory.put_finish(UNARCHIVING).unwrap();
    let mut logs = MemoryLogs::default();
    let taken = take_from(&mut logs, &registry, &mut memory);
    assert_eq!(taken.stored.len(), 4, "a finishing batch is passed over");
}

#[test]
fn a_batch_for_a_topic_not_archived_is_refused() {
    let (_, section) = section();
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    registry
        .begin(Operation::Unarchiving {
            id: UNARCHIVING,
            topic: TOPIC,
        })
        .unwrap();
    let mut handover = handing(&first_batch(section));
    let mut logs = MemoryLogs::default();
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert_eq!(
        taken.refused,
        [(TOPIC, 0, "the topic is not archived".to_owned())]
    );
}

#[test]
fn a_worker_ticks_at_once_after_taking_a_batch_and_often_while_batches_may_come() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut handover = MemoryHandover::default();
    hand_over(&registry, &mut handover, records);
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    assert_eq!(worker.next_tick(), None);
    let now = std::time::Instant::now();
    assert_eq!(worker.tick_alone(now).stored.len(), 4);
    assert_eq!(worker.next_tick(), Some(Duration::ZERO));
    assert_eq!(worker.tick_alone(now).stored, []);
    assert_eq!(worker.next_tick(), Some(Worker::STORING_TICK));
    drop(worker);
    let mut registry = registry;
    registry.end_operation().unwrap();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config()).unwrap();
    worker.tick_alone(now);
    assert_eq!(worker.next_tick(), None);
}

#[test]
fn a_worker_whose_tick_failed_waits_its_sync_before_the_next() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut memory = MemoryHandover::default();
    hand_over(&registry, &mut memory, records);
    let (mut failing, fails) = Failing::new(&memory);
    fails.set("list");
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, &mut failing, config()).unwrap();
    assert_eq!(worker.tick_alone(std::time::Instant::now()).failed.len(), 1);
    assert_eq!(worker.next_tick(), None);
}

#[test]
fn a_store_neither_takes_a_record_while_a_batch_waits_nor_leaves_its_batches_behind() {
    let (records, section) = section();
    let registry = unarchiving(section.end);
    let mut readers = MemoryReaders::default();
    let mut reader = registry.reader();
    let handover = MemoryHandover::default();
    let mut lent = handover.clone();
    let narrow = Batching {
        batch_bytes: 5,
        incoming_bytes: 1,
    };
    let mut backup = Backup::new(&mut readers, &mut reader, &mut lent, narrow);
    backup.begin_store(UNARCHIVING, section).unwrap();
    let mut records = records.into_iter();
    while backup.flush().unwrap() {
        backup.store(records.next().unwrap()).unwrap();
    }
    assert_eq!(
        backup.store(records.next().unwrap()),
        Err(Failure::Unavailable)
    );
    backup.begin_store(UNARCHIVING, section).unwrap();
    assert_eq!(Batches::list(&handover).unwrap(), []);
}

#[test]
fn an_unarchived_section_of_one_batch_replaces_the_archived_log_still_in_place() {
    let source = source();
    let (_, section) = section();
    let registry = unarchiving(section.end);
    let mut logs = MemoryLogs::default();
    let old = Logs::create(&mut logs, TOPIC).unwrap();
    for entry in taipe_core::log::conformance::section_of(&source) {
        old.restore(LogWrite::end(old).unwrap(), vec![entry]).unwrap();
    }
    old.stop(OperationId([3; 16])).unwrap();
    let whole = Batch {
        entries: taipe_core::log::conformance::section_of(&source),
        ..first_batch(section)
    };
    let mut handover = handing(&whole);
    let taken = take_from(&mut logs, &registry, &mut handover);
    assert_eq!((taken.stored, taken.moved), (vec![(TOPIC, 0)], vec![TOPIC]));
    assert_eq!(LogWrite::stopped(logs.get(TOPIC).unwrap()).unwrap(), None);
}
