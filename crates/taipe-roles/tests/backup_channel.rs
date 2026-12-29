use std::cell::Cell;
use std::os::unix::net;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, mpsc};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Clock as _;

use bytes::Bytes;
use compio::net::UnixStream;
use taipe_core::clock::SystemClock;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{APPENDED, MIB, push, records, stream};
use taipe_core::log::section::{self, Section};
use taipe_core::log::{
    End, Kept, LogRead, LogWrite, Logs, Lsn, MemoryLog, MemoryLogs, ReadLimit, StorageError,
    StreamId, TopicId,
};
use taipe_core::registry::{
    Audited, Change, MemoryRegistry, MemoryRegistryReader, Operation, OperationId, Registry,
    RegistryRead, RegistryWrite,
};
use taipe_ipc::{Client, Ended as Closed, IncarnationId, Server, Share};
use taipe_metrics::{
    MemoryMetrics, MemoryTopicMetrics, NoopTopicMetrics, TopicEntry, TopicManifest,
    TopicMetricsRead as _, TopicSlot, topic,
};
use taipe_roles::ingest::backup::{Backup, BackupError, Ended, Finish, Service, Store, Stored};
use taipe_roles::ingest::{
    self, BackupShare, Config, Ingest, LogError, RestoreMarker, Train, TrainError, Worker,
};
use taipe_wire::auth::WorkerKeys;

pub mod keys;
mod relay;
mod reported;
mod still;
pub mod wall;

use keys::{connection_key_root, voucher_key};
use relay::Told;
use reported::Log;
use wall::Wall;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const RESTORE: OperationId = OperationId([9; 16]);
const UNARCHIVING: OperationId = OperationId([8; 16]);
const ELSEWHERE: OperationId = OperationId([7; 16]);
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 24;
const CEILING: u64 = 1 << 30;
const WAIT: Duration = Duration::from_secs(10);

static KEYS: LazyLock<WorkerKeys> =
    LazyLock::new(|| WorkerKeys::new(voucher_key(), connection_key_root()));

/// Where the worker records what no test reads back.
static METRICS: LazyLock<MemoryMetrics> = LazyLock::new(MemoryMetrics::new);

fn config() -> Config {
    Config {
        rules: Vec::new(),
        sync: Duration::from_secs(1),
        backup_share: BackupShare::default(),
    }
}

struct Marker {
    present: bool,
    durable: bool,
    failing_syncs: usize,
}

impl RestoreMarker for Marker {
    fn is_present(&self) -> Result<bool, StorageError> {
        Ok(self.present)
    }

    fn remove(&mut self) -> Result<(), StorageError> {
        self.present = false;
        if self.failing_syncs > 0 {
            self.failing_syncs -= 1;
            return Err(StorageError::new("the directory sync failed"));
        }
        self.durable = true;
        Ok(())
    }
}

fn marked() -> Marker {
    Marker {
        present: true,
        durable: false,
        failing_syncs: 0,
    }
}

/// Returns a log of `TOPIC` holding `count` records, ten to an append.
fn source(count: usize) -> MemoryLog {
    let mut log = MemoryLog::new(TOPIC);
    let s = stream(1, "a");
    for first in (0..count).step_by(10) {
        push(&mut log, &s, "h", &records(first, 10.min(count - first)));
    }
    log
}

fn entries(log: &dyn LogRead) -> Vec<section::Entry> {
    log.read(Lsn(1), ReadLimit::entries(usize::MAX))
        .unwrap()
        .into_iter()
        .map(section::Entry::from)
        .collect()
}

fn end(log: &dyn LogRead) -> End {
    LogRead::end(log).unwrap()
}

/// Returns the calls that store `entries` as `section` for `operation`,
/// `per` entries to a call.
fn calls(
    operation: OperationId,
    section: Section,
    entries: &[section::Entry],
    per: usize,
) -> Vec<Store> {
    let chunks: Vec<_> = entries.chunks(per).collect();
    let last = chunks.len().saturating_sub(1);
    let mut calls: Vec<Store> = chunks
        .into_iter()
        .enumerate()
        .map(|(n, chunk)| Store {
            operation,
            opens: (n == 0).then_some(section),
            entries: chunk.to_vec(),
            ends: n == last,
        })
        .collect();
    if calls.is_empty() {
        calls.push(Store {
            operation,
            opens: Some(section),
            entries: Vec::new(),
            ends: true,
        });
    }
    calls
}

fn store_all(service: &mut impl Service, calls: Vec<Store>) -> Vec<Result<Stored, BackupError>> {
    calls.into_iter().map(|call| service.store(call)).collect()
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

fn restoring() -> MemoryRegistry {
    restoring_with(false)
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
            end,
        })
        .unwrap();
    registry
}

fn refused(stored: Result<Stored, BackupError>) -> String {
    match stored {
        Err(BackupError::Refused(reason)) => reason,
        other => panic!("{other:?}"),
    }
}

fn whole(topic: TopicId) -> Section {
    Section {
        topic,
        end: End::start(topic),
    }
}

#[test]
fn a_restore_section_stored_in_several_calls_ends_at_its_end_with_the_trainable_bytes() {
    let source = source(30);
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };

    let stored = store_all(
        &mut worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock),
        calls(RESTORE, section, &entries(&source), 7),
    );

    assert_eq!(stored.len(), 5);
    let mut bytes = 0;
    for (n, stored) in stored.into_iter().enumerate() {
        let stored = stored.unwrap();
        let trainable = stored.trainable.unwrap();
        assert!(trainable.bytes > bytes);
        bytes = trainable.bytes;
        assert_eq!(stored.ended, (n == 4).then_some(Ended::Restored));
    }
    drop(worker);
    let log = logs.get(TOPIC).unwrap();
    assert_eq!(bytes, LogWrite::trainable(&source).unwrap().bytes);
    assert_eq!(entries(log), entries(&source));
    assert_eq!(end(log), end(&source));
}

/// Returns each stream of `log` with its append time.
fn appended(log: &dyn LogRead) -> Vec<(StreamId, Timestamp)> {
    log.streams(None, usize::MAX).unwrap()
}

/// Returns a log of `TOPIC` holding a stream of each of two identities,
/// appended at [`APPENDED`].
fn two_streams() -> MemoryLog {
    let mut log = MemoryLog::new(TOPIC);
    push(&mut log, &stream(1, "a"), "h", &records(0, 10));
    push(&mut log, &stream(2, "b"), "h", &records(10, 4));
    log
}

#[test]
fn a_restored_log_carries_the_time_of_its_restore_not_its_sources() {
    let source = two_streams();
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let restored = Timestamp(APPENDED.0 + 60_000);

    for stored in store_all(
        &mut worker.serving_restore(&mut marker, &Wall::at(restored)),
        calls(RESTORE, section, &entries(&source), 4),
    ) {
        stored.unwrap();
    }

    drop(worker);
    let log = logs.get(TOPIC).unwrap();
    assert_eq!(entries(log), entries(&source));
    assert!(entries(log).iter().all(|entry| entry.stored == APPENDED));
    assert_eq!(
        appended(log),
        [(stream(1, "a"), restored), (stream(2, "b"), restored)]
    );
}

#[test]
fn an_unarchived_log_carries_the_time_of_each_store_into_its_streams_and_keeps_stored_times() {
    let source = two_streams();
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut calls = calls(UNARCHIVING, section, &entries(&source), 10);
    let last = calls.pop().unwrap();
    let (first, second) = (Timestamp(APPENDED.0 + 1), Timestamp(APPENDED.0 + 2));
    let wall = Wall::at(first);

    for stored in store_all(
        &mut worker.serving(&KEYS, CEILING, &wall, &*METRICS, &NoopTopicMetrics),
        calls,
    ) {
        stored.unwrap();
    }
    wall.set(second);
    let stored = worker
        .serving(&KEYS, CEILING, &wall, &*METRICS, &NoopTopicMetrics)
        .store(last)
        .unwrap();

    assert_eq!(stored.ended, Some(Ended::InPlace));
    drop(worker);
    let log = logs.get(TOPIC).unwrap();
    assert_eq!(entries(log), entries(&source));
    assert!(entries(log).iter().all(|entry| entry.stored == APPENDED));
    assert_eq!(
        appended(log),
        [(stream(1, "a"), first), (stream(2, "b"), second)]
    );
}

#[test]
fn an_unarchiving_section_stored_in_several_calls_is_moved_into_place() {
    let source = source(30);
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut calls = calls(UNARCHIVING, section, &entries(&source), 7);
    let last = calls.pop().unwrap();

    let manifest = TopicManifest::new(vec![TopicEntry {
        id: TOPIC.0,
        name: "topic".to_owned(),
    }])
    .unwrap();
    let topic_metrics = MemoryTopicMetrics::new(&manifest);
    for stored in store_all(
        &mut worker.serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &topic_metrics,
        ),
        calls,
    ) {
        assert_eq!(stored.unwrap().ended, None);
    }
    let stored = worker
        .serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &topic_metrics,
        )
        .store(last)
        .unwrap();

    assert_eq!(stored.ended, Some(Ended::InPlace));
    assert_eq!(
        topic_metrics.counter(TopicSlot::Tracked(0), topic::INGEST_TOPIC_APPENDS),
        0
    );
    assert_eq!(
        topic_metrics.counter(TopicSlot::Other, topic::INGEST_TOPIC_APPENDS),
        0
    );
    drop(worker);
    assert_eq!(logs.staged_topics().unwrap(), []);
    let log = logs.get(TOPIC).unwrap();
    assert_eq!(entries(log), entries(&source));
}

#[test]
fn a_restore_section_ending_elsewhere_is_refused_and_holds_no_end() {
    let source = source(20);
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let all = entries(&source);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);

    let mut stored = store_all(&mut serving, calls(RESTORE, section, &all[..15], 5));
    let reason = refused(stored.pop().unwrap());
    assert!(
        reason.starts_with(&format!(
            "the section of topic {} ends at LSN 15,",
            hex::encode(TOPIC.0)
        )),
        "{reason}"
    );
    assert!(stored.into_iter().all(|stored| stored.is_ok()));
    store_all(&mut serving, calls(RESTORE, whole(OTHER), &[], 1))
        .pop()
        .unwrap()
        .unwrap();
    let finished = serving.finish(Finish { operation: RESTORE });
    assert!(
        matches!(&finished, Err(BackupError::Refused(reason)) if reason.contains("no section stored to its end")),
        "{finished:?}"
    );
    assert!(marker.present);
}

#[test]
fn an_unarchiving_section_ending_elsewhere_is_refused_and_its_staged_log_dropped() {
    let source = source(20);
    let all = entries(&source);
    let shorter = source_of(&all[..15]);
    for (named, sent) in [
        (end(&source), &all[..15]),
        (end(&shorter), &all[..15]),
        (end(&shorter), &all[..]),
    ] {
        let registry = unarchiving(end(&source));
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
        let section = Section {
            topic: TOPIC,
            end: named,
        };

        let mut stored = store_all(
            &mut worker.serving(
                &KEYS,
                CEILING,
                &taipe_core::clock::SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
            ),
            calls(UNARCHIVING, section, sent, 5),
        );

        let reason = refused(stored.pop().unwrap());
        assert!(
            reason.starts_with(&format!(
                "the section of topic {} ends at LSN",
                hex::encode(TOPIC.0)
            )),
            "{reason}"
        );
        drop(worker);
        assert_eq!(logs.staged_topics().unwrap(), []);
        assert!(logs.get(TOPIC).is_none());
    }
}

fn source_of(entries: &[section::Entry]) -> MemoryLog {
    let mut log = MemoryLog::new(TOPIC);
    log.restore(End::start(TOPIC), entries.to_vec(), APPENDED)
        .unwrap();
    log
}

#[test]
fn a_call_naming_an_operation_not_in_progress_is_refused_and_stores_nothing() {
    let source = source(10);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let all = entries(&source);
    for registry in [restoring(), MemoryRegistry::new()] {
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut marker = marked();
        let mut worker = Worker::new(&mut logs, &mut reader, config())
            .unwrap()
            .restoring();
        let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);

        let reason = refused(serving.store(calls(ELSEWHERE, section, &all, 10).remove(0)));

        assert_eq!(reason, "the call names no operation in progress");
        drop(worker);
        assert!(logs.get(TOPIC).is_none());
    }
}

#[test]
fn a_continuing_call_naming_another_operation_is_refused_and_ends_the_section() {
    let source = source(20);
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut calls = calls(RESTORE, section, &entries(&source), 10);
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    serving.store(calls.remove(0)).unwrap();
    let mut stray = calls[0].clone();
    stray.operation = ELSEWHERE;

    assert_eq!(
        refused(serving.store(stray)),
        "the call names no operation in progress"
    );
    assert_eq!(
        refused(serving.store(calls.remove(0))),
        "the call continues no section"
    );
}

#[test]
fn a_call_that_opens_no_section_and_continues_none_is_refused() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();

    let stored = worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .store(Store {
            operation: RESTORE,
            opens: None,
            entries: entries(&source(1)),
            ends: true,
        });

    assert_eq!(refused(stored), "the call continues no section");
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn an_unarchivings_call_for_another_topic_is_refused() {
    let source = source(10);
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

    let stored = worker
        .serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        )
        .store(calls(UNARCHIVING, whole(OTHER), &[], 1).remove(0));

    assert_eq!(
        refused(stored),
        "the unarchiving in progress is of another topic"
    );
    drop(worker);
    assert_eq!(logs.staged_topics().unwrap(), []);
    assert!(logs.get(OTHER).is_none());
}

#[test]
fn a_backup_or_an_archiving_stores_no_section() {
    for operation in [
        Operation::Backup { id: ELSEWHERE },
        Operation::Archiving {
            id: ELSEWHERE,
            topic: TOPIC,
        },
    ] {
        let mut registry = MemoryRegistry::new();
        create(&mut registry, TOPIC);
        registry.begin(operation).unwrap();
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

        let stored = worker
            .serving(
                &KEYS,
                CEILING,
                &taipe_core::clock::SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
            )
            .store(calls(ELSEWHERE, whole(TOPIC), &[], 1).remove(0));

        assert_eq!(
            refused(stored),
            "the operation in progress stores no section"
        );
    }
}

#[test]
fn a_restore_section_opens_no_log_for_a_topic_that_is_not_live() {
    let mut registry = restoring();
    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let log = Log::start();

    let stored = worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .store(calls(RESTORE, whole(TOPIC), &[], 1).remove(0));

    assert_eq!(refused(stored), "the topic is not live");
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "refused a store topic={TOPIC} operation={RESTORE}"
        )),
        "{logged}"
    );
    assert!(!logged.contains("TopicId("), "{logged}");
    assert!(!logged.contains("OperationId("), "{logged}");
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn a_restore_section_sent_twice_leaves_the_first_in_the_log_and_to_finish() {
    let first = source(10);
    let second = source(20);
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in [
        calls(
            RESTORE,
            Section {
                topic: TOPIC,
                end: end(&first),
            },
            &entries(&first),
            4,
        ),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }

    let stored = serving.store(
        calls(
            RESTORE,
            Section {
                topic: TOPIC,
                end: end(&second),
            },
            &entries(&second),
            20,
        )
        .remove(0),
    );

    assert_eq!(refused(stored), "the topic has a log already");
    assert_eq!(serving.finish(Finish { operation: RESTORE }), Ok(()));
    drop(worker);
    let log = logs.get(TOPIC).unwrap();
    assert_eq!(entries(log), entries(&first));
    assert_eq!(end(log), end(&first));
}

#[test]
fn a_worker_serving_its_front_stores_no_restore_section() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

    let stored = worker
        .serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        )
        .store(calls(RESTORE, whole(TOPIC), &[], 1).remove(0));

    assert_eq!(refused(stored), "the server is not in restore mode");
    drop(worker);
    assert!(logs.get(TOPIC).is_none());
}

#[test]
fn a_sections_first_call_starts_its_staged_log_afresh() {
    let source = source(30);
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let all = entries(&source);
    let mut serving = worker.serving(
        &KEYS,
        CEILING,
        &taipe_core::clock::SystemClock,
        &*METRICS,
        &NoopTopicMetrics,
    );
    let mut cut = calls(UNARCHIVING, section, &all, 10);
    cut.truncate(2);
    for stored in store_all(&mut serving, cut) {
        stored.unwrap();
    }

    let stored = store_all(&mut serving, calls(UNARCHIVING, section, &all, 10));

    assert_eq!(
        stored.last().unwrap().as_ref().unwrap().ended,
        Some(Ended::InPlace)
    );
    drop(worker);
    assert_eq!(entries(logs.get(TOPIC).unwrap()), all);
}

/// Returns a registry where a restore is in progress with its replay ended
/// and `TOPIC` and `OTHER` are live, `OTHER` with an end it was unarchived at
/// if `unarchived`.
fn restoring_with(unarchived: bool) -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    create(&mut registry, OTHER);
    if unarchived {
        registry
            .apply(
                Change::ArchiveTopic {
                    id: OTHER,
                    end: End::start(OTHER),
                },
                Timestamp(1),
            )
            .unwrap();
        registry
            .apply(Change::UnarchiveTopic { id: OTHER }, Timestamp(2))
            .unwrap();
    }
    registry.begin(Operation::Restore { id: RESTORE }).unwrap();
    registry.end_replay().unwrap();
    registry
}

#[test]
fn finishing_is_refused_while_a_live_topic_has_no_section_stored() {
    let source = source(10);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    for unarchived in [false, true] {
        let registry = restoring_with(unarchived);
        assert_eq!(
            registry
                .registry()
                .unwrap()
                .topic(OTHER)
                .unwrap()
                .unarchived()
                .is_some(),
            unarchived
        );
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut marker = marked();
        let mut worker = Worker::new(&mut logs, &mut reader, config())
            .unwrap()
            .restoring();
        let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
        for stored in store_all(&mut serving, calls(RESTORE, section, &entries(&source), 4)) {
            stored.unwrap();
        }

        let finished = serving.finish(Finish { operation: RESTORE });

        assert_eq!(
            finished,
            Err(BackupError::Refused(format!(
                "topic {} has no section stored to its end",
                hex::encode(OTHER.0)
            )))
        );
        assert!(marker.present);
    }
}

#[test]
fn finishing_removes_the_marker_and_answers_finished_again_once_it_is_gone() {
    let source = source(10);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in [
        calls(RESTORE, section, &entries(&source), 4),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }
    assert_eq!(
        serving.finish(Finish {
            operation: ELSEWHERE
        }),
        Err(BackupError::Refused(
            "the call names no restore in progress".into()
        ))
    );

    assert_eq!(serving.finish(Finish { operation: RESTORE }), Ok(()));
    assert_eq!(serving.finish(Finish { operation: RESTORE }), Ok(()));
    assert_eq!(
        serving.finish(Finish {
            operation: ELSEWHERE
        }),
        Err(BackupError::Refused(
            "the call names no restore in progress".into()
        ))
    );
    assert!(!marker.present);
    drop(worker);
    for topic in [TOPIC, OTHER] {
        assert_eq!(logs.get(topic).unwrap().syncs(), 1);
    }
}

#[test]
fn finishing_a_restore_beats_at_each_live_topic() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let (heartbeat, telling) = relay::Relay::new();
    let mut serving = worker
        .serving_restore(&mut marker, &still::Still)
        .beating(&heartbeat, Duration::MAX);
    for call in [
        calls(RESTORE, whole(TOPIC), &[], 1),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }
    assert_eq!(telling.rest(), []);

    assert_eq!(serving.finish(Finish { operation: RESTORE }), Ok(()));

    assert_eq!(telling.take(2), [Told::Beat; 2]);
    assert_eq!(telling.rest(), []);
}

#[test]
fn finishing_answers_finished_once_the_markers_removal_is_durable() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = Marker {
        failing_syncs: 2,
        ..marked()
    };
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in [
        calls(RESTORE, whole(TOPIC), &[], 1),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }

    let answers: Vec<_> = (0..3)
        .map(|_| serving.finish(Finish { operation: RESTORE }))
        .collect();

    assert!(
        matches!(
            answers.as_slice(),
            [
                Err(BackupError::Storage(_)),
                Err(BackupError::Storage(_)),
                Ok(())
            ]
        ),
        "{answers:?}"
    );
    assert!(!marker.present);
    assert!(marker.durable);
}

/// Logs that restore `more` into the next log looked up once it is set.
struct Extended {
    logs: MemoryLogs,
    more: Rc<Cell<Option<Vec<section::Entry>>>>,
}

impl Logs for Extended {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        let Some(log) = Logs::log(&mut self.logs, topic)? else {
            return Ok(None);
        };
        if let Some(more) = self.more.take() {
            let after = log.end()?;
            log.restore(after, more, APPENDED).unwrap();
        }
        Ok(Some(log))
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Logs::create(&mut self.logs, topic)
    }

    fn close(&mut self, topic: TopicId) {
        self.logs.close(topic);
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(topic)
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.topics()
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        self.logs.staged(topic)
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.move_staged(topic)
    }

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove_staged(topic)
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        self.logs.staged_topics()
    }
}

#[test]
fn finishing_is_refused_while_a_live_topics_log_ends_past_its_section() {
    let source = source(20);
    let all = entries(&source);
    let stored = source_of(&all[..10]);
    let section = Section {
        topic: TOPIC,
        end: end(&stored),
    };
    let registry = restoring();
    let more = Rc::new(Cell::new(None));
    let mut logs = Extended {
        logs: MemoryLogs::default(),
        more: Rc::clone(&more),
    };
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in [
        calls(RESTORE, section, &all[..10], 4),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }
    more.set(Some(all[10..].to_vec()));

    let finished = worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .finish(Finish { operation: RESTORE });

    assert_eq!(
        finished,
        Err(BackupError::Refused(format!(
            "the log of topic {} does not end where its section did",
            hex::encode(TOPIC.0)
        )))
    );
    assert!(marker.present);
}

#[test]
fn a_worker_restarted_during_a_restore_refuses_to_finish_it() {
    let source = source(10);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut marker = marked();
    {
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config())
            .unwrap()
            .restoring();
        let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
        for call in [
            calls(RESTORE, section, &entries(&source), 4),
            calls(RESTORE, whole(OTHER), &[], 1),
        ]
        .concat()
        {
            serving.store(call).unwrap();
        }
    }
    let mut reader = registry.reader();
    let mut restarted = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();

    let finished = restarted
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .finish(Finish { operation: RESTORE });

    assert!(
        matches!(&finished, Err(BackupError::Refused(reason)) if reason.contains("no section stored to its end")),
        "{finished:?}"
    );
    assert!(marker.present);
}

#[test]
fn finishing_is_refused_until_the_replay_ended() {
    let mut registry = MemoryRegistry::new();
    create(&mut registry, TOPIC);
    registry.begin(Operation::Restore { id: RESTORE }).unwrap();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in calls(RESTORE, whole(TOPIC), &[], 1) {
        serving.store(call).unwrap();
    }

    assert_eq!(
        serving.finish(Finish { operation: RESTORE }),
        Err(BackupError::Refused(
            "the restore's replay has not ended".into()
        ))
    );
    assert!(marker.present);
    marker.present = false;
    assert_eq!(
        worker
            .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
            .finish(Finish { operation: RESTORE }),
        Err(BackupError::Refused(
            "the restore's replay has not ended".into()
        ))
    );
    assert!(!marker.durable);
    marker.present = true;

    registry.end_replay().unwrap();
    assert_eq!(
        worker
            .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
            .finish(Finish { operation: RESTORE }),
        Ok(())
    );
    assert!(!marker.present);
}

#[test]
fn a_fresh_worker_answers_the_restore_in_progress_finished_once_its_marker_is_gone() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = Marker {
        present: false,
        ..marked()
    };
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();

    assert_eq!(
        worker
            .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
            .finish(Finish {
                operation: ELSEWHERE
            }),
        Err(BackupError::Refused(
            "the call names no restore in progress".into()
        ))
    );
    assert!(!marker.durable);
    assert_eq!(
        worker
            .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
            .finish(Finish { operation: RESTORE }),
        Ok(())
    );
    assert!(marker.durable);
}

#[test]
fn finishing_whose_registry_read_fails_leaves_the_marker() {
    let registry = restoring();
    let failing = Rc::new(Cell::new(false));
    let mut reader = Flaky {
        reader: registry.reader(),
        failing: Rc::clone(&failing),
    };
    let mut logs = MemoryLogs::default();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    for present in [true, false] {
        let mut marker = Marker {
            present,
            ..marked()
        };
        failing.set(true);
        let finished = worker
            .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
            .finish(Finish { operation: RESTORE });
        assert!(
            matches!(&finished, Err(BackupError::Storage(_))),
            "{finished:?}"
        );
        assert_eq!((marker.present, marker.durable), (present, false));
        failing.set(false);
    }
}

#[test]
fn no_store_changes_a_log_once_the_restore_finished() {
    const THIRD: TopicId = TopicId([3; 16]);
    let source = source(20);
    let all = entries(&source);
    let mut registry = MemoryRegistry::new();
    for topic in [TOPIC, OTHER, THIRD] {
        create(&mut registry, topic);
    }
    registry.begin(Operation::Restore { id: RESTORE }).unwrap();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let third = Section {
        topic: THIRD,
        end: end(&source),
    };
    let mut cut = calls(RESTORE, third, &all, 10);
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    for call in [
        calls(RESTORE, whole(TOPIC), &[], 1),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    {
        serving.store(call).unwrap();
    }
    serving.store(cut.remove(0)).unwrap();
    registry
        .replay(&[Audited {
            seq: 4,
            at: Timestamp(4),
            uid: None,
            change: Change::DeleteTopic { id: THIRD },
        }])
        .unwrap();
    registry.end_replay().unwrap();
    assert_eq!(serving.finish(Finish { operation: RESTORE }), Ok(()));

    assert_eq!(
        refused(serving.store(cut.remove(0))),
        "the call continues no section"
    );
    assert_eq!(
        refused(serving.store(calls(RESTORE, whole(TOPIC), &[], 1).remove(0))),
        "the topic has a log already"
    );
    drop(worker);
    assert_eq!(entries(logs.get(THIRD).unwrap()), all[..10]);
    for topic in [TOPIC, OTHER] {
        assert_eq!(end(logs.get(topic).unwrap()), End::start(topic));
    }
}

#[test]
fn a_worker_outside_restore_mode_answers_a_restore_finished() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

    let finished = worker
        .serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        )
        .finish(Finish { operation: RESTORE });

    assert_eq!(finished, Ok(()));
}

fn train(trained: u64) -> Train {
    Train {
        topic: TOPIC,
        trained,
        sample: 2 * MIB,
    }
}

#[test]
fn a_staged_log_trains_and_keeps_its_dictionary_in_place() {
    let source = source(800);
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut serving = worker.serving(
        &KEYS,
        CEILING,
        &taipe_core::clock::SystemClock,
        &*METRICS,
        &NoopTopicMetrics,
    );
    let stored = serving
        .store(Store {
            operation: UNARCHIVING,
            opens: Some(section),
            entries: entries(&source),
            ends: false,
        })
        .unwrap();
    let trainable = stored.trainable.unwrap();

    let trained = Service::train(&mut serving, train(trainable.trained))
        .unwrap()
        .expect("trained");

    assert_eq!(trained.trained, trainable.bytes);
    let last = serving
        .store(Store {
            operation: UNARCHIVING,
            opens: None,
            entries: Vec::new(),
            ends: true,
        })
        .unwrap();
    assert_eq!(last.ended, Some(Ended::InPlace));
    assert_eq!(last.trainable.unwrap().trained, trainable.bytes);
    drop(worker);
    assert_eq!(
        LogWrite::trainable(logs.get(TOPIC).unwrap())
            .unwrap()
            .trained,
        trainable.bytes
    );
}

#[test]
fn a_restored_log_trains_and_a_training_of_no_stored_log_is_refused() {
    let source = source(800);
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config())
        .unwrap()
        .restoring();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    assert_eq!(
        Service::train(&mut serving, train(0)),
        Err(TrainError::Log(LogError::UnknownTopic))
    );
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    for stored in store_all(
        &mut serving,
        calls(RESTORE, section, &entries(&source), 400),
    ) {
        stored.unwrap();
    }

    let trained = Service::train(&mut serving, train(0)).unwrap();

    assert!(trained.is_some());
}

#[test]
fn a_training_outside_a_restore_or_an_unarchiving_of_its_topic_is_refused() {
    let mut other = MemoryRegistry::new();
    create(&mut other, TOPIC);
    create(&mut other, OTHER);
    other
        .apply(
            Change::ArchiveTopic {
                id: OTHER,
                end: End::start(OTHER),
            },
            Timestamp(1),
        )
        .unwrap();
    other
        .begin(Operation::Unarchiving {
            id: UNARCHIVING,
            topic: OTHER,
            end: End::start(OTHER),
        })
        .unwrap();
    for registry in [MemoryRegistry::new(), other] {
        let mut logs = MemoryLogs::default();
        logs.create(TOPIC);
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

        let trained = Service::train(
            &mut worker.serving(
                &KEYS,
                CEILING,
                &taipe_core::clock::SystemClock,
                &*METRICS,
                &NoopTopicMetrics,
            ),
            train(0),
        );

        assert_eq!(trained, Err(TrainError::Log(LogError::UnknownTopic)));
    }
}

/// Names each request of the ingest front's channel. The match is
/// exhaustive, so a variant added to [`ingest::Request`] fails to compile
/// here until it is named: no store, finish or training for the backup
/// server is one of them.
fn front_request(request: &ingest::Request) -> &'static str {
    match request {
        ingest::Request::Head(_) => "head",
        ingest::Request::Append(_) => "append",
        ingest::Request::Train(_) => "train",
        ingest::Request::Deny(_) => "deny",
        ingest::Request::Fence(_) => "fence",
    }
}

#[test]
fn the_fronts_requests_hold_no_store_finish_or_backup_training() {
    assert_eq!(front_request(&train(0).into()), "train");
    assert_ne!(
        <Ingest as taipe_ipc::Protocol>::NAME,
        <Backup as taipe_ipc::Protocol>::NAME
    );
}

/// Serves `serve` on a thread, and returns its outcome within [`WAIT`].
fn bounded<T: Send + 'static>(serve: impl FnOnce() -> T + Send + 'static) -> impl FnOnce() -> T {
    let (sent, outcome) = mpsc::channel();
    thread::spawn(move || sent.send(serve()).unwrap());
    move || outcome.recv_timeout(WAIT).expect("serving ends in time")
}

#[compio::test]
async fn a_restore_is_stored_and_finished_over_the_backup_channel() {
    let source = source(30);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = bounded(move || {
        let registry = restoring();
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut marker = marked();
        let mut worker = Worker::new(&mut logs, &mut reader, config())
            .unwrap()
            .restoring();
        let mut server = Server::new(&SystemClock);
        server
            .channel::<Backup>(&mut theirs, INCARNATION, Share::WHOLE, None, MAX_FRAME)
            .unwrap();
        let ended =
            server.serve(&mut worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock));
        drop(worker);
        (
            ended.map_err(|failed| failed.error.to_string()),
            marker.present,
            logs,
        )
    });
    let (client, driver) =
        Client::<Backup>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let pending: Vec<_> = [
        calls(RESTORE, section, &entries(&source), 4),
        calls(RESTORE, whole(OTHER), &[], 1),
    ]
    .concat()
    .into_iter()
    .map(|call| client.call(call))
    .collect();
    let trained = client.call(train(0));
    let finished = client.call(Finish { operation: RESTORE });
    let mut ends = Vec::new();
    for stored in pending {
        ends.push(stored.await.unwrap().unwrap().ended);
    }
    assert_eq!(trained.await.unwrap(), Err(TrainError::NotDue));
    assert_eq!(finished.await.unwrap(), Ok(()));

    drop(client);
    driver.await.unwrap().unwrap();
    let (ended, present, logs) = served();
    assert!(matches!(ended, Ok(Closed { .. })), "{ended:?}");
    assert_eq!(
        ends,
        [
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(Ended::Restored),
            Some(Ended::Restored)
        ]
    );
    assert!(!present);
    assert_eq!(entries(logs.get(TOPIC).unwrap()), entries(&source));
}

#[compio::test]
async fn a_serving_worker_stores_over_the_backup_channel_bound_beside_the_fronts() {
    let source = source(10);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let (front, mut fronts) = net::UnixStream::pair().unwrap();
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let archived = end(&source);
    let served = bounded(move || {
        let registry = unarchiving(archived);
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
        let (front_share, backup_share) = Share::split(0.5).unwrap();
        let mut server = Server::new(&SystemClock);
        server
            .channel::<Ingest>(&mut fronts, INCARNATION, front_share, None, MAX_FRAME)
            .unwrap();
        let backup = server
            .channel::<Backup>(&mut theirs, INCARNATION, backup_share, None, MAX_FRAME)
            .unwrap();
        let ended = server.serve(&mut worker.serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        ));
        drop(worker);
        (
            ended
                .map(|ended| ended.channel == backup)
                .map_err(|failed| failed.error.to_string()),
            logs,
        )
    });
    let (client, driver) =
        Client::<Backup>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let mut ended = None;
    for call in calls(UNARCHIVING, section, &entries(&source), 4) {
        ended = client.call(call).await.unwrap().unwrap().ended;
    }

    assert_eq!(ended, Some(Ended::InPlace));
    drop(client);
    driver.await.unwrap().unwrap();
    let (by_backup, logs) = served();
    assert_eq!(by_backup, Ok(true));
    assert_eq!(entries(logs.get(TOPIC).unwrap()), entries(&source));
    drop(front);
}

#[test]
fn a_backup_train_trains_the_unarchived_log_in_place_until_the_commit() {
    let source = source(800);
    let mut registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut serving = worker.serving(
        &KEYS,
        CEILING,
        &taipe_core::clock::SystemClock,
        &*METRICS,
        &NoopTopicMetrics,
    );
    let stored = store_all(
        &mut serving,
        calls(UNARCHIVING, section, &entries(&source), 800),
    );
    assert_eq!(stored[0].as_ref().unwrap().ended, Some(Ended::InPlace));

    assert!(Service::train(&mut serving, train(0)).unwrap().is_some());
    registry
        .apply(Change::UnarchiveTopic { id: TOPIC }, Timestamp(2))
        .unwrap();
    assert_eq!(
        Service::train(&mut serving, train(0)),
        Err(TrainError::Log(LogError::UnknownTopic))
    );
}

#[test]
fn a_failed_training_of_a_staged_log_holds_back_neither_its_next_staged_log_nor_the_log_in_place() {
    let source = source(800);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    for ends in [false, true] {
        let registry = unarchiving(end(&source));
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
        let mut serving = worker.serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        );
        let staged = Store {
            operation: UNARCHIVING,
            opens: Some(section),
            entries: entries(&source),
            ends: false,
        };
        serving.store(staged.clone()).unwrap();
        let tiny = Train {
            sample: 1,
            ..train(0)
        };
        assert!(matches!(
            Service::train(&mut serving, tiny),
            Err(TrainError::Refused(_))
        ));
        assert_eq!(
            Service::train(&mut serving, train(0)),
            Err(TrainError::NotDue)
        );

        let next = if ends {
            Store {
                opens: None,
                entries: Vec::new(),
                ends: true,
                ..staged
            }
        } else {
            staged
        };
        serving.store(next).unwrap();

        assert!(Service::train(&mut serving, train(0)).unwrap().is_some());
    }
}

#[test]
fn a_backup_train_refuses_a_log_no_store_of_its_operation_made() {
    let mut deleted = restoring();
    deleted
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    for (registry, restoring) in [
        (unarchiving(End::start(TOPIC)), false),
        (deleted, true),
        (restoring(), false),
    ] {
        let mut logs = MemoryLogs::default();
        push(logs.create(TOPIC), &stream(1, "a"), "h", &records(0, 800));
        let mut reader = registry.reader();
        let mut marker = marked();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();

        let trained = if restoring {
            worker = worker.restoring();
            Service::train(
                &mut worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock),
                train(0),
            )
        } else {
            Service::train(
                &mut worker.serving(
                    &KEYS,
                    CEILING,
                    &taipe_core::clock::SystemClock,
                    &*METRICS,
                    &NoopTopicMetrics,
                ),
                train(0),
            )
        };

        assert_eq!(trained, Err(TrainError::Log(LogError::UnknownTopic)));
        drop(worker);
        assert_eq!(
            LogWrite::trainable(logs.get(TOPIC).unwrap())
                .unwrap()
                .trained,
            0
        );
    }
}

#[test]
fn a_restoring_worker_syncs_at_its_ticks() {
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = bounded(move || {
        let registry = restoring();
        let mut logs = MemoryLogs::default();
        let mut reader = Counted {
            reader: registry.reader(),
            reads: counted,
        };
        let mut marker = marked();
        let often = Config {
            sync: Duration::from_millis(10),
            ..config()
        };
        let mut worker = Worker::new(&mut logs, &mut reader, often).unwrap();
        let mut server = Server::new(&SystemClock);
        server
            .channel::<Backup>(&mut theirs, INCARNATION, Share::WHOLE, None, MAX_FRAME)
            .unwrap();
        drop(
            server.serve(&mut worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock)),
        );
    });
    let deadline = SystemClock.now() + WAIT;
    while reads.load(Ordering::Relaxed) < 5 {
        assert!(SystemClock.now() < deadline, "the worker ticks in time");
        thread::sleep(Duration::from_millis(5));
    }
    drop(ours);
    served();
}

/// Reads `reader`, counting each read.
struct Counted {
    reader: MemoryRegistryReader,
    reads: Arc<AtomicUsize>,
}

impl RegistryRead for Counted {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.reader.refresh()
    }
}

#[test]
fn a_backup_train_trains_no_log_of_another_unarchiving_of_its_topic() {
    let source = source(800);
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    for ends in [false, true] {
        let mut registry = unarchiving(end(&source));
        let mut logs = MemoryLogs::default();
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
        let mut serving = worker.serving(
            &KEYS,
            CEILING,
            &taipe_core::clock::SystemClock,
            &*METRICS,
            &NoopTopicMetrics,
        );
        serving
            .store(Store {
                operation: UNARCHIVING,
                opens: Some(section),
                entries: entries(&source),
                ends,
            })
            .unwrap();
        registry.end_operation().unwrap();
        registry
            .begin(Operation::Unarchiving {
                id: ELSEWHERE,
                topic: TOPIC,
                end: end(&source),
            })
            .unwrap();

        let trained = Service::train(&mut serving, train(0));

        assert_eq!(trained, Err(TrainError::Log(LogError::UnknownTopic)));
    }
}

fn altered(mut entry: section::Entry) -> section::Entry {
    entry.kept = Kept::Whole(Bytes::from_static(b"altered\n"));
    entry
}

#[test]
fn a_call_with_an_entry_its_log_refuses_ends_its_section_and_a_new_opening_is_taken() {
    let source = source(20);
    let registry = unarchiving(end(&source));
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let all = entries(&source);
    let mut serving = worker.serving(
        &KEYS,
        CEILING,
        &taipe_core::clock::SystemClock,
        &*METRICS,
        &NoopTopicMetrics,
    );
    let mut cut = calls(UNARCHIVING, section, &all, 5).into_iter();
    serving.store(cut.next().unwrap()).unwrap();
    let mut broken = cut.next().unwrap();
    broken.entries[2] = altered(broken.entries[2].clone());

    let reason = refused(serving.store(broken));

    assert!(
        reason.contains("keeps a line other than its digest names"),
        "{reason}"
    );
    for call in cut {
        assert_eq!(
            refused(serving.store(call)),
            "the call continues no section"
        );
    }
    let stored = store_all(&mut serving, calls(UNARCHIVING, section, &all, 5));
    assert_eq!(
        stored.last().unwrap().as_ref().unwrap().ended,
        Some(Ended::InPlace)
    );
    drop(worker);
    assert_eq!(entries(logs.get(TOPIC).unwrap()), all);
}

#[test]
fn a_call_continuing_a_restore_section_whose_log_is_gone_is_refused() {
    let source = source(20);
    let mut registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut cut = calls(RESTORE, section, &entries(&source), 10);
    worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .store(cut.remove(0))
        .unwrap();
    registry
        .apply(Change::DeleteTopic { id: TOPIC }, Timestamp(1))
        .unwrap();
    assert_eq!(worker.sync(&()).removed, [TOPIC]);

    let stored = worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .store(cut.remove(0));

    assert_eq!(refused(stored), "the topic has no log");
}

/// Reads `reader`, unless `failing` is set.
struct Flaky {
    reader: MemoryRegistryReader,
    failing: Rc<Cell<bool>>,
}

impl RegistryRead for Flaky {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        if self.failing.get() {
            return Err(StorageError::new("unreadable"));
        }
        self.reader.refresh()
    }
}

#[test]
fn a_store_failed_mid_section_leaves_the_section_unended_and_the_restore_unfinished() {
    let source = source(20);
    let registry = restoring();
    let failing = Rc::new(Cell::new(false));
    let mut reader = Flaky {
        reader: registry.reader(),
        failing: Rc::clone(&failing),
    };
    let mut logs = MemoryLogs::default();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let mut serving = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    serving
        .store(calls(RESTORE, whole(OTHER), &[], 1).remove(0))
        .unwrap();
    let section = Section {
        topic: TOPIC,
        end: end(&source),
    };
    let mut cut = calls(RESTORE, section, &entries(&source), 5).into_iter();
    serving.store(cut.next().unwrap()).unwrap();
    failing.set(true);

    let failed = serving.store(cut.next().unwrap());

    assert!(matches!(failed, Err(BackupError::Storage(_))), "{failed:?}");
    failing.set(false);
    for call in cut {
        assert_eq!(
            refused(serving.store(call)),
            "the call continues no section"
        );
    }
    assert_eq!(
        serving.finish(Finish { operation: RESTORE }),
        Err(BackupError::Refused(format!(
            "topic {} has no section stored to its end",
            hex::encode(TOPIC.0)
        )))
    );
    assert!(marker.present);
}

#[test]
fn a_refused_store_without_a_section_omits_topic_and_formats_operation_as_hex() {
    let registry = restoring();
    let mut logs = MemoryLogs::default();
    let mut reader = registry.reader();
    let mut marker = marked();
    let mut worker = Worker::new(&mut logs, &mut reader, config()).unwrap();
    let log = Log::start();

    let stored = worker
        .serving_restore(&mut marker, &taipe_core::clock::SystemClock)
        .store(Store {
            operation: RESTORE,
            opens: None,
            entries: Vec::new(),
            ends: true,
        });

    assert_eq!(refused(stored), "the call continues no section");
    let logged = log.take();
    assert!(
        logged.contains(&format!("refused a store operation={RESTORE}")),
        "{logged}"
    );
    assert!(!logged.contains("topic="), "{logged}");
    assert!(!logged.contains("OperationId("), "{logged}");
}
