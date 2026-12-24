use std::collections::VecDeque;
use std::os::unix::net::UnixStream;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use taipe_backup::Convert;
use taipe_core::index::Timestamp;
use taipe_core::log::conformance::{push, section_of, stream};
use taipe_core::log::section::Section;
use taipe_core::log::{LogWrite, MemoryLog, MemoryLogs, StorageError, TopicId, Trainable};
use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
use taipe_core::search::MemoryReaders;
use taipe_ipc::{IncarnationId, PollClient};
use taipe_proto::backup::v1::{Record, record};
use taipe_roles::backup::{
    Answer, Backup, Batching, Channel, Connection, Finishing, InFlight, Next, RequestId, Storing,
};
use taipe_roles::ingest::backup::{Backup as Protocol, BackupError, Ended, Request, Store, Stored};
use taipe_roles::ingest::{BackupShare, Config, RestoreMarker, Train, TrainError, Worker};
use taipe_wire::admin::Reason;
use taipe_wire::backup::{BackupAnswer, BackupClient, BackupRequest, Event, Failure};

mod reported;

use reported::Log;

#[path = "backup_server/direct.rs"]
mod direct;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const OPERATION: OperationId = OperationId([8; 16]);
const TIMEOUT: Duration = Duration::from_secs(30);
const KIB: u64 = 1 << 10;

/// A channel that holds every call until the test answers it.
#[derive(Default)]
struct Fake {
    calls: Vec<Request>,
    answers: VecDeque<Answer>,
    answered: usize,
    /// How many calls to come the channel refuses, as closed.
    refusing: usize,
}

impl Fake {
    /// Answers the oldest call not yet answered with `answer`.
    fn answer(&mut self, answer: Answer) {
        assert!(self.answered < self.calls.len(), "no call to answer");
        self.answered += 1;
        self.answers.push_back(answer);
    }

    /// Answers the oldest call not yet answered as an honest worker would,
    /// with `trainable` bytes for a store.
    fn answer_next(&mut self, trainable: u64) {
        let answer = match &self.calls[self.answered] {
            Request::Store(store) => stored(trainable, store.ends.then_some(Ended::InPlace)),
            Request::Finish(_) => Answer::Finish(Ok(Ok(()))),
            Request::Train(_) => Answer::Train(Ok(Ok(None))),
        };
        self.answer(answer);
    }

    fn unanswered(&self) -> usize {
        self.calls.len() - self.answered
    }
}

impl Channel for Fake {
    fn call(&mut self, request: Request) -> Result<(), taipe_ipc::Error> {
        if self.refusing > 0 {
            self.refusing -= 1;
            return Err(taipe_ipc::Error::Closed);
        }
        self.calls.push(request);
        Ok(())
    }

    fn answer(&mut self, _: Instant) -> Option<Answer> {
        self.answers.pop_front()
    }
}

fn just_before(at: Instant) -> Instant {
    at.checked_sub(Duration::from_nanos(1)).unwrap()
}

fn stored(trainable: u64, ended: Option<Ended>) -> Answer {
    Answer::Store(Ok(Ok(Stored {
        trainable: Some(Trainable {
            bytes: trainable,
            trained: 0,
        }),
        ended,
    })))
}

/// Returns the records of a section of `topic` with `count` entries of
/// `len` bytes, its end last, and the section.
fn section(topic: TopicId, count: usize, len: usize) -> (Vec<Record>, Section) {
    let mut log = MemoryLog::new(topic);
    let lines: Vec<String> = (0..count)
        .map(|n| format!("{n:08} {}\n", "x".repeat(len.saturating_sub(10))))
        .collect();
    if !lines.is_empty() {
        push(&mut log, &stream(1, "a"), "h", &lines);
    }
    let section = Section {
        topic,
        end: LogWrite::end(&log).unwrap(),
    };
    let mut records: Vec<Record> = section_of(&log)
        .into_iter()
        .map(|entry| Record {
            body: Some(record::Body::Entry(entry.into_record())),
        })
        .collect();
    records.push(Record {
        body: Some(record::Body::SectionEnd(section.into_record())),
    });
    (records, section)
}

/// A store and what it runs against.
struct Run {
    in_flight: InFlight,
    channel: Fake,
    storing: Storing,
    records: VecDeque<Record>,
    batching: Batching,
}

impl Run {
    fn new(batching: Batching, records: Vec<Record>, section: Section, now: Instant) -> Self {
        let mut in_flight = InFlight::new(batching);
        let id = in_flight.request_id();
        let storing = Storing::new(
            id,
            OPERATION,
            section,
            Ok(()),
            batching.batch_bytes,
            TIMEOUT,
        );
        let _ = now;
        Self {
            in_flight,
            channel: Fake::default(),
            storing,
            records: records.into(),
            batching,
        }
    }

    /// Takes the answers that arrived and the records the store wants, as
    /// the connection does, at `now`, checking `in_flight_bytes` throughout.
    fn step(&mut self, now: Instant) {
        self.take(now);
        while self.storing.wants_record(&self.in_flight)
            && let Some(record) = self.records.pop_front()
        {
            self.storing.record(record, &mut self.in_flight, now);
            self.in_flight.send(&mut self.channel).unwrap();
            self.storing.notice(&self.in_flight, now);
            self.check_in_flight();
        }
        self.storing.notice(&self.in_flight, now);
    }

    fn take(&mut self, now: Instant) {
        for (id, answer) in self.in_flight.take(&mut self.channel, now) {
            assert_eq!(id, self.storing.id());
            self.storing
                .answered(direct::of_store(answer), &mut self.in_flight);
        }
        self.in_flight.send(&mut self.channel).unwrap();
        self.storing.notice(&self.in_flight, now);
        self.check_in_flight();
    }

    fn check_in_flight(&self) {
        let unanswered = self.in_flight.unanswered();
        assert_eq!(unanswered, self.channel.unanswered());
        assert!(
            self.in_flight.bytes() <= self.batching.in_flight_bytes || unanswered == 1,
            "{} bytes in {unanswered} calls",
            self.in_flight.bytes()
        );
        assert!(unanswered <= self.batching.max_calls());
    }

    fn outcome(&mut self, now: Instant) -> Option<Result<BackupAnswer, Failure>> {
        self.storing.outcome(&mut self.in_flight, now)
    }
}

fn stores(channel: &Fake) -> Vec<&Store> {
    channel
        .calls
        .iter()
        .filter_map(|call| match call {
            Request::Store(store) => Some(store),
            _ => None,
        })
        .collect()
}

#[test]
fn a_calls_length_is_its_frames_with_room_for_the_longest_id() {
    let (records, section) = section(TOPIC, 3, 100);
    let mut run = Run::new(Batching::default(), records, section, SystemClock.now());
    run.step(SystemClock.now());
    let store = stores(&run.channel)[0].clone();
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let mut client =
        PollClient::<Protocol>::new(ours, None, IncarnationId([0; 32]), 1 << 24).unwrap();
    let request = Request::Store(store.clone());
    let pending = client.call(store).unwrap();
    assert_eq!(
        InFlight::encoded_len(&request),
        pending.frame_len() as u64 + 9,
        "the first call's id takes one byte of the ten counted"
    );
}

#[test]
fn a_batch_ends_before_the_entry_that_would_take_its_call_past_batch_bytes() {
    let (records, section) = section(TOPIC, 40, 300);
    let batching = Batching {
        batch_bytes: 2 * KIB,
        in_flight_bytes: 1 << 30,
    };
    let now = SystemClock.now();
    let mut run = Run::new(batching, records, section, now);
    run.step(now);
    let calls = stores(&run.channel);
    assert!(calls.len() > 3, "{} calls", calls.len());
    assert!(calls[0].opens == Some(section) && calls[1..].iter().all(|call| call.opens.is_none()));
    assert!(calls.last().unwrap().ends && calls[..calls.len() - 1].iter().all(|call| !call.ends));
    for pair in calls.windows(2) {
        let len = InFlight::encoded_len(&Request::Store(pair[0].clone()));
        assert!(len <= batching.batch_bytes, "{len}");
        let mut longer = pair[0].clone();
        longer.entries.push(pair[1].entries[0].clone());
        let longer = InFlight::encoded_len(&Request::Store(longer));
        assert!(longer > batching.batch_bytes, "{longer} would have fit");
    }
    let entries: usize = calls.iter().map(|call| call.entries.len()).sum();
    assert_eq!(entries, 40);
}

#[test]
fn an_entry_that_alone_passes_batch_bytes_is_a_call_of_its_own() {
    let (records, section) = section(TOPIC, 3, 3000);
    let batching = Batching {
        batch_bytes: 2 * KIB,
        in_flight_bytes: 1 << 30,
    };
    let now = SystemClock.now();
    let mut run = Run::new(batching, records, section, now);
    run.step(now);
    let counts: Vec<usize> = stores(&run.channel)
        .iter()
        .map(|call| call.entries.len())
        .collect();
    assert_eq!(counts, [1, 1, 1]);
}

#[test]
fn calls_in_flight_never_pass_in_flight_bytes_and_two_wait_while_the_worker_is_slower() {
    let (records, section) = section(TOPIC, 200, 300);
    let batching = Batching {
        batch_bytes: 4 * KIB,
        in_flight_bytes: 16 * KIB,
    };
    let mut now = SystemClock.now();
    let mut run = Run::new(batching, records, section, now);
    let mut most = 0;
    loop {
        run.step(now);
        most = most.max(run.in_flight.unanswered());
        if let Some(answer) = run.outcome(now) {
            assert_eq!(answer, Ok(BackupAnswer::Stored));
            break;
        }
        now += Duration::from_millis(10);
        run.channel.answer_next(0);
    }
    assert!(most >= 2, "at most {most} calls waited");
    assert!(run.channel.calls.len() > 10);
}

#[test]
fn at_the_least_in_flight_bytes_two_calls_wait_while_each_fits_batch_bytes() {
    let (records, section) = section(TOPIC, 60, 300);
    let batching = Batching {
        batch_bytes: 4 * KIB,
        in_flight_bytes: 8 * KIB,
    };
    let now = SystemClock.now();
    let mut run = Run::new(batching, records, section, now);
    run.step(now);
    assert_eq!(run.in_flight.unanswered(), 2);
    assert!(
        run.storing.deadline().is_some(),
        "the third call waits for room"
    );
}

const NARROW: Batching = Batching {
    batch_bytes: 4 * KIB,
    in_flight_bytes: 8 * KIB,
};

/// How many entries each full call of [`NARROW`] holds of [`entry_len`] bytes.
const FIRST_CALL_ENTRIES: usize = 11;

/// Returns the length of a line whose section's first call of
/// [`FIRST_CALL_ENTRIES`] entries, its longest, comes within
/// [`FIRST_CALL_ENTRIES`] bytes of the `batch_bytes` of [`NARROW`], measured
/// from the encoded call of shorter lines. Every full call then holds as many
/// entries, and two of them leave less room in flight than a call of one.
fn entry_len() -> usize {
    let shorter = 200;
    let (records, section) = section(TOPIC, FIRST_CALL_ENTRIES, shorter);
    let unbounded = Batching {
        batch_bytes: 1 << 30,
        in_flight_bytes: 1 << 30,
    };
    let now = Instant::from_nanos(0);
    let mut run = Run::new(unbounded, records, section, now);
    run.step(now);
    let call = InFlight::encoded_len(&run.channel.calls[0]);
    let entries = u64::try_from(FIRST_CALL_ENTRIES).unwrap();
    shorter + usize::try_from((NARROW.batch_bytes - call) / entries).unwrap()
}

/// Returns how many entries of [`entry_len`] bytes a call of [`NARROW`]
/// holds.
fn per_call() -> usize {
    let (records, section) = section(TOPIC, 40, entry_len());
    let wide = Batching {
        in_flight_bytes: 1 << 30,
        ..NARROW
    };
    let now = SystemClock.now();
    let mut run = Run::new(wide, records, section, now);
    run.step(now);
    stores(&run.channel)[0].entries.len()
}

/// Returns a run of four full calls and a last of one entry, whose first two
/// fill `in_flight_bytes`, so that the third waits for room.
fn filled(now: Instant) -> Run {
    let (records, section) = section(TOPIC, 4 * per_call() + 1, entry_len());
    Run::new(NARROW, records, section, now)
}

#[test]
fn a_worker_that_answers_nothing_fails_a_store_waiting_for_room_30_s_after_the_wait_began() {
    let start = SystemClock.now();
    let mut run = filled(start);
    run.step(start);
    let held = start;
    assert_eq!(run.storing.deadline(), Some(held + TIMEOUT));
    let before = just_before(held + TIMEOUT);
    run.step(before);
    assert_eq!(run.outcome(before), None);
    assert!(!run.storing.wants_record(&run.in_flight));
    let at = held + TIMEOUT;
    assert_eq!(run.outcome(at), None, "answered after the section end");
    assert!(run.storing.wants_record(&run.in_flight), "drains");
    let sent = run.channel.calls.len();
    run.step(at);
    assert_eq!(run.channel.calls.len(), sent, "no call after the failure");
    assert_eq!(run.outcome(at), Some(Err(Failure::Unavailable)));
}

#[test]
fn a_worker_that_answers_nothing_fails_a_store_30_s_after_its_section_end() {
    let (records, section) = section(TOPIC, 3, 100);
    let start = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, start);
    let ended = start + Duration::from_secs(7);
    run.step(ended);
    assert_eq!(run.storing.deadline(), Some(ended + TIMEOUT));
    assert_eq!(run.outcome(just_before(ended + TIMEOUT)), None);
    assert_eq!(
        run.outcome(ended + TIMEOUT),
        Some(Err(Failure::Unavailable))
    );
}

#[test]
fn a_store_ending_from_records_sent_during_a_hold_is_bounded_from_the_holds_start() {
    for drained in [false, true] {
        let start = SystemClock.now();
        let mut run = filled(start);
        run.step(start);
        assert!(!run.storing.wants_record(&run.in_flight));
        let freed = start + Duration::from_secs(20);
        run.channel.answer_next(0);
        run.channel.answer_next(0);
        if drained {
            run.take(freed);
            run.storing.drained();
        }
        run.step(freed);
        assert!(
            !run.storing.wants_record(&run.in_flight),
            "the end is taken"
        );
        let bound = if drained { freed } else { start } + TIMEOUT;
        assert_eq!(run.storing.deadline(), Some(bound), "drained: {drained}");
    }
}

#[test]
fn a_hold_after_the_section_end_does_not_move_the_bound() {
    let start = SystemClock.now();
    let mut run = filled(start);
    run.step(start);
    assert!(run.storing.deadline().is_some(), "held");
    let freed = start + Duration::from_secs(29);
    run.channel.answer_next(0);
    run.channel.answer_next(0);
    run.step(freed);
    assert!(
        !run.storing.wants_record(&run.in_flight),
        "the end is taken"
    );
    assert!(run.in_flight.holds(run.storing.id()), "the last call waits");
    assert_eq!(run.storing.deadline(), Some(start + TIMEOUT));
}

#[test]
fn a_store_is_stored_only_once_the_training_it_made_due_ends() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    run.channel.answer(stored(300 * KIB, Some(Ended::InPlace)));
    run.take(now);
    assert!(
        matches!(
            &run.channel.calls[1],
            Request::Train(Train {
                topic: TOPIC,
                trained: 0,
                ..
            })
        ),
        "{:?}",
        run.channel.calls
    );
    assert!(run.in_flight.trains(TOPIC));
    assert_eq!(run.outcome(now), None);
    let later = just_before(now + TIMEOUT);
    assert_eq!(run.outcome(later), None);
    run.channel.answer(Answer::Train(Ok(Ok(None))));
    run.take(later);
    assert_eq!(run.outcome(later), Some(Ok(BackupAnswer::Stored)));
}

#[test]
fn a_store_waiting_only_on_a_training_never_answered_fails_30_s_after_its_section_end() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    run.channel.answer(stored(300 * KIB, Some(Ended::InPlace)));
    run.take(now);
    assert_eq!(run.outcome(just_before(now + TIMEOUT)), None);
    assert_eq!(run.outcome(now + TIMEOUT), Some(Err(Failure::Unavailable)));
}

#[test]
fn a_store_below_the_training_threshold_asks_for_none() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    run.channel.answer(stored(255 * KIB, Some(Ended::Restored)));
    run.take(now);
    assert_eq!(run.outcome(now), Some(Ok(BackupAnswer::Stored)));
    assert_eq!(run.channel.calls.len(), 1);
}

#[test]
fn a_store_answers_with_its_first_failure() {
    let refused = Answer::Store(Ok(Err(BackupError::Refused("first".into()))));
    let then = || {
        Answer::Store(Ok(Err(BackupError::Refused(
            "the call continues no section".into(),
        ))))
    };
    let cases = [
        (refused, Failure::Refused("first".into())),
        (
            Answer::Store(Ok(Err(BackupError::Storage("disk".into())))),
            Failure::Unavailable,
        ),
        (
            Answer::Store(Err(taipe_ipc::Error::Closed)),
            Failure::Unavailable,
        ),
    ];
    for (first, failure) in cases {
        let now = SystemClock.now();
        let mut run = filled(now);
        run.step(now);
        let sent = run.channel.calls.len();
        assert!(sent >= 2 && run.in_flight.holds(run.storing.id()));
        run.channel.answer(first);
        run.channel.answer(then());
        run.step(now);
        assert_eq!(run.channel.calls.len(), sent, "nothing more is sent");
        assert!(!stores(&run.channel).iter().any(|call| call.ends));
        assert_eq!(run.outcome(now), Some(Err(failure)));
    }
}

#[test]
fn a_last_call_answered_without_an_end_fails_the_store() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    run.channel.answer(stored(0, None));
    run.take(now);
    assert_eq!(run.outcome(now), Some(Err(Failure::Unavailable)));
}

#[test]
fn a_store_refused_before_its_records_takes_them_and_answers_its_refusal() {
    let (records, section) = section(TOPIC, 3, 100);
    let mut in_flight = InFlight::new(Batching::default());
    let id = in_flight.request_id();
    let refused = Err(Failure::NoSuchOperation);
    let mut storing = Storing::new(id, OPERATION, section, refused, 1 << 20, TIMEOUT);
    let now = SystemClock.now();
    for record in records {
        assert_eq!(storing.outcome(&mut in_flight, now), None);
        assert!(storing.wants_record(&in_flight));
        storing.record(record, &mut in_flight, now);
    }
    assert!(!storing.wants_record(&in_flight));
    assert_eq!(
        storing.outcome(&mut in_flight, now),
        Some(Err(Failure::NoSuchOperation))
    );
    assert_eq!(in_flight.unanswered(), 0);
}

#[test]
fn records_no_log_would_store_fail_the_store_as_invalid() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut swapped = records.clone();
    swapped.swap(0, 1);
    let mut wrong_end = records.clone();
    let (_, other) = self::section(TOPIC, 2, 100);
    *wrong_end.last_mut().unwrap() = Record {
        body: Some(record::Body::SectionEnd(other.into_record())),
    };
    for records in [swapped, wrong_end] {
        let mut run = Run::new(Batching::default(), records, section, now);
        run.step(now);
        assert!(matches!(run.outcome(now), Some(Err(Failure::Invalid(_)))));
        assert!(!stores(&run.channel).iter().any(|call| call.ends));
    }
}

/// Returns an `InFlight` of [`NARROW`] holding a one-entry store of `OTHER`,
/// and a store of `TOPIC`, of `count` entries of `len` bytes, with the
/// records it has yet to take.
fn other_then_topic(
    now: Instant,
    count: usize,
    len: usize,
) -> (InFlight, Fake, Storing, std::vec::IntoIter<Record>) {
    let mut in_flight = InFlight::new(NARROW);
    let mut channel = Fake::default();
    let (records, other) = section(OTHER, 1, 100);
    let id = in_flight.request_id();
    let mut first = Storing::new(id, OPERATION, other, Ok(()), NARROW.batch_bytes, TIMEOUT);
    for record in records {
        first.record(record, &mut in_flight, now);
    }
    in_flight.send(&mut channel).unwrap();
    let (records, section) = section(TOPIC, count, len);
    let id = in_flight.request_id();
    let storing = Storing::new(id, OPERATION, section, Ok(()), NARROW.batch_bytes, TIMEOUT);
    (in_flight, channel, storing, records.into_iter())
}

#[test]
fn a_training_ready_after_a_held_batch_waits_behind_it() {
    let now = SystemClock.now();
    let (mut in_flight, mut channel, mut storing, mut records) = other_then_topic(now, 4, 5000);
    while !in_flight.holds(storing.id()) {
        storing.record(records.next().unwrap(), &mut in_flight, now);
        in_flight.send(&mut channel).unwrap();
    }
    let held = channel.calls.len();
    channel.answer(stored(300 * KIB, Some(Ended::InPlace)));
    in_flight.take(&mut channel, now);
    in_flight.send(&mut channel).unwrap();
    assert_eq!(channel.calls.len(), held, "the training does not overtake");
    assert!(in_flight.trains_unsent(OTHER));
    channel.answer_next(0);
    in_flight.take(&mut channel, now);
    in_flight.send(&mut channel).unwrap();
    assert!(matches!(channel.calls[held], Request::Store(_)));
    assert!(matches!(
        channel.calls[held + 1],
        Request::Train(Train { topic: OTHER, .. })
    ));
}

#[test]
fn a_training_ready_before_a_batch_goes_first() {
    let now = SystemClock.now();
    let (mut in_flight, mut channel, mut storing, mut records) =
        other_then_topic(now, 4 * per_call() + 1, entry_len());
    let sent = channel.calls.len();
    channel.answer(stored(300 * KIB, Some(Ended::InPlace)));
    in_flight.take(&mut channel, now);
    while channel.calls.len() < sent + 2 {
        storing.record(records.next().unwrap(), &mut in_flight, now);
        in_flight.send(&mut channel).unwrap();
    }
    assert!(matches!(
        channel.calls[sent],
        Request::Train(Train { topic: OTHER, .. })
    ));
    assert!(matches!(channel.calls[sent + 1], Request::Store(_)));
}

#[test]
fn a_topic_that_failed_training_trains_again_at_the_first_threshold_once_a_section_opens() {
    let now = SystemClock.now();
    let mut in_flight = InFlight::new(Batching::default());
    let mut channel = Fake::default();
    let (records, section) = section(TOPIC, 3, 100);
    let store = |in_flight: &mut InFlight, channel: &mut Fake, trainable: u64| {
        let id = in_flight.request_id();
        let mut storing = Storing::new(id, OPERATION, section, Ok(()), 1 << 20, TIMEOUT);
        for record in records.clone() {
            storing.record(record, in_flight, now);
        }
        in_flight.send(channel).unwrap();
        channel.answer(stored(trainable, None));
        in_flight.take(channel, now);
        in_flight.send(channel).unwrap();
    };
    store(&mut in_flight, &mut channel, 300 * KIB);
    assert!(matches!(channel.calls.last(), Some(Request::Train(_))));
    channel.answer(Answer::Train(Ok(Err(TrainError::Refused(
        "too alike".into(),
    )))));
    in_flight.take(&mut channel, now);
    in_flight.send(&mut channel).unwrap();
    assert!(!in_flight.trains(TOPIC));
    store(&mut in_flight, &mut channel, 300 * KIB);
    assert!(
        matches!(channel.calls.last(), Some(Request::Train(_))),
        "the failure was forgotten when the section opened"
    );
}

#[test]
fn unread_answers_never_pass_the_most_calls_with_small_sections_trainings_and_orphans() {
    let batching = Batching {
        batch_bytes: 4 * KIB,
        in_flight_bytes: 16 * KIB,
    };
    let mut in_flight = InFlight::new(batching);
    let mut channel = Fake::default();
    let mut now = SystemClock.now();
    for round in 0..40 {
        let topic = TopicId([u8::try_from(round % 7).unwrap() + 1; 16]);
        let (records, section) = section(topic, 2, 100);
        let id = in_flight.request_id();
        let mut storing = Storing::new(
            id,
            OPERATION,
            section,
            Ok(()),
            batching.batch_bytes,
            TIMEOUT,
        );
        for record in records {
            if !storing.wants_record(&in_flight) {
                break;
            }
            storing.record(record, &mut in_flight, now);
            in_flight.send(&mut channel).unwrap();
        }
        if round < 10 && channel.unanswered() > 0 {
            channel.answer_next(300 * KIB);
        }
        for (_, answer) in in_flight.take(&mut channel, now) {
            storing.answered(direct::of_store(answer), &mut in_flight);
        }
        now += TIMEOUT;
        let _ = storing.outcome(&mut in_flight, now);
        storing.abandon(&mut in_flight);
        assert!(channel.unanswered() <= batching.max_calls());
        assert_eq!(channel.unanswered(), in_flight.unanswered());
    }
    assert_eq!(channel.unanswered(), batching.max_calls());
    assert!(
        channel
            .calls
            .iter()
            .any(|call| matches!(call, Request::Train(_)))
    );
}

#[test]
fn a_finish_is_answered_from_the_workers_answer_or_fails_30_s_after_it_was_asked() {
    let now = SystemClock.now();
    let answers = [
        (Answer::Finish(Ok(Ok(()))), Ok(BackupAnswer::Finished)),
        (
            Answer::Finish(Ok(Err(BackupError::Refused("no".into())))),
            Err(Failure::Refused("no".into())),
        ),
        (
            Answer::Finish(Ok(Err(BackupError::Storage("disk".into())))),
            Err(Failure::Unavailable),
        ),
        (
            Answer::Finish(Err(taipe_ipc::Error::Closed)),
            Err(Failure::Unavailable),
        ),
    ];
    for (answer, expected) in answers {
        let mut in_flight = InFlight::new(Batching::default());
        let mut channel = Fake::default();
        let id = in_flight.request_id();
        let mut finishing = Finishing::new(id, OPERATION, &mut in_flight, now, TIMEOUT);
        in_flight.send(&mut channel).unwrap();
        assert_eq!(finishing.outcome(&mut in_flight, now), None);
        channel.answer(answer);
        for (_, answer) in in_flight.take(&mut channel, now) {
            finishing.answered(direct::of_finish(answer));
        }
        assert_eq!(finishing.outcome(&mut in_flight, now), Some(expected));
    }
    let mut in_flight = InFlight::new(Batching::default());
    let id = in_flight.request_id();
    let mut finishing = Finishing::new(id, OPERATION, &mut in_flight, now, TIMEOUT);
    in_flight.send(&mut Fake::default()).unwrap();
    assert_eq!(finishing.deadline(), now + TIMEOUT);
    assert_eq!(
        finishing.outcome(&mut in_flight, just_before(now + TIMEOUT)),
        None
    );
    assert_eq!(
        finishing.outcome(&mut in_flight, now + TIMEOUT),
        Some(Err(Failure::Unavailable))
    );
}

#[test]
fn a_training_readied_after_the_hang_up_ends_unsent_and_fails_its_store() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    run.in_flight.hang_up();
    run.channel.answer(stored(300 * KIB, Some(Ended::Restored)));
    run.take(now);
    assert_eq!(run.channel.calls.len(), 1);
    assert!(!run.in_flight.trains(TOPIC));
    assert_eq!(run.outcome(now), Some(Err(Failure::Unavailable)));
}

#[test]
fn request_ids_differ() {
    let mut in_flight = InFlight::new(Batching::default());
    let first: RequestId = in_flight.request_id();
    assert_ne!(first, in_flight.request_id());
}

#[test]
fn the_most_calls_are_in_flight_bytes_over_batch_bytes_rounded_down_plus_one() {
    let batching = |batch_bytes, in_flight_bytes| Batching {
        batch_bytes,
        in_flight_bytes,
    };
    assert_eq!(Batching::default().max_calls(), 5);
    assert_eq!(batching(3, 10).max_calls(), 4);
    assert_eq!(batching(5, 10).max_calls(), 3);
}

#[test]
fn the_longest_call_is_a_full_batch_or_one_entry_with_the_envelope() {
    let batching = Batching {
        batch_bytes: 1000,
        in_flight_bytes: 2000,
    };
    assert_eq!(batching.longest_call(10), 1000);
    let long = batching.longest_call(5000);
    assert!(long > 5000 && long < 5000 + 100, "{long}");
}

/// A connection served over the registry of an unarchiving of `TOPIC` at
/// the end of [`section`]`(TOPIC, count, len)`, with the admin CLI's end.
struct Served {
    connection: Connection,
    client: BackupClient,
    in_flight: InFlight,
    channel: Fake,
    registry: MemoryRegistry,
    readers: MemoryReaders,
    records: Vec<Record>,
    section: Section,
    stop: Option<Instant>,
    /// When the connection was last stepped.
    last: Instant,
}

impl Served {
    fn new(batching: Batching, count: usize, len: usize, now: Instant) -> Self {
        let (records, section) = section(TOPIC, count, len);
        let mut registry = MemoryRegistry::new();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        let archived = Change::ArchiveTopic {
            id: TOPIC,
            end: section.end,
        };
        registry.apply(archived, Timestamp(1)).unwrap();
        registry
            .begin(Operation::Unarchiving {
                id: OPERATION,
                topic: TOPIC,
                end: section.end,
            })
            .unwrap();
        Self {
            connection: Connection::new(1 << 20, batching.batch_bytes, TIMEOUT, now),
            client: BackupClient::new(1 << 20),
            in_flight: InFlight::new(batching),
            channel: Fake::default(),
            registry,
            readers: MemoryReaders::default(),
            records,
            section,
            stop: None,
            last: now,
        }
    }

    /// Sends a store of the section, with its first `records` records.
    fn send_store(&mut self, records: usize) {
        let section = self.section;
        self.client
            .send(OPERATION, BackupRequest::StoreSection { section })
            .unwrap();
        self.send_records(0..records);
    }

    fn send_records(&mut self, range: std::ops::Range<usize>) {
        for record in &self.records[range] {
            self.client.send_record(record).unwrap();
        }
        self.flush();
    }

    fn flush(&mut self) {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        self.connection.push(&out);
    }

    /// Steps the connection at `now`, after taking the answers that arrived
    /// and before handing over what has room, as the driver does.
    fn step(&mut self, now: Instant) -> Next {
        self.last = now;
        for (id, answer) in self.in_flight.take(&mut self.channel, now) {
            self.connection.answered(id, answer, &mut self.in_flight);
        }
        self.in_flight.send(&mut self.channel).unwrap();
        let mut reader = self.registry.reader();
        let mut role = Backup::new(&mut self.readers, &mut reader);
        let next = self
            .connection
            .step(&mut role, &mut self.in_flight, &mut self.channel, now)
            .unwrap();
        self.in_flight.send(&mut self.channel).unwrap();
        next
    }

    fn stop(&mut self, now: Instant) {
        let until = now + Duration::from_secs(5);
        self.stop = Some(until);
        self.connection.stop(&mut self.in_flight, until);
        self.in_flight.hang_up();
    }

    /// Returns what the admin CLI has received.
    fn events(&mut self) -> Vec<Event> {
        loop {
            let out = self.connection.output().to_vec();
            if out.is_empty() {
                break;
            }
            self.client.push(&out);
            self.connection.wrote(out.len(), self.last);
        }
        let mut events = Vec::new();
        while let Some(event) = self.client.next_event().unwrap() {
            events.push(event);
        }
        events
    }
}

fn answered(events: &[Event]) -> Vec<Result<BackupAnswer, Failure>> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Answer { answer, .. } => Some(answer.clone()),
            _ => None,
        })
        .collect()
}

fn ended(events: &[Event]) -> Option<Reason> {
    events.iter().find_map(|event| match event {
        Event::End(reason) => Some(*reason),
        _ => None,
    })
}

#[test]
fn a_store_over_a_connection_is_answered_once_the_worker_stored_it() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let records = served.records.len();
    served.send_store(records);
    assert!(matches!(served.step(now), Next::Wait { cli: false, .. }));
    assert_eq!(served.events(), []);
    served.channel.answer_next(0);
    assert!(matches!(served.step(now), Next::Wait { cli: false, .. }));
    assert_eq!(answered(&served.events()), [Ok(BackupAnswer::Stored)]);
    assert!(matches!(served.step(now), Next::Wait { cli: true, .. }));
}

#[test]
fn a_stop_while_a_store_ends_relays_an_answer_that_comes_within_the_hang_up() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    served.stop(now);
    let Next::Wait { deadline, .. } = served.step(now) else {
        panic!("ended before the answer");
    };
    assert_eq!(deadline, served.stop);
    served.channel.answer_next(0);
    let events = served.ended_after_writing(now + Duration::from_secs(4));
    assert_eq!(answered(&events), [Ok(BackupAnswer::Stored)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_stop_while_a_store_ends_answers_it_unavailable_at_the_hang_ups_end() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    served.stop(now);
    let until = served.stop.unwrap();
    assert!(matches!(served.step(just_before(until)), Next::Wait { .. }));
    assert!(matches!(served.step(until), Next::Ended));
    let events = served.events();
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_stop_while_a_store_takes_or_waits_for_room_answers_it_unavailable_at_once() {
    for waiting in [false, true] {
        let now = SystemClock.now();
        let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
        let records = if waiting { served.records.len() } else { 2 };
        served.send_store(records);
        served.step(now);
        let events = served.stopped_at_once(now);
        assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
        assert_eq!(ended(&events), Some(Reason::Shutdown));
    }
}

#[test]
fn a_connection_idle_between_requests_or_within_a_store_ends_30_s_after_it_was_last_heard() {
    let now = SystemClock.now();
    let mut idle = Served::new(Batching::default(), 3, 100, now);
    assert!(matches!(
        idle.step(just_before(now + TIMEOUT)),
        Next::Wait { cli: true, .. }
    ));
    assert!(matches!(idle.step(now + TIMEOUT), Next::Ended));
    assert_eq!(ended(&idle.events()), Some(Reason::Idle));

    let mut storing = Served::new(Batching::default(), 3, 100, now);
    storing.send_store(1);
    let heard = now + Duration::from_secs(10);
    storing.step(heard);
    assert!(matches!(
        storing.step(just_before(heard + TIMEOUT)),
        Next::Wait { cli: true, .. }
    ));
    storing.step(heard + TIMEOUT);
    let events = storing.events();
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Idle));
}

#[test]
fn a_wait_for_room_does_not_count_as_the_admin_cli_idling() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    served.send_store(3 * per_call() + 1);
    assert!(matches!(served.step(now), Next::Wait { cli: false, .. }));
    let freed = now + Duration::from_secs(25);
    served.channel.answer_next(0);
    let Next::Wait {
        cli: true,
        deadline,
    } = served.step(freed)
    else {
        panic!("takes records again");
    };
    assert_eq!(deadline, Some(freed + TIMEOUT));
}

#[test]
fn an_answer_to_an_ended_requests_call_reaches_no_later_request() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    assert_eq!(served.in_flight.unanswered(), 2);
    served
        .channel
        .answer(Answer::Store(Ok(Err(BackupError::Refused("no".into())))));
    served.step(now);
    assert_eq!(
        answered(&served.events()),
        [Err(Failure::Refused("no".into()))]
    );
    served.send_store(records);
    served.step(now);
    let sent = served.channel.calls.len();
    served.channel.answer(stored(0, Some(Ended::InPlace)));
    served.step(now);
    assert_eq!(
        served.events(),
        [],
        "the orphan's answer is not the store's"
    );
    while served.channel.unanswered() > 0 {
        assert_eq!(served.events(), []);
        served.channel.answer_next(0);
        served.step(now);
    }
    assert!(served.channel.calls.len() > sent);
    assert_eq!(answered(&served.events()), [Ok(BackupAnswer::Stored)]);
}

#[test]
fn a_finish_asked_before_a_stop_is_relayed_once_the_worker_answers() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.registry.end_operation().unwrap();
    served
        .registry
        .begin(Operation::Restore { id: OPERATION })
        .unwrap();
    served
        .client
        .send(OPERATION, BackupRequest::FinishRestore)
        .unwrap();
    served.flush();
    served.step(now);
    assert!(matches!(served.channel.calls[..], [Request::Finish(_)]));
    served.stop(now);
    served.channel.answer_next(0);
    let events = served.ended_after_writing(now);
    assert_eq!(answered(&events), [Ok(BackupAnswer::Finished)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_connection_cut_short_in_a_store_ends_and_drops_its_waiting_calls() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    served.send_store(per_call() * 3 + 1);
    served.step(now);
    assert_eq!(served.in_flight.unanswered(), 2);
    assert!(served.connection.eof().is_err());
    assert!(matches!(served.step(now), Next::Ended));
    served.channel.answer_next(0);
    served.channel.answer_next(0);
    for (_, answer) in served.in_flight.take(&mut served.channel, now) {
        drop(answer);
    }
    served.in_flight.send(&mut served.channel).unwrap();
    assert_eq!(served.channel.calls.len(), 2, "the waiting call is dropped");
}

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

fn worker_config() -> Config {
    Config {
        rules: Some(Vec::new()),
        rules_file: None,
        sync: Duration::from_secs(1),
        backup_share: BackupShare::default(),
    }
}

/// Stores `records` of `section` for the restore through `channel`, as
/// the connection does, and returns the answer.
fn restore_section(
    channel: &mut dyn Channel,
    records: Vec<Record>,
    section: Section,
    now: Instant,
) -> Option<Result<BackupAnswer, Failure>> {
    let mut in_flight = InFlight::new(Batching::default());
    let id = in_flight.request_id();
    let mut storing = Storing::new(id, OPERATION, section, Ok(()), 1 << 20, TIMEOUT);
    for record in records {
        storing.record(record, &mut in_flight, now);
        in_flight.send(channel).unwrap();
        for (_, answer) in in_flight.take(channel, now) {
            storing.answered(direct::of_store(answer), &mut in_flight);
        }
    }
    storing.outcome(&mut in_flight, now)
}

/// Finishes the restore through `channel` and returns the answer.
fn finish_restore(
    channel: &mut dyn Channel,
    now: Instant,
) -> Option<Result<BackupAnswer, Failure>> {
    let mut in_flight = InFlight::new(Batching::default());
    let id = in_flight.request_id();
    let mut finishing = Finishing::new(id, OPERATION, &mut in_flight, now, TIMEOUT);
    in_flight.send(channel).unwrap();
    for (_, answer) in in_flight.take(channel, now) {
        finishing.answered(direct::of_finish(answer));
    }
    finishing.outcome(&mut in_flight, now)
}

#[test]
fn a_worker_restarted_during_a_restore_refuses_to_finish_it() {
    let (records, section) = section(TOPIC, 3, 100);
    let mut registry = MemoryRegistry::new();
    let created = Change::CreateTopic {
        id: TOPIC,
        name: "topic".into(),
    };
    registry.apply(created, Timestamp(0)).unwrap();
    registry
        .begin(Operation::Restore { id: OPERATION })
        .unwrap();
    registry.end_replay().unwrap();
    let mut logs = MemoryLogs::default();
    let mut marker = Marker(true);
    let now = SystemClock.now();
    {
        let mut reader = registry.reader();
        let mut worker = Worker::new(&mut logs, &mut reader, worker_config())
            .unwrap()
            .restoring();
        let mut service = worker.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
        let mut channel = direct::Direct::new(&mut service);
        assert_eq!(
            restore_section(&mut channel, records, section, now),
            Some(Ok(BackupAnswer::Stored))
        );
    }
    let mut reader = registry.reader();
    let mut restarted = Worker::new(&mut logs, &mut reader, worker_config())
        .unwrap()
        .restoring();
    let mut service = restarted.serving_restore(&mut marker, &taipe_core::clock::SystemClock);
    let mut channel = direct::Direct::new(&mut service);
    let finished = finish_restore(&mut channel, now);
    assert!(
        matches!(&finished, Some(Err(Failure::Refused(reason))) if reason.contains("no section stored to its end")),
        "{finished:?}"
    );
    assert!(marker.0, "the marker stays");
}

impl Served {
    /// Puts the registry in a restore of `OPERATION`, as a finish needs.
    fn restoring(&mut self) {
        self.registry.end_operation().unwrap();
        self.registry
            .begin(Operation::Restore { id: OPERATION })
            .unwrap();
    }

    fn send_finish(&mut self) {
        self.client
            .send(OPERATION, BackupRequest::FinishRestore)
            .unwrap();
        self.flush();
    }

    /// Hands over, outside the connection, a store of a section of `OTHER`
    /// with `count` entries of `len` bytes, and returns it.
    fn other_store(&mut self, count: usize, len: usize, now: Instant) -> Storing {
        let (records, section) = section(OTHER, count, len);
        let id = self.in_flight.request_id();
        let batch_bytes = NARROW.batch_bytes;
        let mut storing = Storing::new(id, OPERATION, section, Ok(()), batch_bytes, TIMEOUT);
        for record in records {
            if !storing.wants_record(&self.in_flight) {
                break;
            }
            storing.record(record, &mut self.in_flight, now);
            self.in_flight.send(&mut self.channel).unwrap();
        }
        storing
    }

    /// Stops the connection at `now` and returns what the admin CLI got,
    /// once the connection answered at once and ended.
    fn stopped_at_once(&mut self, now: Instant) -> Vec<Event> {
        self.stop(now);
        self.ended_after_writing(now)
    }

    /// Steps the connection at `now`, which has output to write and then
    /// ends, and returns what the admin CLI got.
    fn ended_after_writing(&mut self, now: Instant) -> Vec<Event> {
        assert!(
            matches!(self.step(now), Next::Wait { cli: false, .. }),
            "writes"
        );
        let events = self.events();
        assert!(matches!(self.step(now), Next::Ended), "then ends");
        events
    }
}

#[test]
fn a_hold_that_fails_at_its_bound_drains_the_section_and_answers_unavailable() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    served.send_store(3 * per_call() + 1);
    assert!(matches!(served.step(now), Next::Wait { cli: false, .. }));
    let failed = now + TIMEOUT;
    let Next::Wait {
        cli: true,
        deadline,
    } = served.step(failed)
    else {
        panic!("drains");
    };
    assert_eq!(
        deadline,
        Some(failed + TIMEOUT),
        "the admin CLI's wait starts afresh"
    );
    assert_eq!(served.events(), []);
    let records = served.records.len();
    served.send_records(3 * per_call() + 1..records);
    served.step(failed + Duration::from_secs(1));
    let events = served.events();
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), None, "the connection serves on");
}

#[test]
fn each_wait_for_room_in_a_row_gets_its_own_bound() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 6, 3000, now);
    let records = served.records.len();
    served.send_store(records);
    let Next::Wait { deadline, .. } = served.step(now) else {
        panic!("waits");
    };
    assert_eq!(deadline, Some(now + TIMEOUT));
    let freed = now + Duration::from_secs(20);
    served.channel.answer_next(0);
    let Next::Wait { deadline, .. } = served.step(freed) else {
        panic!("waits again");
    };
    assert_eq!(deadline, Some(freed + TIMEOUT));
}

#[test]
fn a_stop_after_the_section_end_with_the_last_call_waiting_for_room_answers_at_once() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    served.channel.answer_next(0);
    served.channel.answer_next(0);
    served.step(now);
    let events = served.stopped_at_once(now);
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_stop_while_a_store_waits_on_a_training_not_yet_sent_answers_at_once() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let _other = served.other_store(1, 100, now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    served
        .channel
        .answer(stored(300 * KIB, Some(Ended::InPlace)));
    served
        .channel
        .answer(stored(300 * KIB, Some(Ended::InPlace)));
    served.step(now);
    assert!(
        matches!(
            served.channel.calls.last(),
            Some(Request::Train(Train { topic: OTHER, .. }))
        ),
        "the other topic trains first"
    );
    assert!(served.in_flight.trains_unsent(TOPIC));
    let events = served.stopped_at_once(now);
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
}

#[test]
fn a_stop_after_a_store_failed_past_its_section_end_answers_its_failure() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let records = served.records.len();
    served.send_store(records);
    served.step(now);
    served
        .channel
        .answer(Answer::Store(Ok(Err(BackupError::Refused("no".into())))));
    for (id, answer) in served.in_flight.take(&mut served.channel, now) {
        served
            .connection
            .answered(id, answer, &mut served.in_flight);
    }
    let events = served.stopped_at_once(now);
    assert_eq!(answered(&events), [Err(Failure::Refused("no".into()))]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_stop_while_a_finish_waits_for_room_answers_it_at_once() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 3, 100, now);
    served.restoring();
    let _other = served.other_store(3 * per_call() + 1, entry_len(), now);
    served.send_finish();
    served.step(now);
    assert!(
        !served
            .channel
            .calls
            .iter()
            .any(|call| matches!(call, Request::Finish(_))),
        "the finish waits for room"
    );
    let events = served.stopped_at_once(now);
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_stop_while_a_finish_is_unanswered_answers_it_unavailable_at_the_hang_ups_end() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.restoring();
    served.send_finish();
    served.step(now);
    served.stop(now);
    let until = served.stop.unwrap();
    assert!(matches!(served.step(just_before(until)), Next::Wait { .. }));
    assert_eq!(served.events(), [], "not answered before the hang-up's end");
    assert!(matches!(served.step(until), Next::Ended));
    let events = served.events();
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

/// Returns an `InFlight` and a channel on which a store of `TOPIC` and one
/// of `OTHER` were answered, both making their topic due to train:
/// `TOPIC`'s training is ready to be handed over and `OTHER`'s waits.
fn both_due(now: Instant) -> (InFlight, Fake) {
    let mut in_flight = InFlight::new(Batching::default());
    let mut channel = Fake::default();
    for topic in [TOPIC, OTHER] {
        let (records, section) = section(topic, 1, 100);
        let id = in_flight.request_id();
        let mut storing = Storing::new(id, OPERATION, section, Ok(()), 1 << 20, TIMEOUT);
        for record in records {
            storing.record(record, &mut in_flight, now);
        }
    }
    in_flight.send(&mut channel).unwrap();
    channel.answer(stored(300 * KIB, None));
    channel.answer(stored(300 * KIB, None));
    in_flight.take(&mut channel, now);
    assert!(in_flight.trains(TOPIC) && in_flight.trains(OTHER));
    (in_flight, channel)
}

fn trains_sent(channel: &Fake) -> Vec<TopicId> {
    channel
        .calls
        .iter()
        .filter_map(|call| match call {
            Request::Train(train) => Some(train.topic),
            _ => None,
        })
        .collect()
}

#[test]
fn a_training_the_channel_refuses_ends_unsent_and_the_next_topics_is_sent() {
    let now = SystemClock.now();
    let (mut in_flight, mut channel) = both_due(now);
    channel.refusing = 1;
    in_flight.send(&mut channel).unwrap();
    assert!(!in_flight.trains(TOPIC) && in_flight.lost_training(TOPIC));
    assert_eq!(trains_sent(&channel), [OTHER]);
}

#[test]
fn a_training_answered_with_a_channel_error_ends_and_the_next_topics_is_sent() {
    let now = SystemClock.now();
    let (mut in_flight, mut channel) = both_due(now);
    in_flight.send(&mut channel).unwrap();
    assert_eq!(trains_sent(&channel), [TOPIC]);
    channel.answer(Answer::Train(Err(taipe_ipc::Error::Closed)));
    in_flight.take(&mut channel, now);
    in_flight.send(&mut channel).unwrap();
    assert!(!in_flight.trains(TOPIC));
    assert_eq!(trains_sent(&channel), [TOPIC, OTHER]);
}

#[test]
fn a_hang_up_ends_every_training_not_handed_over() {
    let now = SystemClock.now();
    let (mut in_flight, mut channel) = both_due(now);
    in_flight.hang_up();
    in_flight.send(&mut channel).unwrap();
    for topic in [TOPIC, OTHER] {
        assert!(!in_flight.trains(topic) && in_flight.lost_training(topic));
    }
    assert_eq!(trains_sent(&channel), []);
}

#[test]
fn a_store_call_the_channel_refuses_fails_the_send() {
    let now = SystemClock.now();
    let (records, section) = section(TOPIC, 3, 100);
    let mut run = Run::new(Batching::default(), records, section, now);
    run.channel.refusing = 1;
    while run.storing.wants_record(&run.in_flight)
        && let Some(record) = run.records.pop_front()
    {
        run.storing.record(record, &mut run.in_flight, now);
    }
    assert!(matches!(
        run.in_flight.send(&mut run.channel),
        Err(taipe_ipc::Error::Closed)
    ));
}

/// Returns the record of `entry`'s entry with `change` made to it.
fn changed(record: &Record, change: impl FnOnce(&mut taipe_proto::backup::v1::Entry)) -> Record {
    let Some(record::Body::Entry(mut entry)) = record.body.clone() else {
        panic!("not an entry");
    };
    change(&mut entry);
    Record {
        body: Some(record::Body::Entry(entry)),
    }
}

#[test]
fn a_store_fails_as_invalid_at_its_first_record_no_log_would_store() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let malformed = changed(&records[0], |entry| entry.identity = vec![1; 3].into());
    let out_of_line = changed(&records[0], |entry| entry.generation = 7);
    let mut bad_end = records.clone();
    let Some(record::Body::SectionEnd(mut end)) = bad_end.last().unwrap().body.clone() else {
        panic!("not an end");
    };
    end.topic = vec![1; 3].into();
    *bad_end.last_mut().unwrap() = Record {
        body: Some(record::Body::SectionEnd(end)),
    };
    let mut first_bad = vec![malformed];
    first_bad.extend(records[1..].iter().cloned());
    let mut second_bad = vec![out_of_line];
    second_bad.extend(records[1..].iter().cloned());
    for records in [first_bad, second_bad, bad_end] {
        let mut run = Run::new(Batching::default(), records, section, now);
        run.step(now);
        assert!(matches!(run.outcome(now), Some(Err(Failure::Invalid(_)))));
        assert!(!stores(&run.channel).iter().any(|call| call.ends));
    }
}

#[test]
fn the_bound_reports_that_the_ingest_worker_did_not_answer_in_time() {
    let (records, section) = section(TOPIC, 3, 100);
    let now = SystemClock.now();
    let mut run = Run::new(Batching::default(), records, section, now);
    run.step(now);
    let log = Log::start();
    assert_eq!(run.outcome(now + TIMEOUT), Some(Err(Failure::Unavailable)));
    let logged = log.take();
    assert!(
        logged.contains("the ingest worker did not answer in time") && logged.contains("WARN"),
        "{logged}"
    );
}

#[test]
fn an_admin_cli_found_with_nothing_more_to_send_bounds_the_store_from_its_section_end() {
    let now = SystemClock.now();
    let mut served = Served::new(NARROW, 4 * per_call() + 1, entry_len(), now);
    served.send_store(3 * per_call() + 1);
    served.step(now);
    let freed = now + Duration::from_secs(20);
    served.channel.answer_next(0);
    served.step(freed);
    served.connection.drained();
    let ended = freed + Duration::from_secs(5);
    let records = served.records.len();
    served.send_records(3 * per_call() + 1..records);
    served.channel.answer_next(0);
    let Next::Wait { deadline, .. } = served.step(ended) else {
        panic!("waits for the worker");
    };
    assert_eq!(deadline, Some(ended + TIMEOUT));
}

#[test]
fn a_record_that_does_not_decode_within_a_store_ends_the_connection() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.send_store(1);
    served.connection.push(&[0xff; 16]);
    assert!(matches!(served.step(now), Next::Ended));
    assert!(matches!(
        served.events().last(),
        Some(Event::End(Reason::Protocol))
    ));
}

#[test]
fn a_request_that_does_not_decode_ends_the_connection() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.connection.push(&[0xff; 16]);
    assert!(matches!(served.step(now), Next::Ended));
    assert!(matches!(
        served.events().last(),
        Some(Event::End(Reason::Protocol))
    ));
}

#[test]
fn an_admin_cli_that_ends_within_a_store_has_it_answered_unavailable() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.send_store(1);
    served.client.finish();
    served.flush();
    served.step(now);
    let events = served.events();
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Done));
}

#[test]
fn a_finish_of_no_restore_in_progress_is_refused_at_once() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.send_finish();
    served.step(now);
    assert_eq!(served.channel.calls.len(), 0);
    assert_eq!(answered(&served.events()), [Err(Failure::NoSuchOperation)]);
}

impl Served {
    /// Serves a backup of `TOPIC`, whose log holds `count` entries of `len`
    /// bytes.
    fn backing_up(count: usize, len: usize, now: Instant) -> Self {
        let mut served = Self::new(Batching::default(), 0, 0, now);
        let mut log = MemoryLog::new(TOPIC);
        let lines: Vec<String> = (0..count)
            .map(|n| format!("{n:08} {}\n", "x".repeat(len.saturating_sub(10))))
            .collect();
        push(&mut log, &stream(1, "a"), "h", &lines);
        served.readers.insert(TOPIC, log, None);
        served.registry.end_operation().unwrap();
        let unarchived = Change::UnarchiveTopic { id: TOPIC };
        served.registry.apply(unarchived, Timestamp(2)).unwrap();
        served
            .registry
            .begin(Operation::Backup { id: OPERATION })
            .unwrap();
        served
    }

    fn send_read(&mut self, upto: u64) {
        self.client
            .send(
                OPERATION,
                BackupRequest::ReadSection {
                    topic: TOPIC,
                    after: taipe_core::log::Lsn(0),
                    upto: taipe_core::log::Lsn(upto),
                },
            )
            .unwrap();
        self.flush();
    }

    /// Writes at most `len` bytes of the output to the admin CLI at `now`.
    fn write(&mut self, len: usize, now: Instant) {
        let out = self.connection.output();
        let len = len.min(out.len());
        let out = out[..len].to_vec();
        self.client.push(&out);
        self.connection.wrote(len, now);
    }

    /// Returns what the admin CLI decoded of what was written to it.
    fn received(&mut self) -> Vec<Event> {
        std::iter::from_fn(|| self.client.next_event().unwrap()).collect()
    }
}

fn records_of(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, Event::Record { .. }))
        .count()
}

#[test]
fn an_admin_cli_whose_writes_make_no_progress_is_ended_at_30_s_and_not_before() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(10, 100, now);
    served.send_read(10);
    assert!(matches!(served.step(now), Next::Wait { cli: false, .. }));
    let written = now + Duration::from_secs(3);
    served.write(10, written);
    let Next::Wait { deadline, .. } = served.step(written) else {
        panic!("writes");
    };
    assert_eq!(deadline, Some(written + TIMEOUT));
    assert!(matches!(
        served.step(just_before(written + TIMEOUT)),
        Next::Wait { .. }
    ));
    assert!(matches!(served.step(written + TIMEOUT), Next::Ended));
    assert!(served.connection.output().is_empty(), "no End is written");
}

#[test]
fn a_write_of_no_bytes_is_no_progress() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(10, 100, now);
    served.send_read(10);
    served.step(now);
    let wrote_nothing = now + Duration::from_secs(20);
    served.write(0, wrote_nothing);
    let Next::Wait { deadline, .. } = served.step(wrote_nothing) else {
        panic!("writes");
    };
    assert_eq!(deadline, Some(now + TIMEOUT));
    assert!(matches!(served.step(now + TIMEOUT), Next::Ended));
}

#[test]
fn an_admin_cli_whose_writes_progress_within_every_30_s_is_served_however_slowly() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(300, 1000, now);
    served.send_read(300);
    let mut at = now;
    served.step(at);
    while !served.connection.output().is_empty() {
        at += Duration::from_secs(29);
        assert!(matches!(served.step(at), Next::Wait { .. }), "served");
        served.write(4096, at);
    }
    let events = served.received();
    assert_eq!(records_of(&events), 300);
    assert!(matches!(
        events.last(),
        Some(Event::Answer {
            answer: Ok(BackupAnswer::Read { .. }),
            ..
        })
    ));
}

#[test]
fn a_reads_answer_is_encoded_only_after_its_last_record_is_written() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(300, 1000, now);
    served.send_read(300);
    served.step(now);
    assert!(
        served.connection.output().len() <= (64 << 10) + 2000,
        "refilled"
    );
    let mut records = 0;
    let mut answered = false;
    while !served.connection.output().is_empty() {
        assert!(!answered, "nothing follows the answer");
        served.write(4096, now);
        for event in served.received() {
            match event {
                Event::Record { .. } => records += 1,
                Event::Answer { .. } => {
                    assert_eq!(records, 300, "the answer follows every record");
                    answered = true;
                }
                Event::End(_) => panic!("{event:?}"),
            }
        }
    }
    assert!(answered);
}

#[test]
fn the_idle_clock_restarts_when_the_last_byte_of_an_answer_is_written() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.send_finish();
    served.step(now);
    let written = now + Duration::from_secs(20);
    assert!(
        matches!(served.step(written), Next::Wait { cli: false, .. }),
        "not idle while unwritten"
    );
    served.write(usize::MAX, written);
    let Next::Wait {
        cli: true,
        deadline,
    } = served.step(written)
    else {
        panic!("takes the next request");
    };
    assert_eq!(deadline, Some(written + TIMEOUT));
    assert!(matches!(served.step(written + TIMEOUT), Next::Ended));
    assert_eq!(ended(&served.events()), Some(Reason::Idle));
}

#[test]
fn a_stop_cuts_a_read_still_written_at_a_record_and_answers_it_unavailable() {
    for mid_record in [false, true] {
        let now = SystemClock.now();
        let mut served = Served::backing_up(300, 1000, now);
        served.send_read(300);
        served.step(now);
        served.write(if mid_record { 5000 } else { 0 }, now);
        served.stop(now);
        let until = served.stop.unwrap();
        let Next::Wait { deadline, .. } = served.step(now) else {
            panic!("goes on");
        };
        let cut_at = until.checked_sub(Duration::from_secs(1)).unwrap();
        assert_eq!(deadline, Some(cut_at));
        assert!(matches!(served.step(cut_at), Next::Wait { .. }));
        let events = served.ended_after_writing(cut_at);
        let mut all = served.received();
        all.extend(events);
        let records = records_of(&all);
        assert!(records > 0 && records < 300, "{records} records");
        assert_eq!(
            answered(&all),
            [Err(Failure::Unavailable)],
            "mid record: {mid_record}"
        );
        assert_eq!(ended(&all), Some(Reason::Shutdown));
    }
}

#[test]
fn a_read_that_finishes_before_the_cut_completes_after_a_stop() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(300, 1000, now);
    served.send_read(300);
    served.step(now);
    served.stop(now);
    let before_cut = now + Duration::from_secs(3);
    let events = served.ended_after_writing(before_cut);
    assert_eq!(records_of(&events), 300);
    assert!(matches!(
        answered(&events)[..],
        [Ok(BackupAnswer::Read { .. })]
    ));
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn pipelined_refusals_are_answered_one_a_step() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let mut bytes = Vec::new();
    for id in 0..2 {
        taipe_wire::message::write_message(
            &mut bytes,
            &taipe_proto::backup::v1::BackupClientMessage {
                body: Some(
                    taipe_proto::backup::v1::backup_client_message::Body::Request(
                        taipe_proto::backup::v1::BackupRequest {
                            id,
                            operation: OPERATION.0.to_vec().into(),
                            body: None,
                        },
                    ),
                ),
            },
        )
        .unwrap();
    }
    for _ in 0..2 {
        served
            .client
            .send(OPERATION, BackupRequest::FinishRestore)
            .unwrap();
    }
    served.connection.push(&bytes);
    served.step(now);
    assert_eq!(answered(&served.events()).len(), 1);
    served.step(now);
    assert_eq!(answered(&served.events()).len(), 1);
}

#[test]
fn a_store_whose_call_the_channel_refuses_stays_in_progress_to_be_given_up() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    let records = served.records.len();
    served.send_store(records);
    served.channel.refusing = 1;
    let mut reader = served.registry.reader();
    let mut role = Backup::new(&mut served.readers, &mut reader);
    let stepped =
        served
            .connection
            .step(&mut role, &mut served.in_flight, &mut served.channel, now);
    assert!(matches!(stepped, Err(taipe_ipc::Error::Closed)));
    served
        .connection
        .lose_worker(&mut served.in_flight, now + Duration::from_secs(5));
    let events = served.ended_after_writing(now);
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_store_failed_past_its_end_is_not_stopped_at_once_for_a_training_not_yet_sent() {
    let now = SystemClock.now();
    let mut in_flight = InFlight::new(NARROW);
    let mut channel = Fake::default();
    let (records, other) = section(OTHER, 1, 100);
    let id = in_flight.request_id();
    let mut first = Storing::new(id, OPERATION, other, Ok(()), NARROW.batch_bytes, TIMEOUT);
    for record in records {
        first.record(record, &mut in_flight, now);
    }
    let (records, section) = section(TOPIC, per_call() + 1, entry_len());
    let id = in_flight.request_id();
    let mut storing = Storing::new(id, OPERATION, section, Ok(()), NARROW.batch_bytes, TIMEOUT);
    for record in records {
        storing.record(record, &mut in_flight, now);
    }
    in_flight.send(&mut channel).unwrap();
    assert_eq!(channel.calls.len(), 3);
    channel.answer(stored(300 * KIB, Some(Ended::InPlace)));
    channel.answer(stored(300 * KIB, None));
    channel.answer(Answer::Store(Ok(Err(BackupError::Refused("no".into())))));
    for (owner, answer) in in_flight.take(&mut channel, now) {
        if owner == storing.id() {
            storing.answered(direct::of_store(answer), &mut in_flight);
        }
    }
    in_flight.send(&mut channel).unwrap();
    assert!(in_flight.trains_unsent(TOPIC), "TOPIC waits behind OTHER");
    assert!(!storing.stops_at_once(&in_flight));
    assert_eq!(
        storing.outcome(&mut in_flight, now),
        Some(Err(Failure::Refused("no".into())))
    );
}

/// Returns the number of entries in each call of a section of `entries`,
/// cut as the batch rule says: before the entry that would take the call
/// past `batch_bytes`, unless the call holds no entry yet.
fn cut_as_the_rule_says(
    entries: &[taipe_core::log::section::Entry],
    section: Section,
    batch_bytes: u64,
) -> Vec<usize> {
    let call = |opens: bool, entries: &[taipe_core::log::section::Entry]| {
        InFlight::encoded_len(&Request::Store(Store {
            operation: OPERATION,
            opens: opens.then_some(section),
            entries: entries.to_vec(),
            ends: false,
        }))
    };
    let mut counts = Vec::new();
    let mut start = 0;
    for end in 1..=entries.len() {
        if end - 1 > start && call(counts.is_empty(), &entries[start..end]) > batch_bytes {
            counts.push(end - 1 - start);
            start = end - 1;
        }
    }
    counts.push(entries.len() - start);
    counts
}

#[test]
fn a_batch_is_cut_exactly_where_its_encoded_call_would_pass_batch_bytes() {
    let (records, section) = section(TOPIC, 200, 12);
    let entries: Vec<taipe_core::log::section::Entry> = records[..200]
        .iter()
        .map(|record| match &record.body {
            Some(record::Body::Entry(entry)) => {
                taipe_core::log::section::Entry::from_record(entry.clone()).unwrap()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    let exactly = |count: usize| {
        InFlight::encoded_len(&Request::Store(Store {
            operation: OPERATION,
            opens: Some(section),
            entries: entries[..count].to_vec(),
            ends: false,
        }))
    };
    let now = SystemClock.now();
    for count in [3, 127, 128, 129, 150] {
        for batch_bytes in [exactly(count) - 1, exactly(count), exactly(count) + 1] {
            let batching = Batching {
                batch_bytes,
                in_flight_bytes: 1 << 30,
            };
            let mut run = Run::new(batching, records.clone(), section, now);
            run.step(now);
            let calls = stores(&run.channel);
            let counts: Vec<usize> = calls.iter().map(|call| call.entries.len()).collect();
            assert_eq!(
                counts,
                cut_as_the_rule_says(&entries, section, batch_bytes),
                "{count} entries, {batch_bytes} bytes"
            );
            if batch_bytes == exactly(count) {
                assert_eq!(counts[0], count, "a call of exactly batch_bytes is kept");
            }
        }
    }
}

#[test]
fn the_bytes_in_flight_are_those_of_the_calls_handed_over_and_not_answered() {
    let now = SystemClock.now();
    let mut run = filled(now);
    run.step(now);
    let sent: Vec<u64> = run
        .channel
        .calls
        .iter()
        .map(InFlight::encoded_len)
        .collect();
    assert_eq!(sent.len(), 2);
    assert_eq!(run.in_flight.bytes(), sent.iter().sum::<u64>());
    run.channel.answer_next(0);
    run.in_flight.take(&mut run.channel, now);
    assert_eq!(run.in_flight.bytes(), sent[1]);
}

/// Readies, hands over and answers a store of `TOPIC` that opens no
/// section, answered with `trainable` bytes and `ended`.
fn answer_a_store(
    in_flight: &mut InFlight,
    channel: &mut Fake,
    trainable: u64,
    ended: Option<Ended>,
    now: Instant,
) {
    let id = in_flight.request_id();
    let store = Store {
        operation: OPERATION,
        opens: None,
        entries: Vec::new(),
        ends: ended.is_some(),
    };
    in_flight.ready(Request::Store(store), Some(id), Some(TOPIC));
    in_flight.send(channel).unwrap();
    channel.answer(stored(trainable, ended));
    in_flight.take(channel, now);
    in_flight.send(channel).unwrap();
}

#[test]
fn a_log_moved_into_place_forgets_its_failed_training_and_a_restored_one_does_not() {
    for (ended, trains) in [(Ended::InPlace, true), (Ended::Restored, false)] {
        let now = SystemClock.now();
        let mut in_flight = InFlight::new(Batching::default());
        let mut channel = Fake::default();
        answer_a_store(&mut in_flight, &mut channel, 300 * KIB, None, now);
        assert_eq!(trains_sent(&channel), [TOPIC]);
        channel.answer(Answer::Train(Ok(Err(TrainError::Refused(
            "too alike".into(),
        )))));
        in_flight.take(&mut channel, now);
        answer_a_store(&mut in_flight, &mut channel, 300 * KIB, Some(ended), now);
        let expected = if trains {
            vec![TOPIC, TOPIC]
        } else {
            vec![TOPIC]
        };
        assert_eq!(trains_sent(&channel), expected, "{ended:?}");
    }
}

#[test]
fn a_finish_given_up_before_its_call_is_handed_over_sends_no_call() {
    let now = SystemClock.now();
    let mut run = filled(now);
    run.step(now);
    assert!(run.in_flight.holds(run.storing.id()));
    let id = run.in_flight.request_id();
    let finishing = Finishing::new(id, OPERATION, &mut run.in_flight, now, TIMEOUT);
    run.storing.abandon(&mut run.in_flight);
    finishing.abandon(&mut run.in_flight);
    run.channel.answer_next(0);
    run.channel.answer_next(0);
    run.in_flight.take(&mut run.channel, now);
    run.in_flight.send(&mut run.channel).unwrap();
    assert!(
        !run.channel
            .calls
            .iter()
            .any(|call| matches!(call, Request::Finish(_))),
        "{:?}",
        run.channel.calls
    );
}

#[test]
fn the_longest_call_covers_one_opening_a_section_at_the_last_lsn() {
    let (records, _) = section(TOPIC, 1, 5000);
    let Some(record::Body::Entry(entry)) = records[0].body.clone() else {
        panic!("not an entry");
    };
    let entry = taipe_core::log::section::Entry::from_record(entry).unwrap();
    let entry_bytes = postcard::experimental::serialized_size(&entry).unwrap() as u64;
    let topic = TopicId([u8::MAX; 16]);
    let call = InFlight::encoded_len(&Request::Store(Store {
        operation: OperationId([u8::MAX; 16]),
        opens: Some(Section {
            topic,
            end: taipe_core::log::End {
                lsn: taipe_core::log::Lsn(u64::MAX),
                ..taipe_core::log::End::start(topic)
            },
        }),
        entries: vec![entry],
        ends: true,
    }));
    let batching = Batching {
        batch_bytes: 1024,
        in_flight_bytes: 2048,
    };
    assert_eq!(batching.longest_call(entry_bytes), call);
}

#[test]
fn no_answer_is_encoded_until_the_last_byte_of_the_records_is_written() {
    let now = SystemClock.now();
    let mut served = Served::backing_up(300, 1000, now);
    served.send_read(300);
    served.step(now);
    loop {
        let unwritten = served.connection.output().len();
        if unwritten <= 1 {
            break;
        }
        served.write(unwritten - 1, now);
    }
    let events = served.received();
    assert_eq!(
        records_of(&events),
        299,
        "the last record waits for its last byte"
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Event::Answer { .. })),
        "{events:?}"
    );
    served.stop(now);
    let until = served.stop.unwrap();
    let cut_at = until.checked_sub(Duration::from_secs(1)).unwrap();
    let events = served.ended_after_writing(cut_at);
    let mut all = served.received();
    all.extend(events);
    assert_eq!(records_of(&all), 1);
    assert_eq!(answered(&all), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&all), Some(Reason::Shutdown));
}

#[test]
fn a_finish_whose_call_the_channel_refuses_stays_in_progress_to_be_given_up() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.restoring();
    served.send_finish();
    served.channel.refusing = 1;
    let mut reader = served.registry.reader();
    let mut role = Backup::new(&mut served.readers, &mut reader);
    let stepped =
        served
            .connection
            .step(&mut role, &mut served.in_flight, &mut served.channel, now);
    assert!(matches!(stepped, Err(taipe_ipc::Error::Closed)));
    served
        .connection
        .lose_worker(&mut served.in_flight, now + Duration::from_secs(5));
    let events = served.ended_after_writing(now);
    assert_eq!(answered(&events), [Err(Failure::Unavailable)]);
    assert_eq!(ended(&events), Some(Reason::Shutdown));
}

#[test]
fn a_read_the_role_refuses_is_answered_and_the_next_request_is_taken() {
    let now = SystemClock.now();
    let mut served = Served::new(Batching::default(), 3, 100, now);
    served.send_read(3);
    served.step(now);
    assert_eq!(answered(&served.events()), [Err(Failure::NoSuchOperation)]);
    served.send_finish();
    served.step(now);
    assert_eq!(
        answered(&served.events()),
        [Err(Failure::NoSuchOperation)],
        "the next request is answered"
    );
}

#[test]
fn a_store_whose_first_entry_no_log_would_store_hands_over_no_call() {
    let now = SystemClock.now();
    let (mut records, section) = section(TOPIC, 4 * per_call() + 1, entry_len());
    records[0] = changed(&records[0], |entry| entry.generation = 7);
    let mut run = Run::new(NARROW, records, section, now);
    run.step(now);
    assert_eq!(run.channel.calls.len(), 0);
    assert!(matches!(run.outcome(now), Some(Err(Failure::Invalid(_)))));
}
