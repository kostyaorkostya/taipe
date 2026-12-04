use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_backup::Convert;
use taipe_core::log::End;
use taipe_core::log::section::{self, Fold, Section};
use taipe_core::registry::OperationId;
use taipe_proto::backup::v1::{Record, record};
use taipe_wire::backup::{BackupAnswer, Failure};
use tracing::{error, info, warn};

use super::in_flight::{InFlight, RequestId};
use crate::ingest::backup::{BackupError, Ended, Finish, Request, Store, Stored};

/// A store of a section that the admin CLI sends: its records, checked as
/// they come, made into store calls, and the answers to them.
#[derive(Debug)]
pub struct Storing {
    id: RequestId,
    operation: OperationId,
    section: Section,
    fold: Fold,
    batch: Vec<section::Entry>,
    entries_bytes: u64,
    opened: bool,
    batch_bytes: u64,
    timeout: Duration,
    /// Calls made and not yet answered; after a failure it still counts the
    /// calls the failure dropped, and is no longer read.
    outstanding: usize,
    end_taken: bool,
    held_at: Option<Instant>,
    owed: Option<Instant>,
    stored: Option<Ended>,
    failed: Option<Failure>,
}

impl Storing {
    /// Stores `section` for `operation` as the request `id`, unless
    /// `admitted` refused it, cutting batches at `batch_bytes` as
    /// [`Batching`](super::Batching) says; waits for the ingest worker
    /// `timeout` at most on each wait.
    #[must_use]
    pub fn new(
        id: RequestId,
        operation: OperationId,
        section: Section,
        admitted: Result<(), Failure>,
        batch_bytes: u64,
        timeout: Duration,
    ) -> Self {
        Self {
            id,
            operation,
            section,
            fold: Fold::new(End::start(section.topic)),
            batch: Vec::new(),
            entries_bytes: 0,
            opened: false,
            batch_bytes,
            timeout,
            outstanding: 0,
            end_taken: false,
            held_at: None,
            owed: None,
            stored: None,
            failed: admitted.err(),
        }
    }

    #[must_use]
    pub fn id(&self) -> RequestId {
        self.id
    }

    /// Returns whether the store takes the admin CLI's next record: it has
    /// not taken the section's end, and no call of it waits for room, unless
    /// it has failed and drops what it takes.
    #[must_use]
    pub fn wants_record(&self, in_flight: &InFlight) -> bool {
        !self.end_taken && (self.failed.is_some() || !in_flight.holds(self.id))
    }

    /// Takes `record`, an entry or last the section's end, at `now`,
    /// readying a call whenever a batch ends.
    pub fn record(&mut self, record: Record, in_flight: &mut InFlight, now: Instant) {
        let section_end = matches!(record.body, Some(record::Body::SectionEnd(_)));
        if self.failed.is_none()
            && let Err(failure) = self.check(record, in_flight)
        {
            self.fail(failure, in_flight);
        }
        if section_end {
            self.end_taken = true;
            self.owed.get_or_insert(now);
        }
    }

    fn check(&mut self, record: Record, in_flight: &mut InFlight) -> Result<(), Failure> {
        let invalid = |error: &dyn std::fmt::Display| Failure::Invalid(error.to_string());
        match record.body {
            Some(record::Body::Entry(entry)) => {
                let entry = section::Entry::from_record(entry).map_err(|error| invalid(&error))?;
                self.fold.check(&entry).map_err(|error| invalid(&error))?;
                let bytes = postcard::experimental::serialized_size(&entry)
                    .expect("an entry has no type postcard cannot size")
                    as u64;
                if !self.batch.is_empty()
                    && self.call_len(self.batch.len() + 1, self.entries_bytes + bytes)
                        > self.batch_bytes
                {
                    self.ready(false, in_flight);
                }
                self.batch.push(entry);
                self.entries_bytes += bytes;
                Ok(())
            }
            Some(record::Body::SectionEnd(end)) => {
                let end = Section::from_record(end).map_err(|error| invalid(&error))?;
                if end != self.section || self.fold.end() != end.end {
                    return Err(Failure::Invalid(format!(
                        "the section does not end at the LSN and topic chain it names, LSN {}",
                        self.section.end.lsn.0
                    )));
                }
                self.ready(true, in_flight);
                Ok(())
            }
            _ => unreachable!("`BackupServer` yields only entries and section ends"),
        }
    }

    /// Returns the bytes of the call that would hold `entries` entries of
    /// `entries_bytes`, encoded.
    fn call_len(&self, entries: usize, entries_bytes: u64) -> u64 {
        let empty = Request::Store(self.store(Vec::new(), false));
        InFlight::encoded_len(&empty) - InFlight::varint_len(0)
            + InFlight::varint_len(entries)
            + entries_bytes
    }

    fn store(&self, entries: Vec<section::Entry>, ends: bool) -> Store {
        Store {
            operation: self.operation,
            opens: (!self.opened).then_some(self.section),
            entries,
            ends,
        }
    }

    fn ready(&mut self, ends: bool, in_flight: &mut InFlight) {
        let entries = std::mem::take(&mut self.batch);
        let store = self.store(entries, ends);
        self.entries_bytes = 0;
        self.opened = true;
        self.outstanding += 1;
        in_flight.ready(
            Request::Store(store),
            Some(self.id),
            Some(self.section.topic),
        );
    }

    /// Notes at `now` whether a call of the store waits for room, and
    /// returns whether a wait for room has ended: its call was handed over,
    /// or the store failed.
    pub fn notice(&mut self, in_flight: &InFlight, now: Instant) -> bool {
        let holds = self.failed.is_none() && in_flight.holds(self.id);
        match (holds, self.held_at) {
            (true, None) => {
                self.held_at = Some(now);
                if !self.end_taken {
                    self.owed = Some(now);
                }
                false
            }
            (false, Some(_)) => {
                self.held_at = None;
                true
            }
            _ => false,
        }
    }

    /// Notes that the admin CLI had sent nothing more when asked.
    pub fn drained(&mut self) {
        if !self.end_taken {
            self.owed = None;
        }
    }

    /// Takes the answer to one of the store's calls.
    pub fn answered(
        &mut self,
        answer: Result<Result<Stored, BackupError>, taipe_ipc::Error>,
        in_flight: &mut InFlight,
    ) {
        self.outstanding -= 1;
        let failure = match answer {
            Ok(Ok(stored)) => {
                if stored.ended.is_some() {
                    self.stored = stored.ended;
                }
                return;
            }
            Ok(Err(error)) => Self::refusal(error, self.section.topic),
            Err(error) => Self::unanswered(&error),
        };
        self.fail(failure, in_flight);
    }

    fn unanswered(error: &taipe_ipc::Error) -> Failure {
        error!(%error, "a call to the ingest worker failed");
        Failure::Unavailable
    }

    fn refusal(error: BackupError, topic: taipe_core::log::TopicId) -> Failure {
        match error {
            BackupError::Refused(reason) => Failure::Refused(reason),
            BackupError::Storage(reason) => {
                error!(?topic, reason, "the ingest worker failed to store");
                Failure::Unavailable
            }
        }
    }

    /// Returns when the store fails unless the ingest worker answers first,
    /// while it waits on the worker.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        if self.failed.is_some() {
            None
        } else if self.end_taken {
            self.owed.map(|owed| owed + self.timeout)
        } else {
            self.held_at.map(|held| held + self.timeout)
        }
    }

    /// Returns the store's answer once it has one at `now`.
    pub fn outcome(
        &mut self,
        in_flight: &mut InFlight,
        now: Instant,
    ) -> Option<Result<BackupAnswer, Failure>> {
        if let Some(failure) = &self.failed {
            return self.end_taken.then(|| Err(failure.clone()));
        }
        let late = self.deadline().is_some_and(|deadline| now >= deadline);
        if !self.end_taken {
            if late {
                warn!(topic = ?self.section.topic, "the ingest worker did not answer in time");
                self.fail(Failure::Unavailable, in_flight);
            }
            return None;
        }
        let topic = self.section.topic;
        if self.outstanding == 0 && self.stored.is_none() {
            warn!(?topic, "the ingest worker did not end the section");
            self.fail(Failure::Unavailable, in_flight);
        } else if self.outstanding == 0 && in_flight.lost_training(topic) {
            warn!(?topic, "the training of the section's log was not sent");
            self.fail(Failure::Unavailable, in_flight);
        } else if self.outstanding == 0 && !in_flight.trains(topic) {
            info!(?topic, "stored a section");
            return Some(Ok(BackupAnswer::Stored));
        } else if late {
            warn!(?topic, "the ingest worker did not answer in time");
            self.fail(Failure::Unavailable, in_flight);
        } else {
            return None;
        }
        self.failed.clone().map(Err)
    }

    /// Returns whether the store, told to stop, must be answered as
    /// unavailable at once: it has not taken the section's end, or, unless it
    /// has failed and so has its answer, a call it waits on, its topic's
    /// training included, is not handed over.
    #[must_use]
    pub fn stops_at_once(&self, in_flight: &InFlight) -> bool {
        !self.end_taken
            || (self.failed.is_none()
                && (in_flight.holds(self.id) || in_flight.trains_unsent(self.section.topic)))
    }

    /// Gives the store up, dropping its calls not yet handed over.
    pub fn abandon(&mut self, in_flight: &mut InFlight) {
        self.fail(Failure::Unavailable, in_flight);
    }

    fn fail(&mut self, failure: Failure, in_flight: &mut InFlight) {
        self.failed.get_or_insert(failure);
        in_flight.drop_ready(self.id);
        self.batch.clear();
    }
}

/// A restore's finish: its call and the answer to it.
#[derive(Debug)]
pub struct Finishing {
    id: RequestId,
    asked_at: Instant,
    timeout: Duration,
    answer: Option<Result<BackupAnswer, Failure>>,
}

impl Finishing {
    /// Readies the call to finish the restore `operation`, asked at `now`
    /// as the request `id`, which fails `timeout` later unless answered.
    pub fn new(
        id: RequestId,
        operation: OperationId,
        in_flight: &mut InFlight,
        now: Instant,
        timeout: Duration,
    ) -> Self {
        in_flight.ready(Request::Finish(Finish { operation }), Some(id), None);
        Self {
            id,
            asked_at: now,
            timeout,
            answer: None,
        }
    }

    #[must_use]
    pub fn id(&self) -> RequestId {
        self.id
    }

    pub fn answered(&mut self, answer: Result<Result<(), BackupError>, taipe_ipc::Error>) {
        self.answer = Some(match answer {
            Ok(Ok(())) => Ok(BackupAnswer::Finished),
            Ok(Err(BackupError::Refused(reason))) => Err(Failure::Refused(reason)),
            Ok(Err(BackupError::Storage(reason))) => {
                error!(reason, "the ingest worker failed to finish the restore");
                Err(Failure::Unavailable)
            }
            Err(error) => Err(Storing::unanswered(&error)),
        });
    }

    #[must_use]
    pub fn deadline(&self) -> Instant {
        self.asked_at + self.timeout
    }

    pub fn outcome(
        &mut self,
        in_flight: &mut InFlight,
        now: Instant,
    ) -> Option<Result<BackupAnswer, Failure>> {
        if let Some(answer) = self.answer.take() {
            return Some(answer);
        }
        if now < self.deadline() {
            return None;
        }
        warn!("the ingest worker did not finish the restore in time");
        in_flight.drop_ready(self.id);
        Some(Err(Failure::Unavailable))
    }

    /// Returns whether the finish, told to stop, must be answered at once:
    /// its call is not handed over.
    #[must_use]
    pub fn stops_at_once(&self, in_flight: &InFlight) -> bool {
        in_flight.holds(self.id)
    }

    pub fn abandon(&self, in_flight: &mut InFlight) {
        in_flight.drop_ready(self.id);
    }
}
