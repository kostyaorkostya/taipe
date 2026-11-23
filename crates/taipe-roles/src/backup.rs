//! The backup server's role: answers the backup socket's requests for the
//! operation in progress, reading the logs and the registry.

use taipe_backup::Convert;
use taipe_core::log::section::{self, Fold, Section};
use taipe_core::log::{End, LogRead, Lsn, ReadLimit, StorageError, TopicId};
use taipe_core::registry::{Operation, OperationId, Registry, RegistryRead, TopicState};
use taipe_core::search::Readers;
use taipe_proto::backup::v1::{Record, record};
use taipe_wire::backup::{BackupAnswer, BackupRequest, Failure};
use tracing::{error, info};

use crate::handover::{Batch, Handover, Outcome};

/// Answers backup requests from `readers` and the operation `registry`
/// holds in progress, and hands what a section stores to the ingest worker
/// through `handover`.
pub struct Backup<'a> {
    readers: &'a mut dyn Readers,
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    handover: &'a mut dyn Handover,
    batching: Batching,
    storing: Option<Storing>,
}

/// How the backup server cuts a section it stores into batches, and how many
/// it lets wait for the ingest worker.
#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batching {
    /// Bytes of kept entries past which a batch ends.
    #[serde(default = "Batching::default_batch_bytes")]
    pub batch_bytes: u64,
    /// Bytes of batches that may wait in the handover.
    #[serde(default = "Batching::default_incoming_bytes")]
    pub incoming_bytes: u64,
}

impl Batching {
    fn default_batch_bytes() -> u64 {
        1 << 20
    }

    fn default_incoming_bytes() -> u64 {
        64 << 20
    }
}

impl Default for Batching {
    fn default() -> Self {
        Self {
            batch_bytes: Self::default_batch_bytes(),
            incoming_bytes: Self::default_incoming_bytes(),
        }
    }
}

/// A section being stored.
#[derive(Debug)]
struct Storing {
    section: Section,
    fold: Fold,
    batch: Batch,
    kept: u64,
    /// A batch ended and not yet handed over, for want of room.
    pending: Option<Batch>,
    /// The number of the section's last batch, once its end arrived.
    last: Option<u64>,
    /// The number of the last batch the ingest worker stored, as last read.
    stored: Option<u64>,
    /// The trainable total of the section's last dictionary, which each
    /// next one must pass.
    trained: Option<u64>,
}

impl<'a> Backup<'a> {
    /// Bytes of entries one read answers with at most, beyond the entry that
    /// passes them.
    pub const READ_BYTES: u64 = 4 << 20;

    /// How long the backup server waits between asks of the handover while
    /// a section waits for room or for the ingest worker's outcome.
    pub const HANDOVER_POLL: std::time::Duration = std::time::Duration::from_millis(20);

    pub fn new(
        readers: &'a mut dyn Readers,
        registry: &'a mut dyn RegistryRead,
        handover: &'a mut dyn Handover,
        batching: Batching,
    ) -> Self {
        Self {
            readers,
            registry,
            seen: Registry::default(),
            handover,
            batching,
            storing: None,
        }
    }

    /// Carries out `request`, which names `operation`, handing each record a
    /// read yields to `record` before the answer. A store goes through
    /// [`begin_store`](Self::begin_store) and finishing a restore through
    /// [`begin_finish`](Self::begin_finish) instead, and are refused here.
    pub fn answer(
        &mut self,
        operation: OperationId,
        request: &BackupRequest,
        record: &mut dyn FnMut(Record),
    ) -> Result<BackupAnswer, Failure> {
        let operation = self.operation(operation)?;
        match *request {
            BackupRequest::ReadEnd { topic } => {
                self.admit_read(operation, topic)?;
                self.end(operation, topic)
            }
            BackupRequest::ReadSection { topic, after, upto } => {
                self.admit_read(operation, topic)?;
                self.read(topic, after, upto, record)
            }
            BackupRequest::StoreSection { .. } | BackupRequest::FinishRestore => match operation {
                Operation::Restore { .. } | Operation::Unarchiving { .. } => {
                    Err(Failure::Unsupported)
                }
                Operation::Backup { .. } | Operation::Archiving { .. } => {
                    Err(Failure::NoSuchOperation)
                }
            },
        }
    }

    /// Begins storing `section` for `operation`: an unarchiving of the
    /// section's topic, ending where the registry recorded, or a restore of
    /// a topic the registry marks live. Its records follow through
    /// [`store`](Self::store).
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] if the operation in progress is
    /// not `operation` or does not store `section`, [`Failure::Invalid`] if
    /// the section does not end where the registry recorded or was stored
    /// for the operation before, and [`Failure::Unavailable`] if the
    /// handover fails.
    pub fn begin_store(&mut self, operation: OperationId, section: Section) -> Result<(), Failure> {
        self.storing = None;
        let operation = self.operation(operation)?;
        let state = self.seen.topic(section.topic).map(|topic| topic.state);
        match (operation, state) {
            (Operation::Unarchiving { topic, .. }, Some(TopicState::Archived(end)))
                if topic == section.topic =>
            {
                if end != section.end {
                    return Err(Failure::Invalid(format!(
                        "the section ends at LSN {}, not where the topic was archived, LSN {}",
                        section.end.lsn.0, end.lsn.0
                    )));
                }
            }
            (Operation::Restore { .. }, Some(TopicState::Live)) => {}
            _ => return Err(Failure::NoSuchOperation),
        }
        if self
            .handover
            .outcome(operation.id(), Some(section.topic))
            .map_err(Self::unavailable)?
            .is_some()
        {
            return Err(Failure::Invalid(
                "the operation stored the section before".into(),
            ));
        }
        let start = End {
            lsn: Lsn(0),
            topic_chain: section.topic.seed(),
        };
        self.storing = Some(Storing {
            section,
            fold: Fold::new(start),
            batch: Batch {
                operation: operation.id(),
                topic: section.topic,
                number: 0,
                after: start,
                dictionary: None,
                entries: Vec::new(),
                end: None,
            },
            kept: 0,
            pending: None,
            last: None,
            stored: None,
            trained: None,
        });
        Ok(())
    }

    /// Takes `record`, an entry, a dictionary or last the section's end, of
    /// the section being stored, once [`flush`](Self::flush) handed over
    /// every batch ended before.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Invalid`] for a record no log would store where it
    /// stands, or a section that does not end at its end, and
    /// [`Failure::Unavailable`] if no section is being stored.
    ///
    /// # Panics
    ///
    /// If a batch ended before waits to be handed over.
    pub fn store(&mut self, record: Record) -> Result<(), Failure> {
        let storing = self.storing.as_mut().ok_or(Failure::Unavailable)?;
        assert!(storing.pending.is_none(), "a batch waits to be handed over");
        let invalid = |error: &dyn std::fmt::Display| Failure::Invalid(error.to_string());
        match record.body {
            Some(record::Body::Entry(entry)) => {
                let entry = section::Entry::from_record(entry).map_err(|error| invalid(&error))?;
                storing
                    .fold
                    .check(entry.clone())
                    .map_err(|error| invalid(&error))?;
                storing.kept = storing.kept.saturating_add(entry.kept.len());
                storing.batch.entries.push(entry);
                if storing.kept >= self.batching.batch_bytes {
                    storing.end_batch(None);
                }
            }
            Some(record::Body::Dictionary(dictionary)) => {
                let dictionary = section::Dictionary::from_record(dictionary)
                    .map_err(|error| invalid(&error))?;
                if storing.trained >= Some(dictionary.trained) {
                    return Err(Failure::Invalid(format!(
                        "a dictionary trained at {} follows one trained no earlier",
                        dictionary.trained
                    )));
                }
                storing.trained = Some(dictionary.trained);
                if storing.batch.dictionary.is_some() || !storing.batch.entries.is_empty() {
                    storing.end_batch(None);
                }
                storing.batch.dictionary = Some(dictionary);
            }
            Some(record::Body::SectionEnd(end)) => {
                let end = Section::from_record(end).map_err(|error| invalid(&error))?;
                if end != storing.section || storing.fold.end() != end.end {
                    return Err(Failure::Invalid(format!(
                        "the section does not end at LSN {}",
                        storing.section.end.lsn.0
                    )));
                }
                storing.end_batch(Some(end.end));
            }
            _ => return Err(Failure::Invalid("a record out of place".into())),
        }
        Ok(())
    }

    /// Hands over the batch that ended last, once the handover has room,
    /// after removing those the ingest worker stored. Returns whether none
    /// waits.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Refused`] if the ingest worker refused a batch of
    /// the section, and [`Failure::Unavailable`] if the handover fails.
    pub fn flush(&mut self) -> Result<bool, Failure> {
        let Some(storing) = &self.storing else {
            return Ok(true);
        };
        if storing.pending.is_none() {
            return Ok(true);
        }
        let (operation, topic) = (storing.batch.operation, storing.section.topic);
        match self
            .handover
            .outcome(operation, Some(topic))
            .map_err(Self::unavailable)?
        {
            Some(Outcome::Stored { number, .. }) => {
                self.handover
                    .remove(operation, topic, number)
                    .map_err(Self::unavailable)?;
                if let Some(storing) = self.storing.as_mut() {
                    storing.stored = Some(number);
                }
            }
            Some(Outcome::Refused { reason, .. }) => return Err(self.refused(reason)),
            _ => {}
        }
        let waiting = self.handover.waiting().map_err(Self::unavailable)?;
        if waiting > 0 && waiting >= self.batching.incoming_bytes {
            return Ok(false);
        }
        if let Some(storing) = self.storing.as_mut()
            && let Some(batch) = &storing.pending
        {
            self.handover.put(batch).map_err(Self::unavailable)?;
            storing.pending = None;
        }
        Ok(true)
    }

    /// Returns the answer to the section being stored once the ingest worker
    /// stored its last batch, or `None` until then.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Refused`] with the ingest worker's reason if it
    /// refused a batch, and [`Failure::Unavailable`] if no section's end has
    /// been handed over or the handover fails.
    pub fn stored(&mut self) -> Result<Option<BackupAnswer>, Failure> {
        let Some(storing) = &self.storing else {
            return Err(Failure::Unavailable);
        };
        let Some(last) = storing.last.filter(|_| storing.pending.is_none()) else {
            return Err(Failure::Unavailable);
        };
        let (operation, topic) = (storing.batch.operation, storing.section.topic);
        match self
            .handover
            .outcome(operation, Some(topic))
            .map_err(Self::unavailable)?
        {
            Some(Outcome::Stored { number, .. }) if number >= last => {
                self.handover
                    .remove(operation, topic, number)
                    .map_err(Self::unavailable)?;
                self.storing = None;
                info!(?topic, "stored a section");
                Ok(Some(BackupAnswer::Stored))
            }
            Some(Outcome::Refused { reason, .. }) => Err(self.refused(reason)),
            Some(Outcome::Stored { number, .. }) => {
                if let Some(storing) = self.storing.as_mut() {
                    storing.stored = Some(number);
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// Returns the number of the last batch of the section being stored
    /// that the ingest worker stored, as [`flush`](Self::flush) or
    /// [`stored`](Self::stored) last read it, so that a wait on the worker
    /// can tell whether it goes on.
    #[must_use]
    pub fn stored_batch(&self) -> Option<u64> {
        self.storing.as_ref().and_then(|storing| storing.stored)
    }

    /// Asks the ingest worker to finish the restore `operation`, whose
    /// answer [`finished`](Self::finished) returns.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] unless a restore with the id
    /// `operation` is in progress, and [`Failure::Unavailable`] if the
    /// handover fails.
    pub fn begin_finish(&mut self, operation: OperationId) -> Result<(), Failure> {
        self.storing = None;
        let Operation::Restore { id } = self.operation(operation)? else {
            return Err(Failure::NoSuchOperation);
        };
        self.handover.put_finish(id).map_err(Self::unavailable)
    }

    /// Returns the answer to finishing the restore `operation` once the
    /// ingest worker recorded it, or `None` until then.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Refused`] with the ingest worker's reason, and
    /// [`Failure::Unavailable`] if the handover fails.
    pub fn finished(&mut self, operation: OperationId) -> Result<Option<BackupAnswer>, Failure> {
        let answer = match self
            .handover
            .outcome(operation, None)
            .map_err(Self::unavailable)?
        {
            Some(Outcome::Finished) => Ok(BackupAnswer::Finished),
            Some(Outcome::FinishRefused { reason }) => Err(Failure::Refused(reason)),
            _ => return Ok(None),
        };
        self.handover.clear().map_err(Self::unavailable)?;
        answer.map(Some)
    }

    /// Gives up the section being stored, removing what of it waits for the
    /// ingest worker.
    pub fn abandon(&mut self) {
        if let Some(storing) = self.storing.take()
            && let Err(error) =
                self.handover
                    .remove(storing.batch.operation, storing.section.topic, u64::MAX)
        {
            Self::unavailable(error);
        }
    }

    /// Gives up the section being stored for the ingest worker's `reason`.
    fn refused(&mut self, reason: String) -> Failure {
        self.abandon();
        Failure::Refused(reason)
    }

    /// Returns the operation in progress if it has the id `operation`.
    fn operation(&mut self, operation: OperationId) -> Result<Operation, Failure> {
        let refreshed = self.registry.refresh().map_err(|error| {
            error!(%error, "cannot read the registry");
            Failure::Unavailable
        })?;
        if let Some(seen) = refreshed {
            self.seen = seen;
        }
        self.seen
            .operation()
            .filter(|in_progress| in_progress.id() == operation)
            .ok_or(Failure::NoSuchOperation)
    }

    /// Admits a read of `topic` for a backup of a live topic, or for an
    /// archiving of that topic.
    fn admit_read(&self, operation: Operation, topic: TopicId) -> Result<(), Failure> {
        let live = self
            .seen
            .topic(topic)
            .is_some_and(|topic| topic.state == TopicState::Live);
        let admitted = match operation {
            Operation::Backup { .. } => live,
            Operation::Archiving {
                topic: archived, ..
            } => live && archived == topic,
            Operation::Restore { .. } | Operation::Unarchiving { .. } => false,
        };
        if admitted {
            Ok(())
        } else {
            Err(Failure::NoSuchOperation)
        }
    }

    /// Answers where `topic`'s log ends: for an archiving, where its writer
    /// stopped for it, once it has.
    fn end(&mut self, operation: Operation, topic: TopicId) -> Result<BackupAnswer, Failure> {
        let log = self.readers.log(topic).map_err(Self::unavailable)?;
        let end = match (operation, log) {
            (Operation::Archiving { id, .. }, Some(log)) => {
                match log.stopped().map_err(Self::unavailable)? {
                    Some(stopped) if stopped.operation == id => stopped.end,
                    _ => return Err(Failure::EndPending),
                }
            }
            (Operation::Archiving { .. }, None) => return Err(Failure::EndPending),
            (_, Some(log)) => LogRead::end(log).map_err(Self::unavailable)?,
            (_, None) => End {
                lsn: Lsn(0),
                topic_chain: topic.seed(),
            },
        };
        Ok(BackupAnswer::End(end))
    }

    /// Hands `record` the entries of `topic` after `after` up to `upto`, at
    /// most [`Self::READ_BYTES`] of them, each preceded by the dictionaries
    /// placed right before it.
    fn read(
        &mut self,
        topic: TopicId,
        after: Lsn,
        upto: Lsn,
        record: &mut dyn FnMut(Record),
    ) -> Result<BackupAnswer, Failure> {
        let Some(log) = self.readers.log(topic).map_err(Self::unavailable)? else {
            return Ok(BackupAnswer::Read { stopped: after });
        };
        let wanted = usize::try_from(upto.0.saturating_sub(after.0)).unwrap_or(usize::MAX);
        let limit = ReadLimit {
            entries: wanted,
            bytes: Self::READ_BYTES,
        };
        let entries = log.read(after.next(), limit).map_err(Self::unavailable)?;
        let stopped = entries.last().map_or(after, |entry| entry.lsn);
        let mut dictionaries = log
            .dictionaries(after..stopped)
            .map_err(Self::unavailable)?
            .into_iter()
            .peekable();
        for entry in entries {
            while let Some(dictionary) =
                dictionaries.next_if(|dictionary| dictionary.after.next() == entry.lsn)
            {
                let dictionary = section::Dictionary {
                    trained: dictionary.trained,
                    bytes: dictionary.bytes,
                };
                record(Record {
                    body: Some(record::Body::Dictionary(dictionary.into_record())),
                });
            }
            record(Record {
                body: Some(record::Body::Entry(
                    section::Entry::from(entry).into_record(),
                )),
            });
        }
        Ok(BackupAnswer::Read { stopped })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "passed to map_err, which hands over the error"
    )]
    fn unavailable(error: StorageError) -> Failure {
        error!(%error, "storage failed");
        Failure::Unavailable
    }
}

impl Storing {
    /// Ends the batch being filled, ending the section with it if `end`, and
    /// starts the next.
    fn end_batch(&mut self, end: Option<End>) {
        let next = Batch {
            operation: self.batch.operation,
            topic: self.batch.topic,
            number: self.batch.number + 1,
            after: self.fold.end(),
            dictionary: None,
            entries: Vec::new(),
            end: None,
        };
        let mut ended = std::mem::replace(&mut self.batch, next);
        if end.is_some() {
            self.last = Some(ended.number);
        }
        ended.end = end;
        self.kept = 0;
        self.pending = Some(ended);
    }
}
