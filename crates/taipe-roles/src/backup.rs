//! The backup server's role: answers the backup socket's requests for the
//! operation in progress, reading the logs and the registry.

use taipe_backup::Convert;
use taipe_core::log::section::{self, Fold, Section};
use taipe_core::log::{End, LogRead, Lsn, ReadLimit, StorageError, TopicId};
use taipe_core::registry::{Operation, OperationId, Registry, RegistryRead, Topic};
use taipe_core::search::Readers;
use taipe_proto::backup::v1::{Record, record};
use taipe_wire::backup::{BackupAnswer, Failure};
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
    /// Bytes of encoded entries past which a batch ends.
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

/// Where the section being stored stands.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Handing {
    /// Takes the section's next record.
    Open,
    /// Waits for the ingest worker, which stored the section's batches up
    /// to the number `stored`.
    Waiting { stored: Option<u64> },
    /// The ingest worker stored the section's last batch.
    Stored,
}

/// A section being stored.
#[derive(Debug)]
struct Storing {
    section: Section,
    fold: Fold,
    batch: Batch,
    /// Bytes of the batch's entries, encoded.
    bytes: u64,
    /// A batch ended and not yet handed over, for want of room.
    pending: Option<Batch>,
    /// The number of the section's last batch, once its end arrived.
    last: Option<u64>,
    stored: Option<u64>,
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

    /// Answers where `topic` ends, for `operation`.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] unless `operation` is in
    /// progress and reads `topic`, [`Failure::EndPending`] while an
    /// archiving's log has not stopped, and [`Failure::Unavailable`] if the
    /// registry or the log cannot be read, or the topic was unarchived
    /// without its log.
    pub fn read_end(
        &mut self,
        operation: OperationId,
        topic: TopicId,
    ) -> Result<BackupAnswer, Failure> {
        let operation = self.operation(operation)?;
        self.admit_read(operation, topic)?;
        self.end(operation, topic)
    }

    /// Reads `topic`'s entries after `after` up to `upto`, for `operation`,
    /// handing each record to `record` before the answer.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] unless `operation` is in
    /// progress and reads `topic`, and [`Failure::Unavailable`] if the
    /// registry or the log cannot be read, or the topic was unarchived
    /// without its log.
    pub fn read_section(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        after: Lsn,
        upto: Lsn,
        record: &mut dyn FnMut(Record),
    ) -> Result<BackupAnswer, Failure> {
        let operation = self.operation(operation)?;
        self.admit_read(operation, topic)?;
        self.read(topic, after, upto, record)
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
        self.abandon();
        let operation = self.operation(operation)?;
        match operation {
            Operation::Unarchiving { topic, end, .. } if topic == section.topic => {
                if end != section.end {
                    return Err(Failure::Invalid(format!(
                        "the section ends at LSN {}, not at the LSN and topic chain the topic \
                         was archived at, LSN {}",
                        section.end.lsn.0, end.lsn.0
                    )));
                }
            }
            Operation::Restore { .. }
                if self.seen.topic(section.topic).is_some_and(Topic::is_live) => {}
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
        let start = End::start(section.topic);
        self.storing = Some(Storing {
            section,
            fold: Fold::new(start),
            batch: Batch {
                operation: operation.id(),
                topic: section.topic,
                number: 0,
                after: start,
                entries: Vec::new(),
                end: None,
            },
            bytes: 0,
            pending: None,
            last: None,
            stored: None,
        });
        Ok(())
    }

    /// Takes `record`, an entry or last the section's end, of the section
    /// being stored, once [`poll`](Self::poll) found it [`Handing::Open`].
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Invalid`] for a record no log would store where it
    /// stands, or a section that does not end at its end, and
    /// [`Failure::Unavailable`], taking nothing, if no section is being
    /// stored or a batch ended before still waits for room.
    pub fn store(&mut self, record: Record) -> Result<(), Failure> {
        let storing = self.storing.as_mut().ok_or(Failure::Unavailable)?;
        if storing.pending.is_some() {
            return Err(Failure::Unavailable);
        }
        let invalid = |error: &dyn std::fmt::Display| Failure::Invalid(error.to_string());
        match record.body {
            Some(record::Body::Entry(entry)) => {
                let entry = section::Entry::from_record(entry).map_err(|error| invalid(&error))?;
                storing
                    .fold
                    .check(&entry)
                    .map_err(|error| invalid(&error))?;
                let encoded = postcard::experimental::serialized_size(&entry)
                    .map_err(|error| Self::unavailable(StorageError::new(error)))?;
                storing.bytes = storing.bytes.saturating_add(encoded as u64);
                storing.batch.entries.push(entry);
                if storing.bytes >= self.batching.batch_bytes {
                    storing.end_batch(None);
                }
            }
            Some(record::Body::SectionEnd(end)) => {
                let end = Section::from_record(end).map_err(|error| invalid(&error))?;
                if end != storing.section || storing.fold.end() != end.end {
                    return Err(Failure::Invalid(format!(
                        "the section does not end at the LSN and topic chain it names, LSN {}",
                        storing.section.end.lsn.0
                    )));
                }
                storing.end_batch(Some(end.end));
            }
            _ => return Err(Failure::Invalid("a record out of place".into())),
        }
        Ok(())
    }

    /// Hands over the batch that ended last once the handover has room,
    /// after removing those the ingest worker stored, and returns where the
    /// section being stored stands.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::Refused`], giving the section up, if the ingest
    /// worker refused a batch of it, and [`Failure::Unavailable`] if no
    /// section is being stored or the handover fails.
    pub fn poll(&mut self) -> Result<Handing, Failure> {
        let storing = self.storing.as_mut().ok_or(Failure::Unavailable)?;
        if storing.pending.is_none() && storing.last.is_none() {
            return Ok(Handing::Open);
        }
        let handing = storing.hand_over(&mut *self.handover, self.batching);
        match &handing {
            Ok(Handing::Stored) => {
                info!(topic = ?storing.section.topic, "stored a section");
                self.storing = None;
            }
            Err(Failure::Refused(_)) => self.abandon(),
            _ => {}
        }
        handing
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
        self.abandon();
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
        let live = self.seen.topic(topic).is_some_and(Topic::is_live);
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
        let log = self.log(topic)?;
        let end = match (operation, log) {
            (Operation::Archiving { id, .. }, Some(log)) => {
                match log.stopped().map_err(Self::unavailable)? {
                    Some(stopped) if stopped.operation == id => stopped.end,
                    _ => return Err(Failure::EndPending),
                }
            }
            (Operation::Archiving { .. }, None) => return Err(Failure::EndPending),
            (_, Some(log)) => LogRead::end(log).map_err(Self::unavailable)?,
            (_, None) => End::start(topic),
        };
        Ok(BackupAnswer::End(end))
    }

    /// Hands `record` the entries of `topic` after `after` up to `upto`, at
    /// most [`Self::READ_BYTES`] of them.
    fn read(
        &mut self,
        topic: TopicId,
        after: Lsn,
        upto: Lsn,
        record: &mut dyn FnMut(Record),
    ) -> Result<BackupAnswer, Failure> {
        let Some(log) = self.log(topic)? else {
            return Ok(BackupAnswer::Read { stopped: after });
        };
        let wanted = usize::try_from(upto.0.saturating_sub(after.0)).unwrap_or(usize::MAX);
        let limit = ReadLimit {
            entries: wanted,
            bytes: Self::READ_BYTES,
        };
        let entries = log.read(after.next(), limit).map_err(Self::unavailable)?;
        let stopped = entries.last().map_or(after, |entry| entry.lsn);
        for entry in entries {
            record(Record {
                body: Some(record::Body::Entry(
                    section::Entry::from(entry).into_record(),
                )),
            });
        }
        Ok(BackupAnswer::Read { stopped })
    }

    /// Returns the log of `topic`, failing as unavailable for a topic
    /// unarchived without one, which no backup or archiving may take as
    /// empty.
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, Failure> {
        let log = self.readers.log(topic).map_err(Self::unavailable)?;
        if log.is_none() && self.seen.topic(topic).and_then(Topic::unarchived).is_some() {
            error!(?topic, "the unarchived topic has no log");
            return Err(Failure::Unavailable);
        }
        Ok(log)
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
    fn hand_over(
        &mut self,
        handover: &mut dyn Handover,
        batching: Batching,
    ) -> Result<Handing, Failure> {
        let unavailable = Backup::unavailable;
        let (operation, topic) = (self.batch.operation, self.section.topic);
        match handover
            .outcome(operation, Some(topic))
            .map_err(unavailable)?
        {
            Some(Outcome::Stored { number, .. }) => {
                handover
                    .remove(operation, topic, number)
                    .map_err(unavailable)?;
                self.stored = Some(number);
            }
            Some(Outcome::Refused { reason, .. }) => return Err(Failure::Refused(reason)),
            _ => {}
        }
        if let Some(batch) = &self.pending {
            let waiting = handover.waiting().map_err(unavailable)?;
            if waiting >= batching.incoming_bytes {
                return Ok(Handing::Waiting {
                    stored: self.stored,
                });
            }
            handover.put(batch).map_err(unavailable)?;
            self.pending = None;
        }
        Ok(match self.last {
            Some(last) if self.stored >= Some(last) => Handing::Stored,
            Some(_) => Handing::Waiting {
                stored: self.stored,
            },
            None => Handing::Open,
        })
    }

    /// Ends the batch being filled, ending the section with it if `end`, and
    /// starts the next.
    fn end_batch(&mut self, end: Option<End>) {
        let next = Batch {
            operation: self.batch.operation,
            topic: self.batch.topic,
            number: self.batch.number + 1,
            after: self.fold.end(),
            entries: Vec::new(),
            end: None,
        };
        let mut ended = std::mem::replace(&mut self.batch, next);
        if end.is_some() {
            self.last = Some(ended.number);
        }
        ended.end = end;
        self.bytes = 0;
        self.pending = Some(ended);
    }
}
