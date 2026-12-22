//! The backup server's role: answers the backup socket's requests for the
//! operation in progress, reading the logs and the registry, and stores
//! what a restore or an unarchiving sends by calls to the ingest worker.

mod connection;
mod in_flight;
mod store;

use taipe_backup::Convert;
use taipe_core::log::section::{self, Section};
use taipe_core::log::{End, LogRead, Lsn, ReadLimit, StorageError, TopicId};
use taipe_core::registry::{Operation, OperationId, Registry, RegistryRead, Topic};
use taipe_core::search::Readers;
use taipe_proto::backup::v1::{Record, record};
use taipe_wire::backup::{BackupAnswer, Failure};
use tracing::error;

use crate::ingest::backup::{Request, Store};

pub use connection::{Connection, Next};
pub use in_flight::{Answer, Channel, InFlight, RequestId};
pub use store::{Finishing, Storing};

/// Answers backup requests from `readers` and the operation `registry`
/// holds in progress, and admits the stores and finishes it calls the
/// ingest worker for.
pub struct Backup<'a> {
    readers: &'a mut dyn Readers,
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
}

/// How the backup server cuts a section it stores into store calls, and how
/// many bytes of calls it lets wait for the ingest worker.
#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batching {
    /// Bytes of an encoded store call within which a batch ends.
    #[serde(default = "Batching::default_batch_bytes")]
    pub batch_bytes: u64,
    /// At most this many bytes of encoded calls handed to the channel and
    /// not yet answered.
    #[serde(default = "Batching::default_in_flight_bytes")]
    pub in_flight_bytes: u64,
}

impl Batching {
    fn default_batch_bytes() -> u64 {
        1 << 20
    }

    fn default_in_flight_bytes() -> u64 {
        4 << 20
    }

    /// Returns how many calls may be unanswered at once.
    #[must_use]
    pub fn max_calls(&self) -> usize {
        usize::try_from(self.in_flight_bytes / self.batch_bytes)
            .unwrap_or(usize::MAX)
            .saturating_add(1)
    }

    /// Returns the bytes of the longest store call, as
    /// [`InFlight::encoded_len`] counts them, when an entry takes at most
    /// `longest_entry` bytes encoded: one of `batch_bytes`, or one that
    /// opens a section with a single entry.
    #[must_use]
    pub fn longest_call(&self, longest_entry: u64) -> u64 {
        let topic = TopicId([u8::MAX; 16]);
        let opens = Section {
            topic,
            end: End {
                lsn: Lsn(u64::MAX),
                ..End::start(topic)
            },
        };
        let empty = Request::Store(Store {
            operation: OperationId([u8::MAX; 16]),
            opens: Some(opens),
            entries: Vec::new(),
            ends: true,
        });
        self.batch_bytes
            .max(InFlight::encoded_len(&empty).saturating_add(longest_entry))
    }
}

impl Default for Batching {
    fn default() -> Self {
        Self {
            batch_bytes: Self::default_batch_bytes(),
            in_flight_bytes: Self::default_in_flight_bytes(),
        }
    }
}

impl<'a> Backup<'a> {
    /// Bytes the entries of one read keep at most, beyond the entry that
    /// passes them.
    pub const READ_BYTES: u64 = 4 << 20;

    /// Entries one read answers with at most.
    pub const READ_ENTRIES: usize = 8 << 10;

    pub fn new(readers: &'a mut dyn Readers, registry: &'a mut dyn RegistryRead) -> Self {
        Self {
            readers,
            registry,
            seen: Registry::default(),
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

    /// Admits a store of `section` for `operation`: an unarchiving of the
    /// section's topic, ending where the registry recorded, or a restore of
    /// a topic the registry marks live.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] if the operation in progress is
    /// not `operation` or does not store `section`, [`Failure::Invalid`] if
    /// the section does not end where the registry recorded, and
    /// [`Failure::Unavailable`] if the registry cannot be read.
    pub fn admit_store(&mut self, operation: OperationId, section: Section) -> Result<(), Failure> {
        match self.operation(operation)? {
            Operation::Unarchiving { topic, end, .. } if topic == section.topic => {
                if end != section.end {
                    return Err(Failure::Invalid(format!(
                        "the section ends at LSN {}, not at the LSN and topic chain the topic \
                         was archived at, LSN {}",
                        section.end.lsn.0, end.lsn.0
                    )));
                }
                Ok(())
            }
            Operation::Restore { .. }
                if self.seen.topic(section.topic).is_some_and(Topic::is_live) =>
            {
                Ok(())
            }
            _ => Err(Failure::NoSuchOperation),
        }
    }

    /// Admits finishing the restore `operation`.
    ///
    /// # Errors
    ///
    /// Returns [`Failure::NoSuchOperation`] unless a restore with the id
    /// `operation` is in progress, and [`Failure::Unavailable`] if the
    /// registry cannot be read.
    pub fn admit_finish(&mut self, operation: OperationId) -> Result<(), Failure> {
        match self.operation(operation)? {
            Operation::Restore { .. } => Ok(()),
            _ => Err(Failure::NoSuchOperation),
        }
    }

    /// Reads the registry again if it changed, and returns whether it could.
    pub fn read_registry(&mut self) -> bool {
        match self.registry.refresh() {
            Ok(refreshed) => {
                if let Some(seen) = refreshed {
                    self.seen = seen;
                }
                true
            }
            Err(_) => false,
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
    /// most [`Self::READ_ENTRIES`] of them and [`Self::READ_BYTES`] of what
    /// they keep.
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
            entries: wanted.min(Self::READ_ENTRIES),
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
