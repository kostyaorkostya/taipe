//! The backup server's role: answers the backup socket's requests for the
//! operation in progress, reading the logs and the registry.

use taipe_backup::Convert;
use taipe_core::log::section;
use taipe_core::log::{End, LogRead, Lsn, ReadLimit, StorageError, TopicId};
use taipe_core::registry::{Operation, OperationId, Registry, RegistryRead, TopicState};
use taipe_core::search::Readers;
use taipe_proto::backup::v1::{Record, record};
use taipe_wire::backup::{BackupAnswer, BackupRequest, Failure};
use tracing::error;

/// Answers backup requests from `readers` and the operation `registry`
/// holds in progress.
pub struct Backup<'a> {
    readers: &'a mut dyn Readers,
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
}

impl<'a> Backup<'a> {
    /// Bytes of entries one read answers with at most, beyond the entry that
    /// passes them.
    pub const READ_BYTES: u64 = 4 << 20;

    pub fn new(readers: &'a mut dyn Readers, registry: &'a mut dyn RegistryRead) -> Self {
        Self {
            readers,
            registry,
            seen: Registry::default(),
        }
    }

    /// Carries out `request`, which names `operation`, handing each record a
    /// read yields to `record` before the answer.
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
        error!(%error, "cannot read a log");
        Failure::Unavailable
    }
}
