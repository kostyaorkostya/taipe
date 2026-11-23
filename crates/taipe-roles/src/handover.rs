//! What the backup server hands the ingest worker for a restore or an
//! unarchiving to store, and what the worker answers: batches of a
//! section's entries, and outcomes. Neither sends the other a message: the
//! backup server writes the batches, and the worker writes the outcomes.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};
use taipe_core::log::section;
use taipe_core::log::{End, StorageError, TopicId};
use taipe_core::registry::OperationId;

/// Part of a section, in the section's order: at most one dictionary, then
/// entries. The last batch of a section names the section's end.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Batch {
    pub operation: OperationId,
    pub topic: TopicId,
    /// Counted from 0 in the section's order.
    pub number: u64,
    /// Where the log ends before the batch, which it continues.
    pub after: End,
    pub dictionary: Option<section::Dictionary>,
    pub entries: Vec<section::Entry>,
    /// The section's end, in its last batch.
    pub end: Option<End>,
}

/// What the ingest worker did with a topic's batches, or with finishing a
/// restore, which has no topic.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Outcome {
    /// Every batch up to the one numbered `number` is stored, and with the
    /// last of a section the section, which ends at `end`.
    Stored {
        number: u64,
        end: Option<End>,
    },
    Refused {
        number: u64,
        reason: String,
    },
    Finished,
    FinishRefused {
        reason: String,
    },
}

/// What waits in the handover for the ingest worker: a batch of a topic, or
/// finishing a restore.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Handed {
    Batch {
        operation: OperationId,
        topic: TopicId,
        number: u64,
    },
    Finish {
        operation: OperationId,
    },
}

/// The backup server's side of the handover: it puts batches and reads the
/// ingest worker's outcomes.
pub trait Handover {
    /// # Errors
    ///
    /// Returns [`StorageError`] if the batch cannot be put whole.
    fn put(&mut self, batch: &Batch) -> Result<(), StorageError>;

    /// Asks the ingest worker to finish the restore `operation`.
    fn put_finish(&mut self, operation: OperationId) -> Result<(), StorageError>;

    /// Returns the bytes of what waits for the ingest worker.
    fn waiting(&self) -> Result<u64, StorageError>;

    /// Returns the outcome of `topic`'s batches, or of finishing if `None`,
    /// for `operation`.
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError>;

    /// Removes the batches of `operation` and `topic` numbered up to `upto`,
    /// and everything of any other operation.
    fn remove(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        upto: u64,
    ) -> Result<(), StorageError>;

    /// Removes everything that waits.
    fn clear(&mut self) -> Result<(), StorageError>;
}

/// The ingest worker's side of the handover: it takes what waits and
/// records outcomes.
pub trait Batches {
    /// Returns what waits, in order.
    fn list(&self) -> Result<Vec<Handed>, StorageError>;

    /// Returns the batch `handed` names, or `None` if it is gone.
    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError>;

    /// Returns the outcome last recorded for `operation` and `topic`.
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError>;

    /// Records `outcome` for `operation` and `topic`, in place of the one
    /// before.
    fn record(
        &mut self,
        operation: OperationId,
        topic: Option<TopicId>,
        outcome: &Outcome,
    ) -> Result<(), StorageError>;

    /// Removes the outcomes of every operation but `keep`.
    fn remove_outcomes(&mut self, keep: Option<OperationId>) -> Result<(), StorageError>;
}

/// Reference implementation of both sides of the handover, sharing one
/// state between its clones.
#[derive(Clone, Debug, Default)]
pub struct MemoryHandover {
    shared: Arc<Mutex<Shared>>,
}

#[derive(Debug, Default)]
struct Shared {
    handed: BTreeMap<Handed, Option<Batch>>,
    outcomes: BTreeMap<(OperationId, Option<TopicId>), Outcome>,
}

impl MemoryHandover {
    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the bytes `batch` takes encoded, as a batch is held.
    ///
    /// # Panics
    ///
    /// Never: a batch encodes.
    #[must_use]
    pub fn encoded_len(batch: &Batch) -> u64 {
        postcard::to_allocvec(batch).expect("a batch encodes").len() as u64
    }
}

impl Handover for MemoryHandover {
    fn put(&mut self, batch: &Batch) -> Result<(), StorageError> {
        let handed = Handed::Batch {
            operation: batch.operation,
            topic: batch.topic,
            number: batch.number,
        };
        self.shared().handed.insert(handed, Some(batch.clone()));
        Ok(())
    }

    fn put_finish(&mut self, operation: OperationId) -> Result<(), StorageError> {
        self.shared()
            .handed
            .insert(Handed::Finish { operation }, None);
        Ok(())
    }

    fn waiting(&self) -> Result<u64, StorageError> {
        Ok(self
            .shared()
            .handed
            .values()
            .flatten()
            .map(Self::encoded_len)
            .sum())
    }

    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        Ok(self.shared().outcomes.get(&(operation, topic)).cloned())
    }

    fn remove(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        upto: u64,
    ) -> Result<(), StorageError> {
        self.shared().handed.retain(|handed, _| match *handed {
            Handed::Batch {
                operation: of,
                topic: from,
                number,
            } => of == operation && !(from == topic && number <= upto),
            Handed::Finish { operation: of } => of == operation,
        });
        Ok(())
    }

    fn clear(&mut self) -> Result<(), StorageError> {
        self.shared().handed.clear();
        Ok(())
    }
}

impl Batches for MemoryHandover {
    fn list(&self) -> Result<Vec<Handed>, StorageError> {
        Ok(self.shared().handed.keys().copied().collect())
    }

    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError> {
        Ok(self.shared().handed.get(&handed).cloned().flatten())
    }

    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        Handover::outcome(self, operation, topic)
    }

    fn record(
        &mut self,
        operation: OperationId,
        topic: Option<TopicId>,
        outcome: &Outcome,
    ) -> Result<(), StorageError> {
        self.shared()
            .outcomes
            .insert((operation, topic), outcome.clone());
        Ok(())
    }

    fn remove_outcomes(&mut self, keep: Option<OperationId>) -> Result<(), StorageError> {
        self.shared()
            .outcomes
            .retain(|(operation, _), _| Some(*operation) == keep);
        Ok(())
    }
}
