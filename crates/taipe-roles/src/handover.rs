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
/// What the ingest worker recorded of an operation's batches, which the
/// backup server and the admin server read.
pub trait Outcomes {
    /// Returns the outcome last recorded for `operation` and `topic`, or of
    /// finishing if `topic` is `None`.
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError>;
}

pub trait Handover: Outcomes {
    /// # Errors
    ///
    /// Returns [`StorageError`] if the batch cannot be put whole.
    fn put(&mut self, batch: &Batch) -> Result<(), StorageError>;

    /// Asks the ingest worker to finish the restore `operation`.
    fn put_finish(&mut self, operation: OperationId) -> Result<(), StorageError>;

    /// Returns the bytes of what waits for the ingest worker.
    fn waiting(&self) -> Result<u64, StorageError>;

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
pub trait Batches: Outcomes {
    /// Returns what waits, in order.
    fn list(&self) -> Result<Vec<Handed>, StorageError>;

    /// Returns the batch `handed` names, or `None` if it is gone.
    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError>;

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

impl Outcomes for MemoryHandover {
    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        Ok(self.shared().outcomes.get(&(operation, topic)).cloned())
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

/// What every implementation of both sides of the handover does, run
/// against each through [`handover_conformance!`](crate::handover_conformance).
#[cfg(any(test, feature = "conformance"))]
pub mod conformance {
    use taipe_core::log::{End, TopicId};
    use taipe_core::registry::OperationId;

    use super::{Batch, Batches, Handed, Handover, Outcome};

    /// Both sides of a handover, as one value.
    pub trait Both: Handover + Batches {}

    impl<T: Handover + Batches> Both for T {}

    const OPERATION: OperationId = OperationId([7; 16]);
    const OTHER_OPERATION: OperationId = OperationId([8; 16]);
    const TOPIC: TopicId = TopicId([1; 16]);
    const OTHER: TopicId = TopicId([2; 16]);

    fn batch(operation: OperationId, topic: TopicId, number: u64) -> Batch {
        Batch {
            operation,
            topic,
            number,
            after: End::start(topic),
            dictionary: None,
            entries: Vec::new(),
            end: None,
        }
    }

    fn numbered(operation: OperationId, topic: TopicId, number: u64) -> Handed {
        Handed::Batch {
            operation,
            topic,
            number,
        }
    }

    /// # Panics
    ///
    /// If the handover differs.
    pub fn batches_are_listed_in_order_and_read_back_whole(handover: &mut dyn Both) {
        assert_eq!(handover.waiting().unwrap(), 0);
        for (topic, number) in [(OTHER, 0), (TOPIC, 17), (TOPIC, 2)] {
            handover.put(&batch(OPERATION, topic, number)).unwrap();
        }
        handover.put_finish(OPERATION).unwrap();
        let listed = handover.list().unwrap();
        assert_eq!(
            listed,
            [
                numbered(OPERATION, TOPIC, 2),
                numbered(OPERATION, TOPIC, 17),
                numbered(OPERATION, OTHER, 0),
                Handed::Finish {
                    operation: OPERATION
                },
            ]
        );
        assert_eq!(
            handover.read(listed[1]).unwrap(),
            Some(batch(OPERATION, TOPIC, 17))
        );
        assert_eq!(handover.read(listed[3]).unwrap(), None);
        assert_eq!(handover.read(numbered(OPERATION, TOPIC, 3)).unwrap(), None);
        assert!(handover.waiting().unwrap() > 0);
        handover.clear().unwrap();
        assert_eq!(handover.list().unwrap(), []);
        assert_eq!(handover.waiting().unwrap(), 0);
    }

    /// # Panics
    ///
    /// If the handover differs.
    pub fn removing_takes_the_batches_stored_and_those_of_other_operations(
        handover: &mut dyn Both,
    ) {
        for (operation, topic, number) in [
            (OPERATION, TOPIC, 0),
            (OPERATION, TOPIC, 1),
            (OPERATION, TOPIC, 2),
            (OPERATION, OTHER, 0),
            (OTHER_OPERATION, TOPIC, 0),
        ] {
            handover.put(&batch(operation, topic, number)).unwrap();
        }
        handover.put_finish(OPERATION).unwrap();
        handover.put_finish(OTHER_OPERATION).unwrap();
        Handover::remove(handover, OPERATION, TOPIC, 1).unwrap();
        assert_eq!(
            handover.list().unwrap(),
            [
                numbered(OPERATION, TOPIC, 2),
                numbered(OPERATION, OTHER, 0),
                Handed::Finish {
                    operation: OPERATION
                },
            ]
        );
    }

    /// # Panics
    ///
    /// If the handover differs.
    pub fn outcomes_replace_the_one_before_and_go_with_their_operation(handover: &mut dyn Both) {
        assert_eq!(handover.outcome(OPERATION, Some(TOPIC)).unwrap(), None);
        for number in [0, 1] {
            let stored = Outcome::Stored { number, end: None };
            handover.record(OPERATION, Some(TOPIC), &stored).unwrap();
        }
        handover
            .record(OPERATION, None, &Outcome::Finished)
            .unwrap();
        let other = Outcome::Stored {
            number: 5,
            end: None,
        };
        handover
            .record(OTHER_OPERATION, Some(OTHER), &other)
            .unwrap();
        assert_eq!(
            handover.outcome(OPERATION, Some(TOPIC)).unwrap(),
            Some(Outcome::Stored {
                number: 1,
                end: None
            })
        );
        assert_eq!(
            handover.outcome(OPERATION, None).unwrap(),
            Some(Outcome::Finished)
        );
        handover.remove_outcomes(Some(OPERATION)).unwrap();
        assert_eq!(
            handover.outcome(OTHER_OPERATION, Some(OTHER)).unwrap(),
            None
        );
        assert!(handover.outcome(OPERATION, None).unwrap().is_some());
        handover.remove_outcomes(None).unwrap();
        assert_eq!(handover.outcome(OPERATION, None).unwrap(), None);
    }
}

/// Runs every case of [`conformance`] against a fresh handover from
/// `$make`, which returns a guard to hold while the case runs and the
/// handover.
#[cfg(any(test, feature = "conformance"))]
#[macro_export]
macro_rules! handover_conformance {
    ($make:expr) => {
        $crate::handover_conformance!(
            $make;
            batches_are_listed_in_order_and_read_back_whole,
            removing_takes_the_batches_stored_and_those_of_other_operations,
            outcomes_replace_the_one_before_and_go_with_their_operation,
        );
    };
    ($make:expr; $($case:ident),* $(,)?) => {
        $(
            #[test]
            fn $case() {
                let (_guard, mut handover) = $make();
                $crate::handover::conformance::$case(&mut handover);
            }
        )*
    };
}

#[cfg(test)]
mod tests {
    use super::MemoryHandover;

    crate::handover_conformance!(|| ((), MemoryHandover::default()));
}
