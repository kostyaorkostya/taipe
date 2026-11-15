use std::error::Error;

use super::{Kept, StorageError};

/// A log's trainable bytes: [`Kept::trainable`] of every entry it holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Trainable {
    pub bytes: u64,
    /// The trainable bytes when the log last trained, or 0 if it never has.
    pub trained: u64,
}

impl Trainable {
    #[must_use]
    pub fn since_trained(self) -> u64 {
        self.bytes.saturating_sub(self.trained)
    }

    /// Whether a training asked on the log last trained at `trained` goes
    /// ahead: not on stale numbers, nor with nothing appended since.
    #[must_use]
    pub fn trains_at(self, trained: u64) -> bool {
        self.trained == trained && self.since_trained() > 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Trained {
    /// The log's [`Trainable::trained`] from now on.
    pub trained: u64,
    pub entries: u64,
    pub sample: u64,
    pub size: u64,
}

/// What a training samples: the start of each of the newest whole entries,
/// up to a budget.
#[derive(Clone, Copy, Debug)]
pub struct Sampling {
    budget: u64,
    bytes: u64,
    entries: u64,
}

impl Sampling {
    /// zstd 1.5.7's trainer divides by zero on a few bytes of samples
    /// (`FASTCOVER_ctx_init`) and needs seven of them, so smaller samples are
    /// refused.
    pub const MINIMUM_BYTES: u64 = 64 << 10;
    pub const MINIMUM_ENTRIES: u64 = 7;

    #[must_use]
    pub fn new(budget: u64) -> Self {
        Self {
            budget,
            bytes: 0,
            entries: 0,
        }
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.bytes >= self.budget
    }

    /// Returns how many bytes from the start of `kept`, the next newest
    /// entry, the sample takes.
    pub fn take(&mut self, kept: &Kept) -> u64 {
        let taken = kept.trainable().min(self.budget.saturating_sub(self.bytes));
        if taken > 0 {
            self.bytes += taken;
            self.entries += 1;
        }
        taken
    }

    /// # Errors
    ///
    /// Returns [`TrainError::TooSmall`] if the sample is under
    /// [`Self::MINIMUM_BYTES`] or [`Self::MINIMUM_ENTRIES`].
    pub fn check(self) -> Result<Self, TrainError> {
        if self.bytes < Self::MINIMUM_BYTES || self.entries < Self::MINIMUM_ENTRIES {
            return Err(TrainError::TooSmall {
                bytes: self.bytes,
                entries: self.entries,
            });
        }
        Ok(self)
    }

    #[must_use]
    pub fn trained(self, trainable: Trainable, size: u64) -> Trained {
        Trained {
            trained: trainable.bytes,
            entries: self.entries,
            sample: self.bytes,
            size,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TrainError {
    #[error("a sample of {bytes} bytes in {entries} entries is too small")]
    TooSmall { bytes: u64, entries: u64 },
    #[error("training failed: {0}")]
    Failed(#[source] Box<dyn Error + Send + Sync>),
    #[error(transparent)]
    Storage(#[from] StorageError),
}
