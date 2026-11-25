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
    const FIRST: u64 = 256 << 10;
    const GAP: u64 = 32 << 20;
    const GROWTH: u64 = 3;

    #[must_use]
    pub fn since_trained(self) -> u64 {
        self.bytes.saturating_sub(self.trained)
    }

    /// Whether the log is due to train, given the trainable bytes its last
    /// training failed at, if it failed: a log that trained, or failed to,
    /// at some size is due again at four times it, at least 256 KiB and at
    /// most 32 MiB later.
    #[must_use]
    pub fn is_due(self, failed_at: Option<u64>) -> bool {
        self.since_trained() >= Self::threshold(self.trained)
            && failed_at
                .is_none_or(|failed| self.bytes.saturating_sub(failed) >= Self::threshold(failed))
    }

    /// A mature topic gains little from retraining.
    fn threshold(at: u64) -> u64 {
        at.saturating_mul(Self::GROWTH)
            .clamp(Self::FIRST, Self::GAP)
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

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;

    fn trainable(bytes: u64, trained: u64) -> Trainable {
        Trainable { bytes, trained }
    }

    #[test]
    fn a_log_is_first_due_at_256_kib() {
        assert!(!trainable(256 * KIB - 1, 0).is_due(None));
        assert!(trainable(256 * KIB, 0).is_due(None));
    }

    #[test]
    fn a_log_is_due_again_at_four_times_its_last_training_then_every_32_mib() {
        for (trained, gap) in [(MIB, 3 * MIB), (16 * MIB, 32 * MIB), (GIB, 32 * MIB)] {
            assert!(!trainable(trained + gap - 1, trained).is_due(None));
            assert!(trainable(trained + gap, trained).is_due(None));
        }
    }

    #[test]
    fn a_log_whose_training_failed_is_due_once_it_grew_as_much_again() {
        for (failed, gap) in [(300 * KIB, 900 * KIB), (MIB, 3 * MIB), (GIB, 32 * MIB)] {
            assert!(!trainable(failed + gap - 1, 0).is_due(Some(failed)));
            assert!(trainable(failed + gap, 0).is_due(Some(failed)));
        }
    }

    #[test]
    fn a_failure_does_not_make_a_log_due_before_its_growth_since_training() {
        assert!(!trainable(3 * MIB, MIB).is_due(Some(0)));
    }

    #[test]
    fn a_log_holding_fewer_bytes_than_its_failed_training_is_not_due() {
        assert!(!trainable(MIB, 0).is_due(Some(2 * MIB)));
    }
}
