use std::error::Error;

use super::StorageError;

/// A log's or an index's trainable bytes: what each entry
/// ([`Kept::trainable`](super::Kept::trainable)) or doc
/// ([`Doc::trainable`](crate::index::Doc::trainable)) it holds adds.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Trainable {
    pub bytes: u64,
    /// The trainable bytes the newest dictionary was trained at, or 0 if
    /// there is none.
    pub trained: u64,
}

/// When a log or an index is due to train: first at `first` trainable
/// bytes, then once they grew by `growth` times what they were at the last
/// training, at least `first` and at most `gap` later.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Thresholds {
    pub first: u64,
    pub growth: u64,
    pub gap: u64,
}

impl Thresholds {
    pub const LOG: Self = Self {
        first: 256 << 10,
        growth: 3,
        gap: 32 << 20,
    };

    /// A doc's text is about a third of the line it is parsed from.
    pub const INDEX: Self = Self {
        first: Self::LOG.first / 3,
        growth: Self::LOG.growth,
        gap: Self::LOG.gap / 3,
    };

    /// A mature topic gains little from retraining.
    fn after(self, at: u64) -> u64 {
        at.saturating_mul(self.growth).clamp(self.first, self.gap)
    }
}

impl Trainable {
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
        self.is_due_by(Thresholds::LOG, failed_at)
    }

    /// Whether a log or an index is due to train by `thresholds`, given the
    /// trainable bytes its last training failed at, if it failed.
    #[must_use]
    pub fn is_due_by(self, thresholds: Thresholds, failed_at: Option<u64>) -> bool {
        self.since_trained() >= thresholds.after(self.trained)
            && failed_at
                .is_none_or(|failed| self.bytes.saturating_sub(failed) >= thresholds.after(failed))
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
    /// The log's or index's [`Trainable::trained`] from now on.
    pub trained: u64,
    pub items: u64,
    pub sample: u64,
    pub size: u64,
}

/// What a training samples: the start of each of the newest entries or
/// docs, as much of each as it adds to the trainable bytes, up to a budget.
#[derive(Clone, Copy, Debug)]
pub struct Sampling {
    budget: u64,
    bytes: u64,
    items: u64,
}

impl Sampling {
    /// zstd 1.5.7's trainer divides by zero on a few bytes of samples
    /// (`FASTCOVER_ctx_init`) and needs seven of them, so smaller samples are
    /// refused.
    pub const MINIMUM_BYTES: u64 = 64 << 10;
    pub const MINIMUM_ITEMS: u64 = 7;
    /// The budget a log's or an index's training is scheduled with.
    pub const BUDGET: u64 = 2 << 20;

    #[must_use]
    pub fn new(budget: u64) -> Self {
        Self {
            budget,
            bytes: 0,
            items: 0,
        }
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.bytes >= self.budget
    }

    /// Returns how many bytes from the start of the next newest entry or
    /// doc, which adds `trainable` bytes, the sample takes.
    pub fn take(&mut self, trainable: u64) -> u64 {
        let taken = trainable.min(self.budget.saturating_sub(self.bytes));
        if taken > 0 {
            self.bytes += taken;
            self.items += 1;
        }
        taken
    }

    /// # Errors
    ///
    /// Returns [`TrainError::TooSmall`] if the sample is under
    /// [`Self::MINIMUM_BYTES`] or [`Self::MINIMUM_ITEMS`].
    pub fn check(self) -> Result<Self, TrainError> {
        if self.bytes < Self::MINIMUM_BYTES || self.items < Self::MINIMUM_ITEMS {
            return Err(TrainError::TooSmall {
                bytes: self.bytes,
                items: self.items,
            });
        }
        Ok(self)
    }

    #[must_use]
    pub fn trained(self, trainable: Trainable, size: u64) -> Trained {
        Trained {
            trained: trainable.bytes,
            items: self.items,
            sample: self.bytes,
            size,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TrainError {
    #[error("a sample of {bytes} bytes in {items} entries or docs is too small")]
    TooSmall { bytes: u64, items: u64 },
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

    #[test]
    fn an_index_is_due_at_a_third_of_a_log_s_thresholds() {
        let index = Thresholds::INDEX;
        assert_eq!(index.first, 87_381);
        assert!(index.first >= Sampling::MINIMUM_BYTES);
        assert!(!trainable(index.first - 1, 0).is_due_by(index, None));
        assert!(trainable(index.first, 0).is_due_by(index, None));
        for (trained, gap) in [(MIB, 3 * MIB), (16 * MIB, 32 * MIB / 3)] {
            assert!(!trainable(trained + gap - 1, trained).is_due_by(index, None));
            assert!(trainable(trained + gap, trained).is_due_by(index, None));
        }
        assert!(!trainable(3 * MIB, 0).is_due_by(index, Some(MIB)));
        assert!(trainable(4 * MIB, 0).is_due_by(index, Some(MIB)));
    }

    #[test]
    fn a_sample_takes_what_each_adds_until_its_budget() {
        let mut sampling = Sampling::new(100);
        assert_eq!(sampling.take(0), 0);
        assert_eq!(sampling.take(60), 60);
        assert_eq!(sampling.take(60), 40);
        assert!(sampling.is_full());
        assert_eq!(sampling.take(60), 0);
        assert_eq!((sampling.bytes, sampling.items), (100, 2));
    }
}
