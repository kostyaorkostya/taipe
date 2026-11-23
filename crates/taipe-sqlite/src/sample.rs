use taipe_core::log::{Kept, Sampling, TrainError, Trainable, Trained};

pub struct Sample {
    bytes: Vec<u8>,
    sizes: Vec<usize>,
    sampling: Sampling,
    trainable: Trainable,
}

impl Sample {
    /// A dictionary's share of its log's trainable bytes, so that a small
    /// topic does not store more dictionary than it saves.
    const DICTIONARY_SHARE: u64 = 32;
    const SMALLEST_DICTIONARY: usize = 16 << 10;
    const LARGEST_DICTIONARY: usize = taipe_core::log::Dictionary::LARGEST;

    pub fn new(budget: u64, trainable: Trainable) -> Self {
        let capacity = usize::try_from(budget.min(trainable.bytes)).unwrap_or(0);
        Self {
            bytes: Vec::with_capacity(capacity),
            sizes: Vec::new(),
            sampling: Sampling::new(budget),
            trainable,
        }
    }

    pub fn is_full(&self) -> bool {
        self.sampling.is_full()
    }

    pub fn push(&mut self, kept: &Kept) {
        let taken = self.sampling.take(kept);
        if let Kept::Whole(bytes) = kept
            && taken > 0
        {
            let taken = usize::try_from(taken).expect("no more than the line's length");
            self.bytes.extend_from_slice(&bytes[..taken]);
            self.sizes.push(taken);
        }
    }

    pub fn train(self) -> Result<(Vec<u8>, Trained), TrainError> {
        let sampling = self.sampling.check()?;
        let capacity = usize::try_from(self.trainable.bytes / Self::DICTIONARY_SHARE)
            .unwrap_or(usize::MAX)
            .clamp(Self::SMALLEST_DICTIONARY, Self::LARGEST_DICTIONARY);
        let dictionary = zstd::dict::from_continuous(&self.bytes, &self.sizes, capacity)
            .map_err(|error| TrainError::Failed(error.into()))?;
        let trained = sampling.trained(self.trainable, dictionary.len() as u64);
        Ok((dictionary, trained))
    }
}
