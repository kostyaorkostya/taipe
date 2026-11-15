use std::io;

use taipe_core::log::{Kept, Sampling, TrainError, Trainable, Trained};

pub struct Sample {
    bytes: Vec<u8>,
    sizes: Vec<usize>,
    sampling: Sampling,
}

impl Sample {
    /// A dictionary's share of its log's trainable bytes, so that a small
    /// topic does not store more dictionary than it saves.
    const DICTIONARY_SHARE: u64 = 32;
    const SMALLEST_DICTIONARY: u64 = 16 << 10;
    const LARGEST_DICTIONARY: u64 = 112 << 10;

    pub fn new(budget: u64, trainable: Trainable) -> io::Result<Self> {
        let capacity = usize::try_from(budget.min(trainable.bytes)).map_err(io::Error::other)?;
        Ok(Self {
            bytes: Vec::with_capacity(capacity),
            sizes: Vec::new(),
            sampling: Sampling::new(budget),
        })
    }

    pub fn is_full(&self) -> bool {
        self.sampling.is_full()
    }

    pub fn push(&mut self, kept: &Kept) {
        let taken = self.sampling.take(kept);
        if let (Kept::Whole(bytes), Ok(taken @ 1..)) = (kept, usize::try_from(taken)) {
            self.bytes.extend_from_slice(&bytes[..taken]);
            self.sizes.push(taken);
        }
    }

    pub fn train(self, trainable: Trainable) -> Result<(Vec<u8>, Trained), TrainError> {
        let sampling = self.sampling.check()?;
        let capacity = (trainable.bytes / Self::DICTIONARY_SHARE)
            .clamp(Self::SMALLEST_DICTIONARY, Self::LARGEST_DICTIONARY);
        let dictionary = usize::try_from(capacity)
            .map_err(io::Error::other)
            .and_then(|capacity| zstd::dict::from_continuous(&self.bytes, &self.sizes, capacity))
            .map_err(|error| TrainError::Failed(error.into()))?;
        let trained = sampling.trained(trainable, dictionary.len() as u64);
        Ok((dictionary, trained))
    }
}
