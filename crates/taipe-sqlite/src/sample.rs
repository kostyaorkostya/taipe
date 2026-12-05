use taipe_core::log::{Sampling, TrainError, Trainable, Trained};

pub struct Sample {
    bytes: Vec<u8>,
    sizes: Vec<usize>,
    sampling: Sampling,
    trainable: Trainable,
}

impl Sample {
    /// A dictionary's share of its log's or index's trainable bytes, so that
    /// a small topic does not store more dictionary than it saves.
    const DICTIONARY_SHARE: u64 = 32;
    const SMALLEST_DICTIONARY: usize = 16 << 10;
    pub const LARGEST_DICTIONARY: usize = 112 << 10;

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

    /// Takes the first `trainable` bytes of `item`, the next newest entry or
    /// doc, within the budget; `trainable` is at most `item.len()`.
    pub fn push(&mut self, item: &[u8], trainable: u64) {
        let taken = self.sampling.take(trainable);
        if taken > 0 {
            let taken = usize::try_from(taken).expect("no more than the item's length");
            self.bytes.extend_from_slice(&item[..taken]);
            self.sizes.push(taken);
        }
    }

    /// Returns each item taken, in the order taken.
    pub fn items(&self) -> impl Iterator<Item = &[u8]> {
        self.sizes.iter().scan(0, |at, &size| {
            let item = &self.bytes[*at..*at + size];
            *at += size;
            Some(item)
        })
    }

    /// Returns every item taken, one after another.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn train(&self) -> Result<(Vec<u8>, Trained), TrainError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_yields_the_bytes_taken_of_each_item_and_their_concatenation() {
        let mut sample = Sample::new(
            8,
            Trainable {
                bytes: 100,
                trained: 0,
            },
        );
        sample.push(b"abc", 3);
        sample.push(b"defgh", 2);
        sample.push(b"ijk", 0);
        sample.push(b"lmnop", 5);
        sample.push(b"qrs", 3);
        assert_eq!(
            sample.items().collect::<Vec<_>>(),
            [&b"abc"[..], b"de", b"lmn"]
        );
        assert_eq!(sample.bytes(), b"abcdelmn");
        assert!(sample.is_full());
    }
}
