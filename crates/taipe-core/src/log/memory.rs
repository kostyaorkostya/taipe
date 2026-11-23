use std::collections::{HashMap, hash_map};
use std::ops::Range;

use super::backend::{GenerationCheck, StoredDigests, TopicCheck, Verdict, Verified};
use super::{
    Append, AppendError, Appended, Digest, End, Entry, EntryMeta, Head, LogRead, LogWrite, Logs,
    Lsn, ReadLimit, Redact, Report, Sampling, Scrub, StorageError, StreamId, TopicId, TrainError,
    Trainable, Trained,
};

/// Reference implementation of [`Logs`]: the logs of the topics created in
/// it.
#[derive(Debug, Default)]
pub struct MemoryLogs {
    logs: HashMap<TopicId, MemoryLog>,
}

impl MemoryLogs {
    /// Creates the log of `topic`, or returns the one it already has.
    pub fn create(&mut self, topic: TopicId) -> &mut MemoryLog {
        self.logs
            .entry(topic)
            .or_insert_with(|| MemoryLog::new(topic))
    }

    #[must_use]
    pub fn get(&self, topic: TopicId) -> Option<&MemoryLog> {
        self.logs.get(&topic)
    }
}

impl Logs for MemoryLogs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        Ok(self
            .logs
            .get_mut(&topic)
            .map(|log| log as &mut dyn LogWrite))
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        match self.logs.entry(topic) {
            hash_map::Entry::Occupied(_) => Err(StorageError::new("the topic already has a log")),
            hash_map::Entry::Vacant(entry) => Ok(entry.insert(MemoryLog::new(topic))),
        }
    }

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(&topic);
        Ok(())
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        let mut topics: Vec<_> = self.logs.keys().copied().collect();
        topics.sort_unstable();
        Ok(topics)
    }
}

/// Reference implementation of [`LogWrite`] and [`LogRead`].
#[derive(Debug)]
pub struct MemoryLog {
    seed: Digest,
    entries: Entries,
    streams: HashMap<StreamId, Vec<Generation>>,
    trainable: Trainable,
}

#[derive(Debug)]
struct Generation {
    head: Head,
    lsns: Vec<Lsn>,
}

impl MemoryLog {
    #[must_use]
    pub fn new(topic: TopicId) -> Self {
        Self {
            seed: topic.seed(),
            entries: Entries::default(),
            streams: HashMap::new(),
            trainable: Trainable::default(),
        }
    }

    fn generations(&self, stream: &StreamId) -> &[Generation] {
        self.streams.get(stream).map_or(&[], Vec::as_slice)
    }

    fn current_head(&self, stream: &StreamId) -> Option<Head> {
        self.generations(stream).last().map(|current| current.head)
    }

    fn current_end(&self) -> End {
        self.entries.last().map_or(
            End {
                lsn: Lsn(0),
                topic_chain: self.seed,
            },
            |last| End {
                lsn: last.lsn,
                topic_chain: last.topic_chain,
            },
        )
    }

    fn commit(&mut self, stream: &StreamId, base: Head, verified: &Verified) -> Head {
        let generations = self.streams.entry(stream.clone()).or_default();
        if generations
            .last()
            .is_none_or(|current| current.head.generation != base.generation)
        {
            generations.push(Generation {
                head: base,
                lsns: Vec::new(),
            });
        }
        let generation = generations.last_mut().expect("generation pushed above");
        let (last, topic_chain) = self
            .entries
            .last()
            .map_or((Lsn(0), self.seed), |last| (last.lsn, last.topic_chain));
        for entry in verified.commit(stream, base, last, topic_chain) {
            generation.lsns.push(entry.lsn);
            self.trainable.bytes += entry.kept.trainable();
            self.entries.0.push(entry.to_entry());
        }
        generation.head = verified.end(base);
        generation.head
    }
}

impl LogWrite for MemoryLog {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.current_head(stream))
    }

    fn end(&self) -> Result<End, StorageError> {
        Ok(self.current_end())
    }

    fn append(
        &mut self,
        stream: &StreamId,
        append: Append,
        redact: &dyn Redact,
    ) -> Result<Appended, AppendError> {
        let verified = append.verify(redact)?;
        let stored = CurrentGeneration {
            entries: &self.entries,
            generation: self.generations(stream).last(),
        };
        Ok(match verified.decide(self.current_head(stream), &stored)? {
            Verdict::Commit { base } if verified.is_empty() => Appended::Committed(base),
            Verdict::Commit { base } => Appended::Committed(self.commit(stream, base, &verified)),
            Verdict::Duplicate(head) => Appended::Duplicate(head),
            Verdict::Conflict(head) => Appended::Conflict(head),
        })
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(self.trainable)
    }

    /// Makes no dictionary, but samples and keeps the numbers as a store does.
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
        if !self.trainable.trains_at(trained) {
            return Ok(None);
        }
        let mut sampling = Sampling::new(sample);
        for entry in self.entries.0.iter().rev() {
            if sampling.is_full() {
                break;
            }
            sampling.take(&entry.kept);
        }
        let trained = sampling.check()?.trained(self.trainable, 0);
        self.trainable.trained = self.trainable.bytes;
        Ok(Some(trained))
    }
}

impl LogRead for MemoryLog {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        limit.take(self.entries.from(from).iter().cloned().map(Ok))
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        let Some(generation) = usize::try_from(generation)
            .ok()
            .and_then(|generation| self.generations(stream).get(generation))
        else {
            return Ok(Vec::new());
        };
        Ok(generation
            .lsns
            .iter()
            .map(|&lsn| self.entries.get(lsn))
            .filter(|entry| seqs.contains(&entry.seq))
            .map(Entry::meta)
            .collect())
    }

    fn end(&self) -> Result<End, StorageError> {
        Ok(self.current_end())
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        Ok(match lsn {
            Lsn(0) => Some(self.seed),
            lsn => self.entries.find(lsn).map(|entry| entry.topic_chain),
        })
    }
}

impl Scrub for MemoryLog {
    fn scrub(&self) -> Result<Report, StorageError> {
        let mut streams: Vec<(&StreamId, &Vec<Generation>)> = self.streams.iter().collect();
        streams.sort_by_key(|(stream, _)| *stream);
        let mut report = Report::default();
        for (stream, generations) in streams {
            report.streams += 1;
            for generation in generations {
                let mut check = GenerationCheck::new(stream.clone(), generation.head.generation);
                for &lsn in &generation.lsns {
                    check.entry(self.entries.get(lsn));
                }
                let (entries, problems) = check.finish(Some(generation.head));
                report.generations += 1;
                report.entries += entries;
                report.problems.extend(problems);
            }
        }
        let mut topic = TopicCheck::new(self.seed);
        for entry in &self.entries.0 {
            topic.entry(entry.lsn, entry.leaf().digest(), entry.topic_chain);
        }
        report.topic_problems = topic.finish();
        Ok(report)
    }
}

struct CurrentGeneration<'a> {
    entries: &'a Entries,
    generation: Option<&'a Generation>,
}

impl CurrentGeneration<'_> {
    fn lookup(&self, offset: u64, count: usize) -> Option<Vec<Digest>> {
        let lsns = &self.generation?.lsns;
        let first = lsns.partition_point(|&lsn| self.entries.get(lsn).offset < offset);
        let lsns = lsns.get(first..first.checked_add(count)?)?;
        if self.entries.get(*lsns.first()?).offset != offset {
            return None;
        }
        Some(
            lsns.iter()
                .map(|&lsn| self.entries.get(lsn).digest)
                .collect(),
        )
    }
}

impl StoredDigests for CurrentGeneration<'_> {
    fn digests_from(&self, offset: u64, count: usize) -> Result<Option<Vec<Digest>>, StorageError> {
        Ok(self.lookup(offset, count))
    }
}

/// Every entry in LSN order, so `Lsn(n)` is at index `n - 1`.
#[derive(Debug, Default)]
struct Entries(Vec<Entry>);

impl Entries {
    fn last(&self) -> Option<&Entry> {
        self.0.last()
    }

    fn find(&self, lsn: Lsn) -> Option<&Entry> {
        let index = usize::try_from(lsn.0.checked_sub(1)?).ok()?;
        self.0.get(index)
    }

    fn get(&self, lsn: Lsn) -> &Entry {
        self.find(lsn).expect("LSN indexes the entries")
    }

    /// Returns the entries from `lsn` on.
    fn from(&self, lsn: Lsn) -> &[Entry] {
        let start = usize::try_from(lsn.0.saturating_sub(1)).unwrap_or(usize::MAX);
        &self.0[start.min(self.0.len())..]
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryLog;
    use crate::log::{LogRead, Lsn, TopicId};

    fn memory_log() -> MemoryLog {
        MemoryLog::new(TopicId([7; 16]))
    }

    crate::log_conformance!(memory_log);

    mod logs {
        crate::logs_conformance!(crate::log::MemoryLogs::default);
    }

    #[test]
    fn topics_start_their_chains_apart() {
        let one = MemoryLog::new(TopicId([1; 16]));
        let two = MemoryLog::new(TopicId([2; 16]));
        assert_ne!(
            one.topic_chain(Lsn(0)).unwrap(),
            two.topic_chain(Lsn(0)).unwrap()
        );
    }
}
