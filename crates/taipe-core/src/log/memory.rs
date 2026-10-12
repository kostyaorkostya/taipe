use std::collections::HashMap;
use std::ops::Range;

use super::{
    Append, AppendError, Appended, Digest, Entry, GenerationCheck, Head, Leaf, LogRead, LogWrite,
    Lsn, ReadLimit, Report, Scrub, StorageError, StoredDigests, StreamId, TopicCheck, TopicId,
    Verdict, classify, verify,
};

/// Reference implementation of [`LogWrite`] and [`LogRead`].
#[derive(Debug)]
pub struct MemoryLog {
    seed: Digest,
    entries: Entries,
    streams: HashMap<StreamId, Vec<Generation>>,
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
        }
    }

    fn generations(&self, stream: &StreamId) -> &[Generation] {
        self.streams.get(stream).map_or(&[], Vec::as_slice)
    }

    fn current_head(&self, stream: &StreamId) -> Option<Head> {
        self.generations(stream).last().map(|current| current.head)
    }

    fn commit(
        &mut self,
        stream: &StreamId,
        mut head: Head,
        append: &Append,
        digests: Vec<Digest>,
    ) -> Head {
        let generations = self.streams.entry(stream.clone()).or_default();
        if generations
            .last()
            .is_none_or(|current| current.head.generation != head.generation)
        {
            generations.push(Generation {
                head,
                lsns: Vec::new(),
            });
        }
        let generation = generations.last_mut().expect("generation pushed above");
        let mut topic_chain = self
            .entries
            .last()
            .map_or(self.seed, |last| last.topic_chain);
        for (line, digest) in append.lines.iter().zip(digests) {
            let lsn = self.entries.next_lsn();
            let len = line.len();
            let stored_digest = line.stored_digest(digest);
            let leaf = Leaf {
                stream,
                harness: &append.harness,
                generation: head.generation,
                seq: head.seq,
                offset: head.end,
                len,
                digest,
                stored_digest,
            };
            topic_chain = topic_chain.link_leaf(leaf.digest());
            self.entries.0.push(Entry {
                lsn,
                stream: stream.clone(),
                harness: append.harness.clone(),
                generation: head.generation,
                seq: head.seq,
                offset: head.end,
                len,
                digest,
                bytes: line.stored().clone(),
                stored_digest,
                topic_chain,
            });
            generation.lsns.push(lsn);
            head.push(len, digest);
        }
        generation.head = head;
        head
    }
}

impl LogWrite for MemoryLog {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.current_head(stream))
    }

    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, AppendError> {
        let digests = verify(&append)?;
        let stored = CurrentGeneration {
            entries: &self.entries,
            generation: self.generations(stream).last(),
        };
        Ok(
            match classify(self.current_head(stream), &append, &digests, &stored)? {
                Verdict::Commit { base } => {
                    Appended::Committed(self.commit(stream, base, &append, digests))
                }
                Verdict::Duplicate(head) => Appended::Duplicate(head),
                Verdict::Conflict(head) => Appended::Conflict(head),
            },
        )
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
    ) -> Result<Vec<Entry>, StorageError> {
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
            .cloned()
            .collect())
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
    fn next_lsn(&self) -> Lsn {
        Lsn(self.0.len() as u64 + 1)
    }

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
