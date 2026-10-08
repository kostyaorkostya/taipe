use std::collections::HashMap;
use std::ops::Range;

use bytes::Bytes;

use super::{
    Append, Appended, Corrupt, Digest, Entry, Head, LogRead, LogWrite, Lsn, StoredDigests,
    StreamId, Verdict, classify, verify,
};

/// Reference implementation of [`LogWrite`] and [`LogRead`].
#[derive(Default, Debug)]
pub struct MemoryLog {
    entries: Vec<Entry>,
    streams: HashMap<StreamId, Vec<Generation>>,
}

#[derive(Debug)]
struct Generation {
    head: Head,
    lsns: Vec<Lsn>,
}

impl MemoryLog {
    fn entry(&self, lsn: Lsn) -> &Entry {
        entry(&self.entries, lsn)
    }

    fn generations(&self, stream: &StreamId) -> &[Generation] {
        self.streams.get(stream).map_or(&[], Vec::as_slice)
    }

    fn commit(
        &mut self,
        stream: &StreamId,
        mut head: Head,
        lines: Vec<Bytes>,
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
        for (bytes, digest) in lines.into_iter().zip(digests) {
            let lsn = Lsn(self.entries.len() as u64);
            let len = bytes.len() as u64;
            self.entries.push(Entry {
                lsn,
                stream: stream.clone(),
                generation: head.generation,
                seq: head.seq,
                offset: head.end,
                digest,
                bytes,
            });
            generation.lsns.push(lsn);
            head.push(len, digest);
        }
        generation.head = head;
        head
    }
}

impl LogWrite for MemoryLog {
    fn head(&self, stream: &StreamId) -> Option<Head> {
        self.generations(stream).last().map(|current| current.head)
    }

    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, Corrupt> {
        let digests = verify(&append)?;
        let stored = CurrentGeneration {
            entries: &self.entries,
            generation: self.generations(stream).last(),
        };
        Ok(
            match classify(self.head(stream), &append, &digests, &stored) {
                Verdict::Commit { base } => {
                    Appended::Committed(self.commit(stream, base, append.lines, digests))
                }
                Verdict::Duplicate(head) => Appended::Duplicate(head),
                Verdict::Conflict(head) => Appended::Conflict(head),
            },
        )
    }
}

impl LogRead for MemoryLog {
    fn read(&self, from: Lsn, limit: usize) -> Vec<Entry> {
        let start = usize::try_from(from.0)
            .map_or(self.entries.len(), |start| start.min(self.entries.len()));
        self.entries[start..].iter().take(limit).cloned().collect()
    }

    fn read_stream(&self, stream: &StreamId, generation: u32, seqs: Range<u64>) -> Vec<Entry> {
        let Some(generation) = usize::try_from(generation)
            .ok()
            .and_then(|generation| self.generations(stream).get(generation))
        else {
            return Vec::new();
        };
        generation
            .lsns
            .iter()
            .map(|&lsn| self.entry(lsn))
            .filter(|entry| seqs.contains(&entry.seq))
            .cloned()
            .collect()
    }
}

struct CurrentGeneration<'a> {
    entries: &'a [Entry],
    generation: Option<&'a Generation>,
}

impl StoredDigests for CurrentGeneration<'_> {
    fn digests_from(&self, offset: u64, count: usize) -> Option<Vec<Digest>> {
        let lsns = &self.generation?.lsns;
        let first = lsns.partition_point(|&lsn| entry(self.entries, lsn).offset < offset);
        let lsns = lsns.get(first..first.checked_add(count)?)?;
        if entry(self.entries, *lsns.first()?).offset != offset {
            return None;
        }
        Some(
            lsns.iter()
                .map(|&lsn| entry(self.entries, lsn).digest)
                .collect(),
        )
    }
}

fn entry(entries: &[Entry], lsn: Lsn) -> &Entry {
    &entries[usize::try_from(lsn.0).expect("LSN indexes the entries")]
}

#[cfg(test)]
mod tests {
    crate::log_conformance!(super::MemoryLog::default);
}
