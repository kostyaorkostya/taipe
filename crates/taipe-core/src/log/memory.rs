use std::collections::HashMap;
use std::ops::Range;

use super::{
    Append, AppendError, Appended, Digest, Entry, Head, LogRead, LogWrite, Lsn, StorageError,
    StoredDigests, StreamId, Verdict, classify, verify,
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
        for (line, digest) in append.lines.iter().zip(digests) {
            let lsn = Lsn(self.entries.len() as u64 + 1);
            let len = line.len();
            self.entries.push(Entry {
                lsn,
                stream: stream.clone(),
                harness: append.harness.clone(),
                generation: head.generation,
                seq: head.seq,
                offset: head.end,
                len,
                digest,
                bytes: line.stored().clone(),
                stored_digest: line.stored_digest(digest),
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
    fn read(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>, StorageError> {
        let start = usize::try_from(from.0.saturating_sub(1))
            .map_or(self.entries.len(), |start| start.min(self.entries.len()));
        Ok(self.entries[start..].iter().take(limit).cloned().collect())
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
            .map(|&lsn| self.entry(lsn))
            .filter(|entry| seqs.contains(&entry.seq))
            .cloned()
            .collect())
    }
}

struct CurrentGeneration<'a> {
    entries: &'a [Entry],
    generation: Option<&'a Generation>,
}

impl CurrentGeneration<'_> {
    fn lookup(&self, offset: u64, count: usize) -> Option<Vec<Digest>> {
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

impl StoredDigests for CurrentGeneration<'_> {
    fn digests_from(&self, offset: u64, count: usize) -> Result<Option<Vec<Digest>>, StorageError> {
        Ok(self.lookup(offset, count))
    }
}

fn entry(entries: &[Entry], lsn: Lsn) -> &Entry {
    &entries[usize::try_from(lsn.0 - 1).expect("LSN indexes the entries")]
}

#[cfg(test)]
mod tests {
    crate::log_conformance!(super::MemoryLog::default);
}
