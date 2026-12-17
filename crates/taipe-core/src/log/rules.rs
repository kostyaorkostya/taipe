use std::collections::HashMap;

use bytes::Bytes;

use super::{
    Added, Append, AppendError, Corrupt, Digest, End, Entry, Harness, Head, Kept, Leaf, Lsn,
    Redact, StorageError, StreamId,
};
use crate::index::Timestamp;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Verdict {
    /// Store the lines after `base`, the head they continue.
    Commit {
        base: Head,
    },
    Duplicate(Head),
    Conflict(Head),
}

/// An [`Append`] whose lines chain from `before` to `after`. Each line is
/// kept with its length and the digest the generation chain links, its bytes
/// moved rather than copied.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Verified {
    harness: Harness,
    generation: u32,
    start: u64,
    before: Digest,
    lines: Vec<VerifiedLine>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct VerifiedLine {
    pub(super) len: u64,
    pub(super) digest: Digest,
    pub(super) kept: Kept,
    pub(super) redacted: bool,
}

impl VerifiedLine {
    /// Returns [`Kept::digest`] of what is kept, reusing an unredacted whole
    /// line's digest rather than hashing it again.
    fn stored_digest(&self) -> Digest {
        match self.kept {
            Kept::Whole(_) if !self.redacted => self.digest,
            _ => self.kept.digest(),
        }
    }
}

impl Append {
    /// Recomputes the chain over the lines as sent, then redacts what each
    /// keeps. A redacted stub keeps no chaining values.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::Corrupt`] if the lines do not chain from
    /// `before` to `after`.
    pub fn verify(self, redact: &dyn Redact) -> Result<Verified, AppendError> {
        let Append {
            harness,
            generation,
            start,
            before,
            after,
            lines,
        } = self;
        let mut lines: Vec<VerifiedLine> = lines
            .into_iter()
            .map(|line| VerifiedLine {
                len: line.len(),
                digest: line.digest(),
                kept: line.into_kept(),
                redacted: false,
            })
            .collect();
        let computed = before.link_lines(lines.iter().map(|line| line.digest));
        if computed != after {
            return Err(Corrupt {
                claimed: after,
                computed,
            }
            .into());
        }
        for line in &mut lines {
            if let Some(mut kept) = redact.redact(&line.kept) {
                if let Kept::Stub {
                    chaining_values, ..
                } = &mut kept
                {
                    *chaining_values = Bytes::new();
                }
                line.kept = kept;
                line.redacted = true;
            }
        }
        Ok(Verified {
            harness,
            generation,
            start,
            before,
            lines,
        })
    }
}

impl Verified {
    #[must_use]
    pub fn harness(&self) -> &Harness {
        &self.harness
    }

    #[must_use]
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// Decides the append against the stream's current head. `stored` returns
    /// the digests of the stored entries of the append's generation from a
    /// byte offset on, as [`LogWrite::digests`](super::LogWrite::digests)
    /// does.
    ///
    /// A stream that does not exist yet behaves as an empty generation 0, and
    /// a conflict on it reports that head. Lines that would end the
    /// generation past [`Head::MAX_END`] bytes are a conflict.
    ///
    /// # Errors
    ///
    /// Returns the error `stored` fails with.
    pub fn decide(
        &self,
        head: Option<Head>,
        stored: impl FnOnce(u64, usize) -> Result<Option<Vec<Digest>>, StorageError>,
    ) -> Result<Verdict, StorageError> {
        let current = head.unwrap_or(Head::empty(0));
        if !self.ends_within_max() {
            return Ok(Verdict::Conflict(current));
        }
        let starts_generation = self.start == 0 && self.before == Digest::EMPTY_CHAIN;

        if self.generation == current.generation {
            if self.start == current.end && self.before == current.chain {
                return Ok(Verdict::Commit { base: current });
            }
            let resent = !self.lines.is_empty()
                && stored(self.start, self.lines.len())?.is_some_and(|stored| {
                    stored.iter().eq(self.lines.iter().map(|line| &line.digest))
                });
            if resent {
                return Ok(Verdict::Duplicate(current));
            }
        } else if head.is_some()
            && current.generation.checked_add(1) == Some(self.generation)
            && starts_generation
        {
            return Ok(Verdict::Commit {
                base: Head::empty(self.generation),
            });
        }
        Ok(Verdict::Conflict(current))
    }

    fn ends_within_max(&self) -> bool {
        self.lines
            .iter()
            .try_fold(self.start, |end, line| end.checked_add(line.len))
            .is_some_and(|end| end <= Head::MAX_END)
    }

    /// Returns the head the lines leave behind when they continue `base`.
    #[must_use]
    pub fn end(&self, base: Head) -> Head {
        let mut head = base;
        for line in &self.lines {
            head.push(line.len, line.digest);
        }
        head
    }

    /// Lays the lines out as entries of `stream` after `after`, the end of
    /// the log, given `head`, the stream's head that [`decide`](Self::decide)
    /// committed the append against, with `stored` as their stored time.
    #[must_use]
    pub(crate) fn commit(
        &self,
        stream: &StreamId,
        head: Option<Head>,
        after: End,
        stored: Timestamp,
    ) -> Commit {
        let mut commit = Commit::new(after);
        commit.extend(stream, head, self, stored);
        commit
    }
}

/// Lines that `taipe-core` verified, laid out as entries after the end of a
/// log and after the heads of their streams, for
/// [`LogWrite::store`](super::LogWrite::store). It holds lines of any number
/// of streams and harnesses, in LSN order.
#[derive(Debug)]
pub struct Commit {
    after: End,
    end: End,
    streams: Vec<Continued>,
    positions: HashMap<StreamId, usize>,
    harnesses: Vec<Harness>,
    entries: Vec<Laid>,
}

/// A stream of a [`Commit`]: the head it must be at for the commit to be
/// stored, and the head of each generation its entries belong to.
#[derive(Debug)]
struct Continued {
    stream: StreamId,
    at: Option<Head>,
    heads: Vec<Head>,
}

#[derive(Debug)]
struct Laid {
    lsn: Lsn,
    stream: usize,
    harness: usize,
    generation: u32,
    seq: u64,
    offset: u64,
    line: VerifiedLine,
    stored: Timestamp,
    topic_chain: Digest,
}

impl Commit {
    pub(crate) fn new(after: End) -> Self {
        Self {
            after,
            end: after,
            streams: Vec::new(),
            positions: HashMap::new(),
            harnesses: Vec::new(),
            entries: Vec::new(),
        }
    }

    /// Drops what was laid out, keeping the room it took, and goes on from
    /// where it ended.
    pub(super) fn forget(&mut self) {
        self.after = self.end;
        self.streams.clear();
        self.positions.clear();
        self.harnesses.clear();
        self.entries.clear();
    }

    /// Lays the lines of `verified` out as the next entries of `stream`, as
    /// [`push`](Self::push) does each.
    pub(crate) fn extend(
        &mut self,
        stream: &StreamId,
        at: Option<Head>,
        verified: &Verified,
        stored: Timestamp,
    ) {
        for line in &verified.lines {
            self.push(
                stream,
                at,
                verified.generation,
                &verified.harness,
                line.clone(),
                stored,
            );
        }
    }

    /// Lays `line` out as the next entry of `stream`, in `generation`, which
    /// the caller decided may follow `at`, the stream's head in the log, with
    /// `stored` as its stored time.
    pub(super) fn push(
        &mut self,
        stream: &StreamId,
        at: Option<Head>,
        generation: u32,
        harness: &Harness,
        line: VerifiedLine,
        stored: Timestamp,
    ) {
        let position = if let Some(&position) = self.positions.get(stream) {
            position
        } else {
            self.streams.push(Continued {
                stream: stream.clone(),
                at,
                heads: Vec::new(),
            });
            self.positions
                .insert(stream.clone(), self.streams.len() - 1);
            self.streams.len() - 1
        };
        let harness = if let Some(index) = self.harnesses.iter().position(|known| known == harness)
        {
            index
        } else {
            self.harnesses.push(harness.clone());
            self.harnesses.len() - 1
        };
        let continued = &mut self.streams[position];
        let current = continued.heads.last().copied().or(continued.at);
        let base = match current {
            Some(head) if head.generation == generation => head,
            _ => Head::empty(generation),
        };
        if continued
            .heads
            .last()
            .is_none_or(|head| head.generation != generation)
        {
            continued.heads.push(base);
        }
        let head = continued.heads.last_mut().expect("pushed above");
        let mut laid = Laid {
            lsn: self.end.lsn.next(),
            stream: position,
            harness,
            generation,
            seq: head.seq,
            offset: head.end,
            line,
            stored,
            topic_chain: Digest::EMPTY_CHAIN,
        };
        head.push(laid.line.len, laid.line.digest);
        laid.topic_chain = self.end.topic_chain.link_leaf(self.leaf(&laid).digest());
        self.end = End {
            lsn: laid.lsn,
            topic_chain: laid.topic_chain,
        };
        self.entries.push(laid);
    }

    /// Returns the head `stream` is at after the commit's entries, or before
    /// them if it holds none.
    pub(super) fn head(&self, stream: &StreamId) -> Option<Head> {
        let continued = &self.streams[*self.positions.get(stream)?];
        continued.heads.last().copied().or(continued.at)
    }

    fn leaf<'a>(&'a self, laid: &'a Laid) -> Leaf<'a> {
        Leaf {
            stream: &self.streams[laid.stream].stream,
            harness: &self.harnesses[laid.harness],
            generation: laid.generation,
            seq: laid.seq,
            offset: laid.offset,
            len: laid.line.len,
            digest: laid.line.digest,
            stored_digest: laid.line.stored_digest(),
            redacted: laid.line.redacted,
        }
    }

    /// Returns where the log must end for the commit to be stored.
    #[must_use]
    pub fn after(&self) -> End {
        self.after
    }

    /// Returns where the log ends once the commit is stored.
    #[must_use]
    pub fn end(&self) -> End {
        self.end
    }

    /// Returns what the commit adds to its log, whose rows hold
    /// `stored_bytes` of its lines.
    #[must_use]
    pub fn added(&self, stored_bytes: u64) -> Added {
        Added {
            entries: self.entries.len() as u64,
            line_bytes: self.entries.iter().map(|laid| laid.line.len).sum(),
            stored_bytes,
        }
    }

    /// Returns each stream of the commit with the head it must be at for the
    /// commit to be stored, `None` for a stream the log does not hold.
    pub fn streams(&self) -> impl Iterator<Item = (&StreamId, Option<Head>)> {
        self.streams
            .iter()
            .map(|continued| (&continued.stream, continued.at))
    }

    /// Returns the head of each generation the commit's entries belong to,
    /// as they leave it.
    pub fn heads(&self) -> impl Iterator<Item = (&StreamId, Head)> {
        self.streams.iter().flat_map(|continued| {
            continued
                .heads
                .iter()
                .map(|head| (&continued.stream, *head))
        })
    }

    /// Returns the entries in LSN order.
    pub fn entries(&self) -> impl Iterator<Item = NewEntry<'_>> {
        self.entries.iter().map(|laid| NewEntry {
            lsn: laid.lsn,
            leaf: self.leaf(laid),
            kept: &laid.line.kept,
            topic_chain: laid.topic_chain,
            stored: laid.stored,
        })
    }
}

/// An entry about to be stored: everything an [`Entry`] holds, borrowed from
/// its [`Commit`].
#[derive(Clone, Copy, Debug)]
pub struct NewEntry<'a> {
    pub lsn: Lsn,
    pub leaf: Leaf<'a>,
    pub kept: &'a Kept,
    pub topic_chain: Digest,
    pub stored: Timestamp,
}

impl NewEntry<'_> {
    #[must_use]
    pub fn to_entry(&self) -> Entry {
        Entry {
            lsn: self.lsn,
            stream: self.leaf.stream.clone(),
            harness: self.leaf.harness.clone(),
            generation: self.leaf.generation,
            seq: self.leaf.seq,
            offset: self.leaf.offset,
            len: self.leaf.len,
            digest: self.leaf.digest,
            kept: self.kept.clone(),
            redacted: self.leaf.redacted,
            stored_digest: self.leaf.stored_digest,
            topic_chain: self.topic_chain,
            stored: self.stored,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Harness, Unredacted};

    #[test]
    fn empty_append_off_head_conflicts_even_if_stored_matches() {
        let head = Head {
            generation: 0,
            end: 10,
            seq: 2,
            chain: Digest::of(b"chain"),
        };
        let empty = Append {
            harness: Harness::from("test"),
            generation: 0,
            start: 4,
            before: Digest::EMPTY_CHAIN,
            after: Digest::EMPTY_CHAIN,
            lines: Vec::new(),
        };
        assert_eq!(
            empty
                .verify(&Unredacted)
                .unwrap()
                .decide(Some(head), |_, count| Ok(Some(vec![
                    Digest::EMPTY_CHAIN;
                    count
                ])))
                .unwrap(),
            Verdict::Conflict(head)
        );
    }
}
