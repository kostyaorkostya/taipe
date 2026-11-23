use super::{
    Append, AppendError, Corrupt, Digest, Entry, Harness, Head, Kept, Leaf, Lsn, Redact,
    StorageError, StreamId,
};

/// Entries already stored in a stream's current generation.
pub trait StoredDigests {
    /// Returns the digests of the `count` entries starting at byte `offset`,
    /// or `None` if no entry starts there or fewer than `count` follow.
    fn digests_from(&self, offset: u64, count: usize) -> Result<Option<Vec<Digest>>, StorageError>;
}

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
struct VerifiedLine {
    len: u64,
    digest: Digest,
    kept: Kept,
    redacted: bool,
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
    /// keeps. A stub's digest is taken as sent, since the bytes it covers
    /// never reach the server.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::InvalidStub`] if a stub keeps no fewer bytes
    /// than its line, and [`AppendError::Corrupt`] if the lines do not chain
    /// from `before` to `after`.
    pub fn verify(self, redact: &dyn Redact) -> Result<Verified, AppendError> {
        let Append {
            harness,
            generation,
            start,
            before,
            after,
            lines,
        } = self;
        let lines = lines
            .into_iter()
            .map(|line| {
                let len = line.len();
                let digest = line.digest();
                let kept = line.into_kept();
                if kept.is_stub() && kept.len() >= len {
                    return Err(AppendError::InvalidStub {
                        kept: kept.len(),
                        len,
                    });
                }
                Ok(VerifiedLine {
                    len,
                    digest,
                    kept,
                    redacted: false,
                })
            })
            .collect::<Result<Vec<_>, AppendError>>()?;
        let computed = before.link_lines(lines.iter().map(|line| line.digest));
        if computed != after {
            return Err(Corrupt {
                claimed: after,
                computed,
            }
            .into());
        }
        let mut lines = lines;
        for line in &mut lines {
            if let Some(kept) = redact.redact(&line.kept) {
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

    /// Decides the append against the stream's current head.
    ///
    /// A stream that does not exist yet behaves as an empty generation 0, and
    /// a conflict on it reports that head.
    pub fn decide(
        &self,
        head: Option<Head>,
        stored: &impl StoredDigests,
    ) -> Result<Verdict, StorageError> {
        let current = head.unwrap_or(Head::empty(0));
        let starts_generation = self.start == 0 && self.before == Digest::EMPTY_CHAIN;

        if self.generation == current.generation {
            if self.start == current.end && self.before == current.chain {
                return Ok(Verdict::Commit { base: current });
            }
            let resent = !self.lines.is_empty()
                && stored
                    .digests_from(self.start, self.lines.len())?
                    .is_some_and(|stored| {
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

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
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

    /// Lays the lines out as entries of `stream` after `base`, the first at
    /// `last.next()`, linking the topic chain on from `topic_chain`, the chain
    /// at `last`.
    #[must_use]
    pub fn commit<'a>(
        &'a self,
        stream: &'a StreamId,
        base: Head,
        last: Lsn,
        topic_chain: Digest,
    ) -> Commit<'a> {
        Commit {
            stream,
            verified: self,
            next: 0,
            head: base,
            lsn: last,
            topic_chain,
        }
    }
}

/// The entries a committed append adds, from [`Verified::commit`].
#[derive(Debug)]
pub struct Commit<'a> {
    stream: &'a StreamId,
    verified: &'a Verified,
    next: usize,
    head: Head,
    lsn: Lsn,
    topic_chain: Digest,
}

impl<'a> Iterator for Commit<'a> {
    type Item = NewEntry<'a>;

    fn next(&mut self) -> Option<NewEntry<'a>> {
        let line = self.verified.lines.get(self.next)?;
        let leaf = Leaf {
            stream: self.stream,
            harness: &self.verified.harness,
            generation: self.head.generation,
            seq: self.head.seq,
            offset: self.head.end,
            len: line.len,
            digest: line.digest,
            stored_digest: line.stored_digest(),
            redacted: line.redacted,
        };
        self.next += 1;
        self.lsn = self.lsn.next();
        self.topic_chain = self.topic_chain.link_leaf(leaf.digest());
        self.head.push(line.len, line.digest);
        Some(NewEntry {
            lsn: self.lsn,
            leaf,
            kept: &line.kept,
            topic_chain: self.topic_chain,
        })
    }
}

/// An entry about to be stored: everything an [`Entry`] holds, borrowed from
/// the verified append.
#[derive(Clone, Copy, Debug)]
pub struct NewEntry<'a> {
    pub lsn: Lsn,
    pub leaf: Leaf<'a>,
    pub kept: &'a Kept,
    pub topic_chain: Digest,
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
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Harness, Unredacted};

    struct EveryOffset;

    impl StoredDigests for EveryOffset {
        fn digests_from(
            &self,
            _offset: u64,
            count: usize,
        ) -> Result<Option<Vec<Digest>>, StorageError> {
            Ok(Some(vec![Digest::EMPTY_CHAIN; count]))
        }
    }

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
                .decide(Some(head), &EveryOffset)
                .unwrap(),
            Verdict::Conflict(head)
        );
    }
}
