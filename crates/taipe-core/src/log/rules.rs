use bytes::Bytes;

use super::{
    Append, AppendError, Corrupt, Digest, Entry, Head, Leaf, Line, Lsn, StorageError, StreamId,
};

/// Entries already stored in a stream's current generation.
pub trait StoredDigests {
    /// Returns the digests of the `count` entries starting at byte `offset`,
    /// or `None` if no entry starts there or fewer than `count` follow.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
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

/// An [`Append`] whose lines chain from `before` to `after`, with the digest
/// the generation chain links for each line.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Verified {
    append: Append,
    digests: Vec<Digest>,
}

impl Append {
    /// Recomputes the chain over the lines. A stub's digest is taken as sent,
    /// since the bytes it covers never reach the server.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::InvalidStub`] if a stub's prefix is not shorter
    /// than its line, and [`AppendError::Corrupt`] if the lines do not chain
    /// from `before` to `after`.
    pub fn verify(self) -> Result<Verified, AppendError> {
        let digests = self
            .lines
            .iter()
            .map(|line| match line {
                Line::Stub { prefix, len, .. } if prefix.len() as u64 >= *len => {
                    Err(AppendError::InvalidStub {
                        prefix: prefix.len() as u64,
                        len: *len,
                    })
                }
                line => Ok(line.digest()),
            })
            .collect::<Result<Vec<Digest>, AppendError>>()?;
        let computed = self.before.link_lines(digests.iter().copied());
        if computed == self.after {
            Ok(Verified {
                append: self,
                digests,
            })
        } else {
            Err(Corrupt {
                claimed: self.after,
                computed,
            }
            .into())
        }
    }
}

impl Verified {
    #[must_use]
    pub fn append(&self) -> &Append {
        &self.append
    }

    /// Decides the append against the stream's current head.
    ///
    /// A stream that does not exist yet behaves as an empty generation 0, and
    /// a conflict on it reports that head.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if `stored` fails.
    pub fn decide(
        &self,
        head: Option<Head>,
        stored: &impl StoredDigests,
    ) -> Result<Verdict, StorageError> {
        let append = &self.append;
        let current = head.unwrap_or(Head::empty(0));
        let starts_generation = append.start == 0 && append.before == Digest::EMPTY_CHAIN;

        if append.generation == current.generation {
            if append.start == current.end && append.before == current.chain {
                return Ok(Verdict::Commit { base: current });
            }
            let resent = !self.digests.is_empty()
                && stored
                    .digests_from(append.start, self.digests.len())?
                    .is_some_and(|stored| stored == self.digests);
            if resent {
                return Ok(Verdict::Duplicate(current));
            }
        } else if head.is_some()
            && current.generation.checked_add(1) == Some(append.generation)
            && starts_generation
        {
            return Ok(Verdict::Commit {
                base: Head::empty(append.generation),
            });
        }
        Ok(Verdict::Conflict(current))
    }

    /// Returns the head the lines leave behind when they continue `base`.
    #[must_use]
    pub fn end(&self, base: Head) -> Head {
        let mut head = base;
        for (line, &digest) in self.append.lines.iter().zip(&self.digests) {
            head.push(line.len(), digest);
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
        let line = self.verified.append.lines.get(self.next)?;
        let digest = self.verified.digests[self.next];
        let leaf = Leaf {
            stream: self.stream,
            harness: &self.verified.append.harness,
            generation: self.head.generation,
            seq: self.head.seq,
            offset: self.head.end,
            len: line.len(),
            digest,
            stored_digest: line.stored_digest(digest),
        };
        self.next += 1;
        self.lsn = self.lsn.next();
        self.topic_chain = self.topic_chain.link_leaf(leaf.digest());
        self.head.push(leaf.len, digest);
        Some(NewEntry {
            lsn: self.lsn,
            leaf,
            bytes: line.stored(),
            topic_chain: self.topic_chain,
        })
    }
}

/// An entry about to be stored: everything an [`Entry`] holds, borrowed from
/// the append.
#[derive(Clone, Copy, Debug)]
pub struct NewEntry<'a> {
    pub lsn: Lsn,
    pub leaf: Leaf<'a>,
    pub bytes: &'a Bytes,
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
            bytes: self.bytes.clone(),
            stored_digest: self.leaf.stored_digest,
            topic_chain: self.topic_chain,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::Harness;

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
                .verify()
                .unwrap()
                .decide(Some(head), &EveryOffset)
                .unwrap(),
            Verdict::Conflict(head)
        );
    }
}
