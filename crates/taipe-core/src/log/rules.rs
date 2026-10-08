use super::{Append, Corrupt, Digest, Head};

/// Entries already stored in a stream's current generation.
pub trait StoredDigests {
    /// Returns the digests of the `count` entries starting at byte `offset`,
    /// or `None` if no entry starts there or fewer than `count` follow.
    fn digests_from(&self, offset: u64, count: usize) -> Option<Vec<Digest>>;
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

/// Returns the digest of every line of `append`.
///
/// # Errors
///
/// Returns [`Corrupt`] if the lines do not chain from `append.before` to
/// `append.after`.
pub fn verify(append: &Append) -> Result<Vec<Digest>, Corrupt> {
    let digests: Vec<Digest> = append.lines.iter().map(|line| Digest::of(line)).collect();
    let computed = digests
        .iter()
        .fold(append.before, |chain, &digest| chain.link(digest));
    if computed == append.after {
        Ok(digests)
    } else {
        Err(Corrupt {
            claimed: append.after,
            computed,
        })
    }
}

/// Decides an append against the stream's current head, where `digests` are
/// the lines' digests as returned by [`verify`].
///
/// A stream that does not exist yet behaves as an empty generation 0, and a
/// conflict on it reports that head.
pub fn classify(
    head: Option<Head>,
    append: &Append,
    digests: &[Digest],
    stored: &impl StoredDigests,
) -> Verdict {
    let current = head.unwrap_or(Head::empty(0));
    let starts_generation = append.start == 0 && append.before == Digest::EMPTY_CHAIN;

    if append.generation == current.generation {
        if append.start == current.end && append.before == current.chain {
            return Verdict::Commit { base: current };
        }
        let resent = !digests.is_empty()
            && stored
                .digests_from(append.start, digests.len())
                .is_some_and(|stored| stored == digests);
        if resent {
            return Verdict::Duplicate(current);
        }
    } else if head.is_some()
        && current.generation.checked_add(1) == Some(append.generation)
        && starts_generation
    {
        return Verdict::Commit {
            base: Head::empty(append.generation),
        };
    }
    Verdict::Conflict(current)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct EveryOffset;

    impl StoredDigests for EveryOffset {
        fn digests_from(&self, _offset: u64, count: usize) -> Option<Vec<Digest>> {
            Some(vec![Digest::EMPTY_CHAIN; count])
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
            generation: 0,
            start: 4,
            before: Digest::EMPTY_CHAIN,
            after: Digest::EMPTY_CHAIN,
            lines: Vec::new(),
        };
        assert_eq!(
            classify(Some(head), &empty, &[], &EveryOffset),
            Verdict::Conflict(head)
        );
    }
}
