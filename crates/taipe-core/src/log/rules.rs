use super::{Append, AppendError, Corrupt, Digest, Head, Line, StorageError};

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

/// Returns the digest of every line of `append`. A stub's digest is taken as
/// sent, since the bytes it covers never reach the server.
///
/// # Errors
///
/// Returns [`AppendError::InvalidStub`] if a stub's prefix is not shorter than
/// its line, and [`AppendError::Corrupt`] if the lines do not chain from
/// `append.before` to `append.after`.
pub fn verify(append: &Append) -> Result<Vec<Digest>, AppendError> {
    let digests = append
        .lines
        .iter()
        .map(|line| match line {
            Line::Whole(bytes) => Ok(Digest::of(bytes)),
            Line::Stub {
                prefix,
                len,
                digest,
            } => {
                let prefix = prefix.len() as u64;
                if prefix < *len {
                    Ok(*digest)
                } else {
                    Err(AppendError::InvalidStub { prefix, len: *len })
                }
            }
        })
        .collect::<Result<Vec<Digest>, AppendError>>()?;
    let computed = digests
        .iter()
        .fold(append.before, |chain, &digest| chain.link_line(digest));
    if computed == append.after {
        Ok(digests)
    } else {
        Err(Corrupt {
            claimed: append.after,
            computed,
        }
        .into())
    }
}

/// Decides an append against the stream's current head, where `digests` are
/// the lines' digests as returned by [`verify`].
///
/// A stream that does not exist yet behaves as an empty generation 0, and a
/// conflict on it reports that head.
///
/// # Errors
///
/// Returns [`StorageError`] if `stored` fails.
pub fn classify(
    head: Option<Head>,
    append: &Append,
    digests: &[Digest],
    stored: &impl StoredDigests,
) -> Result<Verdict, StorageError> {
    let current = head.unwrap_or(Head::empty(0));
    let starts_generation = append.start == 0 && append.before == Digest::EMPTY_CHAIN;

    if append.generation == current.generation {
        if append.start == current.end && append.before == current.chain {
            return Ok(Verdict::Commit { base: current });
        }
        let resent = !digests.is_empty()
            && stored
                .digests_from(append.start, digests.len())?
                .is_some_and(|stored| stored == digests);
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
            harness: Harness(String::from("test")),
            generation: 0,
            start: 4,
            before: Digest::EMPTY_CHAIN,
            after: Digest::EMPTY_CHAIN,
            lines: Vec::new(),
        };
        assert_eq!(
            classify(Some(head), &empty, &[], &EveryOffset).unwrap(),
            Verdict::Conflict(head)
        );
    }
}
