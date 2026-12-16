//! A log as a backup or an archive file holds it: sections of entries and
//! dictionaries, and the fold that lays a section's entries out as a log
//! stores them.

use std::collections::HashMap;

use super::backend::Commit;
use super::rules::VerifiedLine;
use super::stub::{self, ProofError};
use super::{Digest, End, Harness, Head, Kept, Stopped, StorageError, StreamId, TopicId};
use crate::index::Timestamp;

/// An entry as a backup holds it: its LSN, seq, offset, `stored_digest` and
/// topic chain follow from its place in its section, the bytes it keeps and
/// its stored time, or, for a lost entry, the `stored_digest` it holds.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Entry {
    pub stream: StreamId,
    pub harness: Harness,
    pub generation: u32,
    pub len: u64,
    pub digest: Digest,
    pub kept: Kept,
    pub redacted: bool,
    pub stored: Timestamp,
}

impl Entry {
    /// Returns the digest of the line an unredacted entry keeps, or `None`
    /// for a lost entry, which keeps none.
    fn line_digest(&self) -> Result<Option<Digest>, RestoreError> {
        match &self.kept {
            Kept::Whole(bytes) => Ok(Some(Digest::of(bytes))),
            Kept::Stub {
                prefix,
                suffix,
                chaining_values,
            } => stub::digest(self.len, prefix, suffix, chaining_values)
                .map(Some)
                .map_err(|error| RestoreError::Unproven {
                    stream: self.stream.clone(),
                    error,
                }),
            Kept::Lost { .. } => Ok(None),
        }
    }
}

impl From<super::Entry> for Entry {
    fn from(entry: super::Entry) -> Self {
        Self {
            stream: entry.stream,
            harness: entry.harness,
            generation: entry.generation,
            len: entry.len,
            digest: entry.digest,
            kept: entry.kept,
            redacted: entry.redacted,
            stored: entry.stored,
        }
    }
}

/// What a section's start and its end both name: its topic, and where its
/// log ends.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Section {
    pub topic: TopicId,
    pub end: End,
}

/// Why a restore stored nothing.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error(
        "an entry of generation {generation} follows neither its stream's generation nor the next"
    )]
    Generation { stream: StreamId, generation: u32 },
    #[error("an entry of {stream:?} keeps a line other than its digest names")]
    Altered { stream: StreamId },
    #[error("an unredacted stub of {stream:?} cannot give its line's digest: {error}")]
    Unproven { stream: StreamId, error: ProofError },
    #[error("a redacted stub of {stream:?} keeps chaining values")]
    RedactedChainingValues { stream: StreamId },
    #[error(
        "an entry of {stream:?} ends its generation past {} bytes",
        Head::MAX_END
    )]
    TooLong { stream: StreamId },
    #[error("the entries continue LSN {}, but the log ends at LSN {}", .after.lsn.0, .end.lsn.0)]
    Moved { after: End, end: End },
    #[error("the log is stopped at LSN {}", .0.end.lsn.0)]
    Stopped(Stopped),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// Lays a section's entries out after an end, deriving what a backup does
/// not hold by the rules a log stores entries by. It holds one head for each
/// stream it has seen.
#[derive(Debug)]
pub struct Fold {
    heads: HashMap<StreamId, Option<Head>>,
    commit: Commit,
}

impl Fold {
    /// Starts a fold at `end`: `Lsn(0)` and the seed for a whole section.
    #[must_use]
    pub fn new(end: End) -> Self {
        Self {
            heads: HashMap::new(),
            commit: Commit::new(end),
        }
    }

    /// Returns where the entries folded so far end.
    #[must_use]
    pub fn end(&self) -> End {
        self.commit.end()
    }

    /// Folds `entry` as the next of a section that no log holds any of.
    ///
    /// # Errors
    ///
    /// Returns [`RestoreError::Generation`], [`RestoreError::Altered`],
    /// [`RestoreError::Unproven`], [`RestoreError::RedactedChainingValues`]
    /// or [`RestoreError::TooLong`] if no log would store it.
    pub fn check(&mut self, entry: &Entry) -> Result<(), RestoreError> {
        self.push(entry, |_| Ok(None))?;
        self.commit.forget();
        Ok(())
    }

    /// Folds `entry`, asking `head` for the head of a stream the fold has
    /// not seen.
    pub(super) fn push(
        &mut self,
        entry: &Entry,
        head: impl FnOnce(&StreamId) -> Result<Option<Head>, StorageError>,
    ) -> Result<(), RestoreError> {
        let at = match self.heads.get(&entry.stream) {
            Some(&at) => at,
            None => head(&entry.stream)?,
        };
        let follows = match at {
            None => entry.generation == 0,
            Some(at) => {
                entry.generation == at.generation
                    || at.generation.checked_add(1) == Some(entry.generation)
            }
        };
        if !follows {
            return Err(RestoreError::Generation {
                stream: entry.stream.clone(),
                generation: entry.generation,
            });
        }
        let start = at
            .filter(|at| at.generation == entry.generation)
            .map_or(0, |at| at.end);
        if start
            .checked_add(entry.len)
            .is_none_or(|end| end > Head::MAX_END)
        {
            return Err(RestoreError::TooLong {
                stream: entry.stream.clone(),
            });
        }
        if entry.redacted {
            if matches!(&entry.kept, Kept::Stub { chaining_values, .. } if !chaining_values.is_empty())
            {
                return Err(RestoreError::RedactedChainingValues {
                    stream: entry.stream.clone(),
                });
            }
        } else if entry
            .line_digest()?
            .is_some_and(|digest| digest != entry.digest)
        {
            return Err(RestoreError::Altered {
                stream: entry.stream.clone(),
            });
        }
        let line = VerifiedLine {
            len: entry.len,
            digest: entry.digest,
            kept: entry.kept.clone(),
            redacted: entry.redacted,
        };
        self.commit.push(
            &entry.stream,
            at,
            entry.generation,
            &entry.harness,
            line,
            entry.stored,
        );
        let now = self.commit.head(&entry.stream);
        if let Some(held) = self.heads.get_mut(&entry.stream) {
            *held = now;
        } else {
            self.heads.insert(entry.stream.clone(), now);
        }
        Ok(())
    }

    /// Returns the entries folded since the last call, to store, and goes on
    /// from where they end.
    pub(super) fn take(&mut self) -> Commit {
        let end = self.commit.end();
        std::mem::replace(&mut self.commit, Commit::new(end))
    }
}

#[cfg(test)]
mod tests {
    use super::{Fold, RestoreError};
    use crate::index::Timestamp;
    use crate::log::Kept;
    use crate::log::conformance::{section_of, source};
    use crate::log::{End, Head, LogRead, LogWrite, Lsn};

    fn start(source: &crate::log::MemoryLog) -> End {
        End {
            lsn: Lsn(0),
            topic_chain: source.topic_chain(Lsn(0)).unwrap().unwrap(),
        }
    }

    #[test]
    fn a_whole_section_checks_to_the_end_of_its_log() {
        let source = source();
        let mut fold = Fold::new(start(&source));
        for entry in section_of(&source) {
            fold.check(&entry).unwrap();
        }
        assert_eq!(fold.end(), LogWrite::end(&source).unwrap());
    }

    #[test]
    fn a_section_with_an_entry_changed_checks_to_another_end() {
        let source = source();
        let mut section = section_of(&source);
        section[1].redacted = !section[1].redacted;
        let mut fold = Fold::new(start(&source));
        for entry in section {
            fold.check(&entry).unwrap();
        }
        assert_eq!(fold.end().lsn, LogWrite::end(&source).unwrap().lsn);
        assert_ne!(fold.end(), LogWrite::end(&source).unwrap());
    }

    #[test]
    fn a_section_with_an_entry_s_stored_time_changed_checks_to_another_end() {
        let source = source();
        let mut section = section_of(&source);
        section[1].stored = Timestamp(section[1].stored.0 + 1);
        let mut fold = Fold::new(start(&source));
        for entry in section {
            fold.check(&entry).unwrap();
        }
        assert_eq!(fold.end().lsn, LogWrite::end(&source).unwrap().lsn);
        assert_ne!(fold.end(), LogWrite::end(&source).unwrap());
    }

    #[test]
    fn an_entry_that_keeps_other_bytes_than_its_digest_names_does_not_check() {
        let source = source();
        let mut section = section_of(&source);
        let Kept::Whole(bytes) = &section[0].kept else {
            panic!("{:?}", section[0]);
        };
        let mut changed = bytes.to_vec();
        changed[0] ^= 1;
        section[0].kept = Kept::Whole(changed.into());
        let mut fold = Fold::new(start(&source));
        assert!(matches!(
            fold.check(&section.remove(0)),
            Err(RestoreError::Altered { .. })
        ));
    }

    #[test]
    fn a_section_whose_stream_would_end_a_generation_past_its_most_bytes_does_not_check() {
        let source = source();
        let mut section = section_of(&source);
        section[0].len = Head::MAX_END;
        section[0].redacted = true;
        let mut fold = Fold::new(start(&source));
        fold.check(&section[0]).unwrap();
        assert!(matches!(
            fold.check(&section[1]),
            Err(RestoreError::TooLong { .. })
        ));
    }

    #[test]
    fn a_section_whose_stream_skips_a_generation_does_not_check() {
        let source = source();
        let mut section = section_of(&source);
        let last = section.len() - 2;
        section[last].generation += 1;
        let mut fold = Fold::new(start(&source));
        let checked: Result<(), RestoreError> =
            section.into_iter().try_for_each(|entry| fold.check(&entry));
        assert!(matches!(
            checked,
            Err(RestoreError::Generation { generation: 2, .. })
        ));
    }
}
