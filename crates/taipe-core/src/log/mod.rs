mod chain;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;
mod rules;

use std::error::Error;
use std::ops::Range;
use std::path::PathBuf;

use bytes::Bytes;

pub use chain::Digest;
pub use memory::MemoryLog;
pub use rules::{StoredDigests, Verdict, classify, verify};

pub trait LogWrite {
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError>;

    /// Appends `append` to `stream` if it continues the stream's current
    /// generation or starts the next one.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::Corrupt`] if the chain over `append.lines`
    /// starting from `append.before` is not `append.after`, and
    /// [`AppendError::Storage`] if the store fails. Either way nothing is
    /// stored.
    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, AppendError>;
}

pub trait LogRead {
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn read(&self, from: Lsn, limit: usize) -> Result<Vec<Entry>, StorageError>;

    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<Entry>, StorageError>;
}

/// Position in a topic's log. The first entry gets `Lsn(1)`, so `Lsn(0)`
/// precedes every entry.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Lsn(pub u64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct IdentityId(pub u64);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct StreamId {
    pub identity: IdentityId,
    pub path: PathBuf,
}

/// Position of a generation: `end` and `seq` are the offset and seq the next
/// entry gets, and `chain` covers every entry before `end`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Head {
    pub generation: u32,
    pub end: u64,
    pub seq: u64,
    pub chain: Digest,
}

impl Head {
    #[must_use]
    pub fn empty(generation: u32) -> Self {
        Self {
            generation,
            end: 0,
            seq: 0,
            chain: Digest::EMPTY_CHAIN,
        }
    }

    pub fn push(&mut self, len: u64, digest: Digest) {
        self.end += len;
        self.seq += 1;
        self.chain = self.chain.link(digest);
    }
}

/// Agent harness that wrote an entry, such as `claude-code`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Harness(pub String);

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Append {
    pub harness: Harness,
    pub generation: u32,
    pub start: u64,
    pub before: Digest,
    pub after: Digest,
    pub lines: Vec<Bytes>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Appended {
    Committed(Head),
    Duplicate(Head),
    Conflict(Head),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Entry {
    pub lsn: Lsn,
    pub stream: StreamId,
    pub harness: Harness,
    pub generation: u32,
    pub seq: u64,
    pub offset: u64,
    pub digest: Digest,
    pub bytes: Bytes,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[error("append claims chain {claimed} but its lines chain to {computed}")]
pub struct Corrupt {
    pub claimed: Digest,
    pub computed: Digest,
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct StorageError(Box<dyn Error + Send + Sync>);

impl StorageError {
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self(error.into())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error(transparent)]
    Corrupt(#[from] Corrupt),
    #[error(transparent)]
    Storage(#[from] StorageError),
}
