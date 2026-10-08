mod chain;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;
mod rules;

use std::error::Error;
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;

use bytes::Bytes;

pub use chain::Digest;
pub use memory::MemoryLog;
pub use rules::{StoredDigests, Verdict, classify, verify};

pub trait LogWrite {
    fn head(&self, stream: &StreamId) -> Option<Head>;

    /// Appends `append` to `stream` if it continues the stream's current
    /// generation or starts the next one.
    ///
    /// # Errors
    ///
    /// Returns [`Corrupt`], storing nothing, if the chain over `append.lines`
    /// starting from `append.before` is not `append.after`.
    fn append(&mut self, stream: &StreamId, append: Append) -> Result<Appended, Corrupt>;
}

pub trait LogRead {
    fn read(&self, from: Lsn, limit: usize) -> Vec<Entry>;
    fn read_stream(&self, stream: &StreamId, generation: u32, seqs: Range<u64>) -> Vec<Entry>;
}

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

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Append {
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
    pub generation: u32,
    pub seq: u64,
    pub offset: u64,
    pub digest: Digest,
    pub bytes: Bytes,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Corrupt {
    pub claimed: Digest,
    pub computed: Digest,
}

impl fmt::Display for Corrupt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "append claims chain {} but its lines chain to {}",
            self.claimed, self.computed
        )
    }
}

impl Error for Corrupt {}
