#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod indexer;
mod memory;

use std::collections::HashMap;

pub use indexer::{IndexError, Indexer, Recovery, Step};
pub use memory::MemoryIndex;

use crate::log::{Digest, Entry, Harness, Lsn, StorageError, StreamId};

pub trait IndexRead {
    /// Returns `None` until the first [`IndexWrite::reset`].
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn header(&self) -> Result<Option<Header>, StorageError>;

    /// Returns the newest checkpoint: the watermark and the topic chain at
    /// it. Before the first [`IndexWrite::reset`] it is `Lsn(0)` with the
    /// empty chain.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn position(&self) -> Result<Checkpoint, StorageError>;

    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError>;

    /// Returns up to `limit` docs after `after` in [`DocId`] order, none past
    /// `upto`, as stored: deduplicated and with tools filled in.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn scan(&self, after: Option<DocId>, upto: Lsn, limit: usize)
    -> Result<Vec<Doc>, StorageError>;
}

pub trait IndexWrite: IndexRead {
    /// Empties the index and starts it over at `Lsn(0)` under `header`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; the index is then
    /// unchanged.
    fn reset(&mut self, header: Header) -> Result<(), StorageError>;

    /// Stores `batch.docs` and makes `batch.upto` the newest checkpoint, all
    /// at once. A doc whose [`DocKey`] and `n` are already stored is
    /// skipped. A [`Kind::ToolOutput`] doc without a tool takes the tool of
    /// the first stored [`Kind::ToolCall`] with the same `call`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; nothing is applied then.
    ///
    /// # Panics
    ///
    /// Panics if the index has no header, if `batch.upto` is not past the
    /// position, or if the docs are not in [`DocId`] order between the two.
    fn apply(&mut self, batch: Batch) -> Result<(), StorageError>;

    /// Drops every checkpoint and doc past `to`, making `to` the position.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; the index is then
    /// unchanged.
    ///
    /// # Panics
    ///
    /// Panics if `to` is not a checkpoint.
    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError>;
}

/// What an index was built from: the topic, by the seed of its chain, and
/// the version of the parsers.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Header {
    pub seed: Digest,
    pub parsers: u32,
}

/// The topic chain at an LSN the index was applied up to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Checkpoint {
    pub lsn: Lsn,
    pub topic_chain: Digest,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Batch {
    pub docs: Vec<Doc>,
    pub upto: Checkpoint,
}

impl Batch {
    /// Checks the preconditions of [`IndexWrite::apply`] against the index's
    /// position.
    ///
    /// # Panics
    ///
    /// Panics if `upto` is not past `position`, or if the docs are not in
    /// [`DocId`] order between the two.
    pub fn assert_follows(&self, position: Lsn) {
        assert!(self.upto.lsn > position, "batch does not advance the index");
        let mut previous = DocId {
            lsn: position,
            n: u32::MAX,
        };
        for doc in &self.docs {
            assert!(doc.id > previous, "docs out of order");
            assert!(doc.id.lsn <= self.upto.lsn, "doc past the batch");
            previous = doc.id;
        }
    }
}

/// The `n`-th doc parsed from the entry at `lsn`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct DocId {
    pub lsn: Lsn,
    pub n: u32,
}

/// Milliseconds since the Unix epoch.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Timestamp(pub i64);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SessionId(pub String);

impl From<&str> for SessionId {
    fn from(id: &str) -> Self {
        Self(id.to_owned())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Kind {
    Prompt,
    Response,
    ToolCall,
    ToolOutput,
    Other,
}

/// What makes two docs copies of each other, together with their `n`.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum DocKey {
    /// The harness's own id for the record, such as Claude Code's `uuid`.
    Record(String),
    /// For records without an id: the line, within its stream.
    Line { stream: StreamId, digest: Digest },
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Doc {
    pub id: DocId,
    pub key: DocKey,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    /// The harness's id for a tool invocation, on [`Kind::ToolCall`] and
    /// [`Kind::ToolOutput`] docs.
    pub call: Option<String>,
    pub text: String,
    pub truncated: bool,
}

/// Turns one entry into docs. Depends on nothing but the entry, so an index
/// rebuilt from the log gets the same docs.
pub trait Parser: Send + Sync {
    fn parse(&self, entry: &Entry) -> Vec<Doc>;
}

/// The parser for each harness. Entries of other harnesses yield no docs.
pub struct Parsers {
    version: u32,
    harnesses: HashMap<Harness, Box<dyn Parser>>,
}

impl Parsers {
    /// `version` goes into the index's [`Header`]; changing it rebuilds every
    /// index. Bump it whenever any parser's output changes.
    #[must_use]
    pub fn new(version: u32) -> Self {
        Self {
            version,
            harnesses: HashMap::new(),
        }
    }

    #[must_use]
    pub fn with(mut self, harness: Harness, parser: Box<dyn Parser>) -> Self {
        self.harnesses.insert(harness, parser);
        self
    }

    #[must_use]
    pub fn version(&self) -> u32 {
        self.version
    }

    #[must_use]
    pub fn parse(&self, entry: &Entry) -> Vec<Doc> {
        self.harnesses
            .get(&entry.harness)
            .map_or_else(Vec::new, |parser| parser.parse(entry))
    }
}
