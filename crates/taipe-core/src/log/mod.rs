mod chain;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;
mod redact;
mod rules;
mod scrub;
pub mod section;
pub mod stub;
mod topic;
mod training;

use std::error::Error;
use std::fmt;
use std::ops::Range;

use bytes::Bytes;

use crate::index::Timestamp;
use crate::registry::OperationId;

pub use chain::Digest;
pub use memory::{MemoryLog, MemoryLogs};
pub use redact::{PLACEHOLDER, Redact, Unredacted};
pub use scrub::{Problem, ProblemKind, Report, Scrub, TopicProblem};
pub use topic::{Leaf, TopicId};
pub use training::{Sampling, Thresholds, TrainError, Trainable, Trained};

/// What implementations of [`LogWrite`], [`LogRead`] and [`Scrub`] share, so
/// that they decide appends, lay out entries and check stored ones alike.
pub mod backend {
    pub use super::rules::{Commit, NewEntry, Verdict, Verified};
    pub use super::scrub::{GenerationCheck, TopicCheck, missing_generations};
}

pub trait LogWrite {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError>;

    fn end(&self) -> Result<End, StorageError>;

    /// Returns the digests of the `count` entries of `stream`'s `generation`
    /// from the one at byte `offset` on, or `None` if no entry starts there or
    /// fewer than `count` follow.
    fn digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<Digest>>, StorageError>;

    /// Stores `commit` in one transaction if the log ends at
    /// [`Commit::after`](backend::Commit::after) and each of its streams is at
    /// the head [`Commit::streams`](backend::Commit::streams) names, setting
    /// the append time of each stream it stores into to `at`. Each entry
    /// keeps the stored time the commit laid it out with. Otherwise stores
    /// nothing and returns where the log ends.
    fn store(&mut self, commit: &backend::Commit, at: Timestamp) -> Result<Stored, StorageError>;

    /// Records that the log's writer stopped at the log's end for
    /// `operation`, in place of any such record. Until [`resume`](Self::resume)
    /// the log stores nothing and trains nothing.
    fn stop(&mut self, operation: OperationId) -> Result<Stopped, StorageError>;

    /// Removes the record [`stop`](Self::stop) made, if there is one.
    fn resume(&mut self) -> Result<(), StorageError>;

    /// Makes what the log stored durable, for a store whose commits are not
    /// on their own: a restore records that it finished only past it.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store cannot make it durable.
    fn sync(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError>;

    /// Appends `append` to `stream` if it continues the stream's current
    /// generation or starts the next one, at `at`, and returns the outcome
    /// with what it added to the log. Each line is redacted with `redact`
    /// before it is stored.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::Corrupt`] if the chain over `append.lines`
    /// starting from `append.before` is not `append.after`,
    /// [`AppendError::Stopped`] if the log is stopped, and
    /// [`AppendError::Storage`] if the store fails or the log moved between
    /// the reads the append is decided on and its store, which another
    /// writer alone could do. In every case nothing is stored.
    fn append(
        &mut self,
        stream: &StreamId,
        append: Append,
        redact: &dyn Redact,
        at: Timestamp,
    ) -> Result<(Appended, Added), AppendError> {
        let verified = append.verify(redact)?;
        if let Some(stopped) = self.stopped()? {
            return Err(AppendError::Stopped(stopped));
        }
        let end = self.end()?;
        let head = self.head(stream)?;
        let verdict = verified.decide(head, |offset, count| {
            self.digests(stream, verified.generation(), offset, count)
        })?;
        let base = match verdict {
            backend::Verdict::Commit { base } => base,
            backend::Verdict::Duplicate(head) => {
                return Ok((Appended::Duplicate(head), Added::default()));
            }
            backend::Verdict::Conflict(head) => {
                return Ok((Appended::Conflict(head), Added::default()));
            }
        };
        let commit = verified.commit(stream, head, end, at);
        let (_, stored_bytes) = self.store(&commit, at)?.committed(end)?;
        Ok((
            Appended::Committed(verified.end(base)),
            commit.added(stored_bytes),
        ))
    }

    /// Stores `entries`, the next of a section after `after`, as the section
    /// holds them, at `at`: each keeps its redaction and its stored time,
    /// and is not redacted again.
    ///
    /// # Errors
    ///
    /// Returns [`RestoreError::Moved`](section::RestoreError::Moved) if the log
    /// does not end at `after`, [`RestoreError::Stopped`](section::RestoreError::Stopped)
    /// if it is stopped, the error of an entry no log would store, and
    /// [`RestoreError::Storage`](section::RestoreError::Storage) if the store
    /// fails. In every case nothing is stored.
    fn restore(
        &mut self,
        after: End,
        entries: Vec<section::Entry>,
        at: Timestamp,
    ) -> Result<End, section::RestoreError> {
        if let Some(stopped) = self.stopped()? {
            return Err(section::RestoreError::Stopped(stopped));
        }
        let end = self.end()?;
        if end != after {
            return Err(section::RestoreError::Moved { after, end });
        }
        let mut fold = section::Fold::new(after);
        for entry in entries {
            fold.push(&entry, |stream| self.head(stream))?;
        }
        Ok(self.store(&fold.take(), at)?.committed(after)?.0)
    }

    fn trainable(&self) -> Result<Trainable, StorageError>;

    /// Trains how the log stores the lines appended from now on, on what
    /// [`Sampling`] takes of its entries within `sample` bytes. Returns
    /// `None` without training unless [`Trainable::trains_at`] `trained` and
    /// the log is not stopped.
    ///
    /// # Errors
    ///
    /// Returns [`TrainError::TooSmall`] if the sample is too small,
    /// [`TrainError::Failed`] if nothing could be trained from it, and
    /// [`TrainError::Storage`] if the store fails.
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError>;
}

/// Every topic's log, as their writer reaches them.
pub trait Logs {
    /// Returns the log of `topic`, or `None` if the topic has none.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topic's log exists but cannot be
    /// opened.
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError>;

    /// Creates the log of `topic`, empty.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topic already has a log, or it cannot
    /// be created.
    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError>;

    /// Lets go of the log of `topic` if it is held open, so that the next
    /// [`log`](Self::log) opens it again.
    fn close(&mut self, topic: TopicId);

    /// Removes the log of `topic` and every entry in it, if it has one, or
    /// what a removal cut short left of it.
    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError>;

    /// Returns every topic that has a log, in order.
    fn topics(&self) -> Result<Vec<TopicId>, StorageError>;

    /// Returns the log an unarchive of `topic` stores into, apart from the
    /// topic's log, creating it empty if there is none.
    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError>;

    /// Moves the staged log of `topic` into place as the topic's log, in
    /// place of any log the topic has.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the topic has no staged log, or the move
    /// fails.
    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError>;

    /// Removes the staged log of `topic` and every entry in it, if it has
    /// one, or what a removal cut short left of it.
    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError>;

    /// Returns every topic that has a staged log, in order.
    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError>;
}

pub trait LogRead {
    /// Returns the topic the log was made for.
    fn topic(&self) -> TopicId;

    /// Returns the entries from `from` on in LSN order, as many as `limit`
    /// admits.
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError>;

    /// Returns the entries of `stream`'s `generation` whose seqs are in
    /// `seqs`, in seq order, without the bytes they keep.
    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError>;

    fn end(&self) -> Result<End, StorageError>;

    fn stopped(&self) -> Result<Option<Stopped>, StorageError>;

    /// Returns the topic chain up to and including `lsn`: the seed for
    /// `Lsn(0)`, and `None` past the last entry. Never decodes entry bytes.
    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError>;

    /// Returns the streams after `after`, or from the first if it is `None`,
    /// in [`StreamId`]'s order, at most `limit`, each with its append time.
    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError>;

    /// Returns each identity with a stream in the log, in [`IdentityId`]'s
    /// order, with how many it has and the newest of their append times.
    fn identities(&self) -> Result<Vec<IdentityStreams>, StorageError>;

    /// Returns the topic chains of the entries after `after`, in LSN order,
    /// at most `limit`, from one state of the log.
    fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
        Ok(self
            .read(after.next(), ReadLimit::entries(limit))?
            .into_iter()
            .map(|entry| entry.topic_chain)
            .collect())
    }
}

/// Position in a topic's log. The first entry gets `Lsn(1)`, so `Lsn(0)`
/// precedes every entry.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Lsn(pub u64);

impl Lsn {
    /// Bounds a range that should reach past every entry.
    pub const MAX: Self = Self(u64::MAX);

    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Where a log ends: the LSN of its last entry and the topic chain there, or
/// `Lsn(0)` and the seed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct End {
    pub lsn: Lsn,
    pub topic_chain: Digest,
}

impl End {
    /// Returns where the log of `topic` ends before its first entry.
    #[must_use]
    pub fn start(topic: TopicId) -> Self {
        Self {
            lsn: Lsn(0),
            topic_chain: topic.seed(),
        }
    }
}

/// Where a log's writer stopped, and the operation it stopped for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Stopped {
    pub end: End,
    pub operation: OperationId,
}

/// The outcome of [`LogWrite::store`]: where the log ends after the commit,
/// or why nothing was stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stored {
    /// The log's rows hold `stored_bytes` of the commit's lines, after
    /// redaction and compression.
    Committed {
        end: End,
        stored_bytes: u64,
    },
    /// The log ends elsewhere.
    Moved(End),
    /// A stream is at another head than the commit continues.
    HeadMoved,
    Stopped(Stopped),
}

impl Stored {
    /// Returns where the log ends after a commit laid out by its only writer,
    /// which read it to end at `read` and not stopped, and the stored bytes
    /// of the commit's lines.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if nothing was stored, which only another
    /// writer could have caused.
    pub fn committed(self, read: End) -> Result<(End, u64), StorageError> {
        match self {
            Self::Committed { end, stored_bytes } => Ok((end, stored_bytes)),
            Self::Moved(moved) => Err(StorageError::new(format!(
                "the log moved under its only writer: read at LSN {}, it ends at LSN {}",
                read.lsn.0, moved.lsn.0
            ))),
            Self::HeadMoved => Err(StorageError::new(
                "a stream's head moved under the log's only writer",
            )),
            Self::Stopped(stopped) => Err(StorageError::new(format!(
                "the log stopped at LSN {} under its only writer",
                stopped.end.lsn.0
            ))),
        }
    }
}

/// Bounds a [`LogRead::read`]: it stops after `entries` entries, or after the
/// entry that brings their stored bytes to `bytes`. Unless `entries` is 0 it
/// returns at least one entry if there is one, so one entry larger than
/// `bytes` still gets read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReadLimit {
    pub entries: usize,
    pub bytes: u64,
}

impl ReadLimit {
    pub const UNLIMITED: Self = Self {
        entries: usize::MAX,
        bytes: u64::MAX,
    };

    #[must_use]
    pub const fn entries(entries: usize) -> Self {
        Self {
            entries,
            bytes: u64::MAX,
        }
    }

    /// Collects `entries` up to the limit, pulling no more than it admits.
    ///
    /// # Errors
    ///
    /// Returns the first error `entries` yields.
    pub fn take<E>(
        self,
        entries: impl IntoIterator<Item = Result<Entry, E>>,
    ) -> Result<Vec<Entry>, E> {
        let mut taken = Vec::new();
        let mut bytes = 0u64;
        let mut entries = entries.into_iter();
        while taken.len() < self.entries && (taken.is_empty() || bytes < self.bytes) {
            let Some(entry) = entries.next().transpose()? else {
                break;
            };
            bytes = bytes.saturating_add(Self::stored(&entry.kept));
            taken.push(entry);
        }
        Ok(taken)
    }

    /// Returns the bytes the log stores of what an entry keeps: its kept
    /// bytes and a stub's chaining values.
    fn stored(kept: &Kept) -> u64 {
        match kept {
            Kept::Whole(_) | Kept::Lost { .. } => kept.len(),
            Kept::Stub {
                chaining_values, ..
            } => kept.len() + chaining_values.len() as u64,
        }
    }
}

/// Identifies an identity for good: random, made when it is issued, so that
/// a control database restored from an older backup never hands it out
/// again.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct IdentityId(pub [u8; 16]);

impl fmt::Display for IdentityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for IdentityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IdentityId({self})")
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StreamId {
    pub identity: IdentityId,
    pub path: Bytes,
}

impl StreamId {
    #[must_use]
    pub fn new(identity: IdentityId, path: impl Into<Bytes>) -> Self {
        Self {
            identity,
            path: path.into(),
        }
    }
}

/// An identity's streams in a log, as [`LogRead::identities`] counts them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct IdentityStreams {
    pub identity: IdentityId,
    pub streams: u64,
    pub last_append: Timestamp,
}

/// Position of a generation: `end` and `seq` are the offset and seq the next
/// entry gets, and `chain` covers every entry before `end`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Head {
    pub generation: u32,
    pub end: u64,
    pub seq: u64,
    pub chain: Digest,
}

impl Head {
    /// The furthest a generation ends, in bytes: the most a log that keeps
    /// offsets as signed 64-bit integers holds.
    pub const MAX_END: u64 = i64::MAX as u64;

    #[must_use]
    pub fn empty(generation: u32) -> Self {
        Self {
            generation,
            end: 0,
            seq: 0,
            chain: Digest::EMPTY_CHAIN,
        }
    }

    /// Moves the head past a line of `len` bytes whose digest is `digest`.
    ///
    /// # Panics
    ///
    /// Panics if the generation would end past `u64::MAX` bytes, which no
    /// append or restore a log accepts reaches: they end within
    /// [`Self::MAX_END`].
    pub fn push(&mut self, len: u64, digest: Digest) {
        self.end = self
            .end
            .checked_add(len)
            .expect("a generation ends within u64::MAX bytes");
        self.seq += 1;
        self.chain = self.chain.link_line(digest);
    }

    #[must_use]
    pub fn extended(mut self, lines: &[Line]) -> Self {
        for line in lines {
            self.push(line.len(), line.digest());
        }
        self
    }

    #[must_use]
    pub fn next_generation(self) -> Self {
        Self::empty(self.generation.saturating_add(1))
    }
}

/// Agent harness that wrote an entry, such as `claude-code-cli`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Harness(pub String);

impl From<&str> for Harness {
    fn from(name: &str) -> Self {
        Self(name.to_owned())
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Append {
    pub harness: Harness,
    pub generation: u32,
    pub start: u64,
    pub before: Digest,
    pub after: Digest,
    pub lines: Vec<Line>,
}

impl Append {
    /// Returns the append of `lines` in `harness` right after `head`, in its
    /// generation.
    #[must_use]
    pub fn continuing(head: Head, harness: Harness, lines: Vec<Line>) -> Self {
        Self {
            harness,
            generation: head.generation,
            start: head.end,
            before: head.chain,
            after: head.chain.link_lines(lines.iter().map(Line::digest)),
            lines,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Line {
    Whole(Bytes),
    /// A line too long to store, which still counts whole in offsets and
    /// the chain.
    Stub(stub::Stub),
}

/// What the log keeps of a line: all of it, a stub's first and last bytes,
/// or, for a lost entry, only the digest of what it kept.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Kept {
    Whole(Bytes),
    Stub {
        prefix: Bytes,
        suffix: Bytes,
        /// The stub's chaining values, which with its prefix and suffix give
        /// its line's digest; empty when the entry is redacted.
        chaining_values: Bytes,
    },
    Lost {
        stored_digest: Digest,
    },
}

impl Kept {
    /// Bytes of each whole entry a log trains on: a dictionary helps the
    /// start of a frame most, and on Claude Code transcripts this cap trained
    /// better dictionaries than whole lines or than leaving long ones out.
    pub const TRAINABLE_PREFIX: u64 = 16 << 10;

    /// Returns what this entry adds to its log's trainable bytes: none for a
    /// stub, whose line is too long to resemble the rest, nor for a lost
    /// entry.
    #[must_use]
    pub fn trainable(&self) -> u64 {
        match self {
            Self::Whole(_) => self.len().min(Self::TRAINABLE_PREFIX),
            Self::Stub { .. } | Self::Lost { .. } => 0,
        }
    }

    /// Returns the number of bytes kept of the line, without a stub's
    /// chaining values.
    #[must_use]
    pub fn len(&self) -> u64 {
        match self {
            Self::Whole(bytes) => bytes.len() as u64,
            Self::Stub { prefix, suffix, .. } => (prefix.len() + suffix.len()) as u64,
            Self::Lost { .. } => 0,
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn is_stub(&self) -> bool {
        matches!(self, Self::Stub { .. })
    }

    /// Returns the server's digest of the kept bytes. A stub's covers where its
    /// prefix ends but not its chaining values, so moving bytes between
    /// prefix and suffix changes it. A lost entry's is the one it kept.
    #[must_use]
    pub fn digest(&self) -> Digest {
        match self {
            Self::Whole(bytes) => Digest::of(bytes),
            Self::Stub { prefix, suffix, .. } => {
                let mut hasher = blake3::Hasher::new();
                hasher.update(&(prefix.len() as u64).to_le_bytes());
                hasher.update(prefix);
                hasher.update(suffix);
                hasher.finalize().into()
            }
            Self::Lost { stored_digest } => *stored_digest,
        }
    }

    #[must_use]
    pub fn is_lost(&self) -> bool {
        matches!(self, Self::Lost { .. })
    }
}

impl Line {
    #[must_use]
    pub fn len(&self) -> u64 {
        match self {
            Self::Whole(bytes) => bytes.len() as u64,
            Self::Stub(stub) => stub.cuts().line_len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the digest the generation chain links: the hash of a whole
    /// line, or the one a stub's kept bytes and chaining values give.
    #[must_use]
    pub fn digest(&self) -> Digest {
        match self {
            Self::Whole(bytes) => Digest::of(bytes),
            Self::Stub(stub) => stub.digest(),
        }
    }

    /// Returns what the log keeps of the line, moving its bytes.
    #[must_use]
    pub fn into_kept(self) -> Kept {
        match self {
            Self::Whole(bytes) => Kept::Whole(bytes),
            Self::Stub(stub) => stub.into_kept(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Appended {
    Committed(Head),
    Duplicate(Head),
    Conflict(Head),
}

/// What an append added to its log: its entries, their line bytes, and the
/// bytes the log's rows hold of those lines after redaction and compression.
/// A duplicate or a conflict adds none.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Added {
    pub entries: u64,
    pub line_bytes: u64,
    pub stored_bytes: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Entry {
    pub lsn: Lsn,
    pub stream: StreamId,
    pub harness: Harness,
    pub generation: u32,
    pub seq: u64,
    pub offset: u64,
    pub len: u64,
    /// Digest of the whole line, which the chain links. For a stub sent in
    /// an append the server computed it from the bytes kept and the
    /// chaining values its collector sent.
    pub digest: Digest,
    pub kept: Kept,
    /// Whether secrets were replaced in `kept`. `digest` and `len` stay those
    /// of the line the collector sent.
    pub redacted: bool,
    /// [`Kept::digest`] of `kept`, computed by the server.
    pub stored_digest: Digest,
    /// The topic chain up to and including this entry: every entry's
    /// [`Leaf`] linked in LSN order from the empty chain.
    pub topic_chain: Digest,
    /// The time the append that stored the entry was given, which a restore
    /// keeps.
    pub stored: Timestamp,
}

impl Entry {
    #[must_use]
    pub fn is_stub(&self) -> bool {
        self.kept.is_stub()
    }

    #[must_use]
    pub fn meta(&self) -> EntryMeta {
        EntryMeta {
            lsn: self.lsn,
            harness: self.harness.clone(),
            generation: self.generation,
            seq: self.seq,
            offset: self.offset,
            len: self.len,
            digest: self.digest,
            stub: self.is_stub(),
            redacted: self.redacted,
            stored_digest: self.stored_digest,
            topic_chain: self.topic_chain,
        }
    }
}

/// An [`Entry`] of a stream [`LogRead::read_stream`] read, without the
/// stream and the bytes it keeps.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct EntryMeta {
    pub lsn: Lsn,
    pub harness: Harness,
    pub generation: u32,
    pub seq: u64,
    pub offset: u64,
    pub len: u64,
    pub digest: Digest,
    pub stub: bool,
    pub redacted: bool,
    pub stored_digest: Digest,
    pub topic_chain: Digest,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[error("append claims chain {claimed} but its lines chain to {computed}")]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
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

    /// Returns the error the store failed with, for the store to recognise
    /// its own errors.
    pub fn get_ref(&self) -> &(dyn Error + Send + Sync + 'static) {
        &*self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error(transparent)]
    Corrupt(#[from] Corrupt),
    #[error("the log is stopped at LSN {}", .0.end.lsn.0)]
    Stopped(Stopped),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_id_formats_as_lowercase_hex_and_compact_debug() {
        let id = IdentityId([
            0x00, 0x07, 0x0f, 0x10, 0xab, 0xcd, 0xef, 0xff, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ]);
        let hex = "00070f10abcdefff0123456789abcdef";
        assert_eq!(id.to_string(), hex);
        assert_eq!(format!("{id:?}"), format!("IdentityId({hex})"));
    }

    #[test]
    fn lsn_displays_as_decimal_and_keeps_tuple_debug() {
        assert_eq!(Lsn(0).to_string(), "0");
        assert_eq!(Lsn(42).to_string(), "42");
        assert_eq!(format!("{:?}", Lsn(42)), "Lsn(42)");
    }
}
