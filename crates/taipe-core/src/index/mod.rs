#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod handle;
mod indexer;
mod indexes;
mod memory;
mod trigram;
mod verify;
mod watch;

use std::collections::HashMap;
use std::ops::Range;

pub use bumpalo::Bump;
pub use handle::{HandlePrefix, PrefixError, Printed, SessionHandle, SubagentHandle};
pub use indexer::{IndexError, Indexer, Recovery, Step};
pub use indexes::{Indexes, Indexing, MemoryIndexes};
pub use memory::MemoryIndex;
pub use strum::VariantArray;
pub use trigram::{NulInTerm, match_expression, trigrams};
pub use verify::{Checked, Finding, Opened, ScrubbedLog, Verifiable, Verifier};
pub use watch::{Heartbeat, Skips, Watch};

use crate::log::{Digest, Entry, Harness, Lsn, StorageError, StreamId};

/// Longest session, agent, tool or call id a doc holds, in bytes; longer
/// ones are cut at a character boundary.
pub const MAX_ID_BYTES: usize = 128;

pub trait IndexRead {
    /// Returns `None` until the first [`IndexWrite::reset`].
    fn header(&self) -> Result<Option<Header>, StorageError>;

    /// Returns the newest checkpoint: the watermark and the topic chain at
    /// it. Before the first [`IndexWrite::reset`] it is `Lsn(0)` with the
    /// empty chain.
    fn position(&self) -> Result<Checkpoint, StorageError>;

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError>;

    /// Returns up to `limit` docs after `after` in [`DocId`] order, none past
    /// `upto`, as stored: deduplicated and with tools filled in.
    fn scan(&self, after: Option<DocId>, upto: Lsn, limit: usize)
    -> Result<Vec<Doc>, StorageError>;

    /// Returns the docs of each of `entries` as stored, without their texts,
    /// or `None` for one the index does not hold with that topic chain at
    /// that LSN. A store that others write reads them all from one state of
    /// the index.
    fn docs_of(&self, entries: &[Checkpoint]) -> Result<Vec<Option<Vec<DocMeta>>>, StorageError> {
        docs_of(self, entries)
    }

    /// Returns the texts of the docs of `entry` numbered in `docs`, or `None`
    /// if the index does not hold `entry` with that topic chain at that LSN.
    fn texts_of(
        &self,
        entry: Checkpoint,
        docs: Range<u32>,
    ) -> Result<Option<Vec<String>>, StorageError> {
        texts_of(self, entry, docs)
    }

    /// Returns the first copy applied, as later ones are skipped.
    fn copy_of(&self, key: KeyRef<'_>, n: u32) -> Result<Option<DocId>, StorageError> {
        Ok(self
            .scan(None, Lsn::MAX, usize::MAX)?
            .into_iter()
            .find(|doc| doc.key.view() == key && doc.id.n == n)
            .map(|doc| doc.id))
    }

    /// Returns the first [`Kind::ToolCall`] doc with `call` in [`DocId`]
    /// order.
    fn first_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        Ok(self
            .scan(None, Lsn::MAX, usize::MAX)?
            .into_iter()
            .find(|doc| doc.kind == Kind::ToolCall && doc.call.as_deref() == Some(call))
            .map(|doc| (doc.id, doc.tool)))
    }
}

/// Reads what [`IndexRead::docs_of`] returns through `index`'s other
/// methods.
///
/// # Errors
///
/// Returns the first error `index` does.
pub fn docs_of<I: IndexRead + ?Sized>(
    index: &I,
    entries: &[Checkpoint],
) -> Result<Vec<Option<Vec<DocMeta>>>, StorageError> {
    entries
        .iter()
        .map(|&entry| Ok(held(index, entry)?.map(|docs| docs.iter().map(Doc::meta).collect())))
        .collect()
}

/// Reads what [`IndexRead::texts_of`] returns through `index`'s other
/// methods.
///
/// # Errors
///
/// Returns the first error `index` does.
pub fn texts_of<I: IndexRead + ?Sized>(
    index: &I,
    entry: Checkpoint,
    docs: Range<u32>,
) -> Result<Option<Vec<String>>, StorageError> {
    Ok(held(index, entry)?.map(|held| {
        held.into_iter()
            .filter(|doc| docs.contains(&doc.id.n))
            .map(|doc| doc.text)
            .collect()
    }))
}

/// Returns the docs of `entry`, or `None` if `index` does not hold it.
fn held<I: IndexRead + ?Sized>(
    index: &I,
    entry: Checkpoint,
) -> Result<Option<Vec<Doc>>, StorageError> {
    if entry.lsn == Lsn(0) || index.checkpoint_at_or_before(entry.lsn)? != entry {
        return Ok(None);
    }
    let before = DocId {
        lsn: Lsn(entry.lsn.0 - 1),
        n: u32::MAX,
    };
    index.scan(Some(before), entry.lsn, usize::MAX).map(Some)
}

pub trait IndexWrite: IndexRead {
    /// Empties the index and starts it over at `Lsn(0)` under `header`.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; the index is then
    /// unchanged.
    fn reset(&mut self, header: Header) -> Result<(), StorageError>;

    /// Stores `batch.docs` and a checkpoint at each of its entries all at
    /// once, making the last one the position. A doc whose [`DocKey`] and `n` are
    /// already stored is skipped. A [`Kind::ToolOutput`] doc without a tool
    /// takes the tool of the first stored [`Kind::ToolCall`] with the same
    /// `call`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; nothing is applied then.
    ///
    /// # Panics
    ///
    /// Panics if the index has no header, or if `batch` does not follow the
    /// position (see [`Batch::assert_follows`]).
    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError>;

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

/// The topic chain at an LSN the index has applied.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Checkpoint {
    pub lsn: Lsn,
    pub topic_chain: Digest,
}

/// Docs parsed from one batch of entries, borrowing from the entries and the
/// batch's arena, and the topic chain at each entry from the one just past
/// the index's position on, so that the index knows the chain at every LSN it
/// holds docs for.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Batch<'b> {
    pub docs: Vec<DocRef<'b>>,
    pub chains: Vec<Digest>,
}

impl Batch<'_> {
    /// Returns the checkpoint at each entry of the batch applied at
    /// `position`.
    pub fn checkpoints(&self, position: Lsn) -> impl Iterator<Item = Checkpoint> {
        (position.0 + 1..)
            .zip(&self.chains)
            .map(|(lsn, &topic_chain)| Checkpoint {
                lsn: Lsn(lsn),
                topic_chain,
            })
    }

    /// Checks the preconditions of [`IndexWrite::apply`] against the index's
    /// position.
    ///
    /// # Panics
    ///
    /// Panics if the batch has no entries, or if the docs are not in
    /// [`DocId`] order between `position` and the batch's last entry.
    pub fn assert_follows(&self, position: Lsn) {
        assert!(!self.chains.is_empty(), "batch does not advance the index");
        let upto = Lsn(position.0 + self.chains.len() as u64);
        let mut previous = DocId {
            lsn: position,
            n: u32::MAX,
        };
        for doc in &self.docs {
            assert!(doc.id > previous, "docs out of order");
            assert!(doc.id.lsn <= upto, "doc past the batch");
            previous = doc.id;
        }
    }
}

/// The `n`-th doc parsed from the entry at `lsn`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DocId {
    pub lsn: Lsn,
    pub n: u32,
}

/// Milliseconds since the Unix epoch.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timestamp(pub i64);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SessionId(pub String);

impl From<&str> for SessionId {
    fn from(id: &str) -> Self {
        Self(id.to_owned())
    }
}

#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Debug,
    strum::VariantArray,
    strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Kind {
    Prompt,
    Response,
    ToolCall,
    ToolOutput,
    Thinking,
    Other,
}

impl Kind {
    /// Returns the kind's name, such as `tool_output`.
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }
}

impl std::str::FromStr for Kind {
    type Err = UnknownName;

    fn from_str(name: &str) -> Result<Self, UnknownName> {
        UnknownName::find(name, Self::VARIANTS, Self::name)
    }
}

/// A name that no variant of an enum has.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{name:?} is not one of {}", known.join(", "))]
pub struct UnknownName {
    pub name: String,
    pub known: Vec<&'static str>,
}

impl UnknownName {
    /// Returns the variant of `variants` whose `name` is `name`.
    ///
    /// # Errors
    ///
    /// Returns [`UnknownName`], listing every name, if none is.
    pub fn find<T: Copy>(
        name: &str,
        variants: &[T],
        name_of: impl Fn(T) -> &'static str,
    ) -> Result<T, Self> {
        variants
            .iter()
            .copied()
            .find(|&variant| name_of(variant) == name)
            .ok_or_else(|| Self {
                name: name.to_owned(),
                known: variants.iter().copied().map(name_of).collect(),
            })
    }
}

/// What makes two docs copies of each other, together with their `n`.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum DocKey {
    /// The harness's own id for the record, such as Claude Code's `uuid`.
    Record(String),
    /// For records without an id: the line, within its stream.
    Line { stream: StreamId, digest: Digest },
    /// For a stub, whose id may be in the bytes it dropped: the whole line's
    /// digest, across streams.
    Stub(Digest),
}

impl DocKey {
    #[must_use]
    pub fn view(&self) -> KeyRef<'_> {
        match self {
            Self::Record(id) => KeyRef::Record(id),
            Self::Line { stream, digest } => KeyRef::Line {
                stream,
                digest: *digest,
            },
            Self::Stub(digest) => KeyRef::Stub(*digest),
        }
    }
}

/// A [`DocKey`] borrowed from a parsed entry.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum KeyRef<'b> {
    Record(&'b str),
    Line {
        stream: &'b StreamId,
        digest: Digest,
    },
    Stub(Digest),
}

impl KeyRef<'_> {
    #[must_use]
    pub fn to_key(&self) -> DocKey {
        match *self {
            Self::Record(id) => DocKey::Record(id.to_owned()),
            Self::Line { stream, digest } => DocKey::Line {
                stream: stream.clone(),
                digest,
            },
            Self::Stub(digest) => DocKey::Stub(digest),
        }
    }
}

/// A doc as a reader of the index gets it, owning its fields.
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

/// A [`Doc`] as [`IndexRead::docs_of`] returns it: without its key, and
/// with the length of its text, in bytes, in place of the text.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DocMeta {
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub len: usize,
}

impl Doc {
    #[must_use]
    pub fn meta(&self) -> DocMeta {
        DocMeta {
            id: self.id,
            ts: self.ts,
            session: self.session.clone(),
            agent: self.agent.clone(),
            kind: self.kind,
            tool: self.tool.clone(),
            call: self.call.clone(),
            len: self.text.len(),
        }
    }

    #[must_use]
    pub fn view(&self) -> DocRef<'_> {
        DocRef {
            id: self.id,
            key: self.key.view(),
            ts: self.ts,
            session: self.session.as_ref().map(|session| session.0.as_str()),
            agent: self.agent.as_deref(),
            kind: self.kind,
            tool: self.tool.as_deref(),
            call: self.call.as_deref(),
            text: &self.text,
            truncated: self.truncated,
        }
    }
}

/// A [`Doc`] as a parser makes it: borrowing from its entry where the bytes
/// are there as they are, and from the batch's arena where they had to be
/// rewritten, so that parsing a batch makes no allocations per doc.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DocRef<'b> {
    pub id: DocId,
    pub key: KeyRef<'b>,
    pub ts: Option<Timestamp>,
    pub session: Option<&'b str>,
    pub agent: Option<&'b str>,
    pub kind: Kind,
    pub tool: Option<&'b str>,
    pub call: Option<&'b str>,
    pub text: &'b str,
    pub truncated: bool,
}

impl DocRef<'_> {
    #[must_use]
    pub fn to_doc(&self) -> Doc {
        Doc {
            id: self.id,
            key: self.key.to_key(),
            ts: self.ts,
            session: self.session.map(SessionId::from),
            agent: self.agent.map(str::to_owned),
            kind: self.kind,
            tool: self.tool.map(str::to_owned),
            call: self.call.map(str::to_owned),
            text: self.text.to_owned(),
            truncated: self.truncated,
        }
    }
}

/// Turns one entry into docs. Depends on nothing but the entry, so an index
/// rebuilt from the log gets the same docs.
pub trait Parser: Send + Sync {
    /// Appends the docs of `entry` to `out`, allocating what they cannot
    /// borrow from `entry` in `arena`.
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>);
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

    /// Appends the docs of `entry` to `out`, as its harness's parser makes
    /// them with their ids cut to [`MAX_ID_BYTES`]; none for a harness
    /// without one.
    pub fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        if let Some(parser) = self.harnesses.get(&entry.harness) {
            let start = out.len();
            parser.parse(entry, arena, out);
            for doc in &mut out[start..] {
                for id in [
                    &mut doc.session,
                    &mut doc.agent,
                    &mut doc.tool,
                    &mut doc.call,
                ]
                .into_iter()
                .flatten()
                {
                    *id = &id[..id.floor_char_boundary(MAX_ID_BYTES)];
                }
            }
        }
    }
}
