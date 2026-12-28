#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod ends;
mod handle;
mod indexer;
mod indexes;
mod memory;
mod tree;
mod trigram;
mod verify;
mod watch;

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::ops::Range;

pub use bumpalo::Bump;
pub use handle::{HandlePrefix, PrefixError, Printed, RefError, RefPrefix, SessionHandle};
pub use indexer::{IndexError, Indexed, Indexer, Recovery, Step};
pub use indexes::{Indexes, Indexing, MemoryIndexes};
pub use memory::MemoryIndex;
pub use strum::VariantArray;
pub use tree::SessionTree;
pub use trigram::{NulInTerm, match_expression, trigrams};
pub use verify::{Checked, Finding, Opened, ScrubbedLog, Verifiable, Verifier};
pub use watch::{Heartbeat, Skips, Watch};

use crate::log::{
    Digest, Entry, Harness, Kept, Lsn, StorageError, StreamId, TopicId, TrainError, Trainable,
    Trained,
};
use crate::search::{Candidate, MAX_CANDIDATES};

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

    /// Returns the docs of each of `entries` as [`Doc::meta`] gives them,
    /// with the entry's printed reference, or `None` for one the index does
    /// not hold with that topic chain at that LSN. A store that others write
    /// reads them all from one state of the index.
    fn docs_of(&self, entries: &[Checkpoint]) -> Result<Vec<Option<EntryDocs>>, StorageError> {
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

    /// Returns the first [`Kind::ToolCall`] doc of `session` with `call` in
    /// [`DocId`] order, none past `upto`.
    fn first_call(
        &self,
        session: SessionHandle,
        call: &str,
        upto: Lsn,
    ) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        Ok(self
            .scan(None, upto, usize::MAX)?
            .into_iter()
            .find(|doc| {
                doc.kind == Kind::ToolCall
                    && doc.session == Some(session)
                    && doc.call.as_deref() == Some(call)
            })
            .map(|doc| (doc.id, doc.tool)))
    }

    /// Returns the docs whose own session is `session` in [`DocId`] order,
    /// none past `upto`.
    fn docs_of_session(&self, session: SessionHandle, upto: Lsn) -> Result<Vec<Doc>, StorageError> {
        Ok(self
            .scan(None, upto, usize::MAX)?
            .into_iter()
            .filter(|doc| doc.session == Some(session))
            .collect())
    }

    /// Returns what the session's handle was derived from, if the index
    /// holds a row for it.
    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError>;

    /// Returns every session the index holds a row for that no doc names,
    /// in handle order, read from one state of the index.
    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError>;

    /// Returns the parent link the index holds for `child`.
    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError>;

    /// Returns the parent links the index holds that the entry at `lsn`
    /// stated, in the order of their children's handles.
    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError>;

    /// Returns the parent links the index holds that name `parent`, in the
    /// order of their children's handles.
    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError>;

    /// Returns up to `limit` of the sessions the index holds whose handles
    /// start with `prefix`, in handle order: those it holds a row for, and
    /// each session without one that a parent link names as parent and
    /// whose tree holds a doc whose stored main session is in that tree.
    fn sessions_starting(
        &self,
        prefix: &HandlePrefix,
        limit: usize,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        Ok(held_sessions(self)?
            .into_iter()
            .filter(|handle| prefix.matches(&handle.0))
            .take(limit)
            .collect())
    }

    /// Returns `handle` as printed among the sessions the index holds, as
    /// [`IndexRead::sessions_starting`] gives them.
    fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
        Ok(Printed::handle(
            &handle.0,
            held_sessions(self)?.into_iter().map(|session| session.0),
        ))
    }

    /// Returns up to `limit` of the entries the index holds docs for whose
    /// topic chain begins with `prefix`, in the order of their topic chains'
    /// first 4 bytes, then of their LSN.
    fn entries_starting(
        &self,
        prefix: &RefPrefix,
        limit: usize,
    ) -> Result<Vec<Checkpoint>, StorageError> {
        let mut entries: Vec<Checkpoint> = with_docs(self)?
            .into_iter()
            .filter(|entry| prefix.matches(&entry.topic_chain))
            .collect();
        entries.sort_by(|a, b| {
            (&a.topic_chain.as_bytes()[..4], a.lsn).cmp(&(&b.topic_chain.as_bytes()[..4], b.lsn))
        });
        entries.truncate(limit);
        Ok(entries)
    }

    /// Returns the reference of `entry` as printed among the entries the
    /// index holds docs for.
    fn printed_entry(&self, entry: Checkpoint) -> Result<Printed, StorageError> {
        Ok(Printed::reference(
            &entry.topic_chain,
            with_docs(self)?.into_iter().map(|other| other.topic_chain),
        ))
    }

    /// Resolves `prefix` against the entries the index holds docs for, as
    /// of one state of the index.
    fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
        resolve_entry(self, prefix)
    }

    /// Returns the newest doc in the time orders whose session or stored
    /// main session is `session`, or, if no doc names `session`, whose
    /// stored main session is in its tree.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if no such doc exists, as well as if the
    /// store fails.
    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        let docs = self.scan(None, Lsn::MAX, usize::MAX)?;
        let names = |doc: &Doc| doc.session == Some(session) || doc.main == Some(session);
        let tree = if docs.iter().any(names) {
            None
        } else {
            Some(SessionTree::of(self, session, Lsn::MAX)?)
        };
        docs.into_iter()
            .filter(|doc| match &tree {
                None => names(doc),
                Some(tree) => doc.main.is_some_and(|main| tree.contains(main)),
            })
            .max_by_key(|doc| TimeKey::new(doc.ts, doc.id))
            .ok_or_else(|| StorageError::new("no doc offers the session"))
    }
}

/// Returns the sessions that `index`'s docs name, as their session or
/// their stored main session, in handle order.
fn named<I: IndexRead + ?Sized>(index: &I) -> Result<BTreeSet<SessionHandle>, StorageError> {
    Ok(index
        .scan(None, Lsn::MAX, usize::MAX)?
        .iter()
        .flat_map(|doc| [doc.session, doc.main])
        .flatten()
        .collect())
}

/// Returns the sessions `index` holds, in handle order: those its docs
/// name, and those parent links reach from a doc's stored main session,
/// within [`SessionTree::MAX_LINKS`] of them.
fn held_sessions<I: IndexRead + ?Sized>(
    index: &I,
) -> Result<BTreeSet<SessionHandle>, StorageError> {
    let mut held = named(index)?;
    let mains: BTreeSet<SessionHandle> = (index.scan(None, Lsn::MAX, usize::MAX)?.iter())
        .filter_map(|doc| doc.main)
        .collect();
    for main in mains {
        held.extend(SessionTree::walk_up(index, main, Lsn::MAX)?);
    }
    Ok(held)
}

/// Returns the checkpoints of the entries `index` holds docs for, in LSN
/// order.
fn with_docs<I: IndexRead + ?Sized>(index: &I) -> Result<Vec<Checkpoint>, StorageError> {
    let docs = index.scan(None, Lsn::MAX, usize::MAX)?;
    let lsns: BTreeSet<Lsn> = docs.iter().map(|doc| doc.id.lsn).collect();
    lsns.into_iter()
        .map(|lsn| index.checkpoint_at_or_before(lsn))
        .collect()
}

/// Reads what [`IndexRead::resolve_entry`] returns through `index`'s other
/// methods, which must read one state of the index.
///
/// # Errors
///
/// Returns the first error `index` does.
pub fn resolve_entry<I: IndexRead + ?Sized>(
    index: &I,
    prefix: &RefPrefix,
) -> Result<EntryResolution, StorageError> {
    let entries = index.entries_starting(prefix, MAX_CANDIDATES + 1)?;
    Ok(match entries[..] {
        [] => EntryResolution::None {
            position: index.position()?,
        },
        [only] => EntryResolution::One(only),
        ref several => EntryResolution::Many {
            candidates: several
                .iter()
                .take(MAX_CANDIDATES)
                .map(|&entry| Candidate::of_entry(index, entry))
                .collect::<Result<_, _>>()?,
            more: several.len() > MAX_CANDIDATES,
        },
    })
}

/// What an entry reference's prefix names among the entries an index holds
/// docs for.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum EntryResolution {
    /// The one entry whose topic chain begins with the prefix.
    One(Checkpoint),
    /// None, with the index's position as of the same read.
    None { position: Checkpoint },
    /// More than one: the first [`MAX_CANDIDATES`] of them, in the order of
    /// [`IndexRead::entries_starting`], and whether there are more.
    Many {
        candidates: Vec<Candidate>,
        more: bool,
    },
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
) -> Result<Vec<Option<EntryDocs>>, StorageError> {
    entries
        .iter()
        .map(|&entry| {
            let Some(docs) = held(index, entry)? else {
                return Ok(None);
            };
            Ok(Some(EntryDocs {
                reference: index.printed_entry(entry)?,
                docs: docs
                    .iter()
                    .map(|doc| doc.meta(index))
                    .collect::<Result<_, _>>()?,
            }))
        })
        .collect()
}

/// The docs of an entry as [`IndexRead::docs_of`] returns them, with the
/// entry's reference as printed.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct EntryDocs {
    pub reference: Printed,
    pub docs: Vec<DocMeta>,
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

    /// Stores `batch.docs`, `batch.links` and a checkpoint at each of its
    /// entries all at once, making the last one the position. A doc whose
    /// [`DocKey`] and `n` are already stored is skipped. A
    /// [`Kind::ToolOutput`] doc without a tool takes the tool of the first
    /// stored [`Kind::ToolCall`] with the same session and `call`, if any. A
    /// link is stored only if [`LinkRef::to_link`] gives one and the index
    /// holds no link for its child yet.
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

    /// Drops every checkpoint, doc and link past `to`, making `to` the
    /// position.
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

    /// Returns the index's trainable bytes, what [`Doc::trainable`] each
    /// doc it holds adds, and those of its newest dictionary.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn trainable(&self) -> Result<Trainable, StorageError>;

    /// Trains how the index stores the docs applied from now on, on what
    /// [`Sampling`](crate::log::Sampling) takes of its newest docs within
    /// `sample` bytes. Returns `None` without training unless the index has
    /// trainable bytes past its newest dictionary's.
    ///
    /// # Errors
    ///
    /// Returns [`TrainError::TooSmall`] if the sample is too small,
    /// [`TrainError::Failed`] if nothing could be trained from it, and
    /// [`TrainError::Storage`] if the store fails, a doc of the sample whose
    /// text does not read back included.
    fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError>;

    /// Returns the trainable bytes of the index's skipped training, if it
    /// has one.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails.
    fn skipped_training(&self) -> Result<Option<u64>, StorageError>;

    /// Makes `trained` the trainable bytes of the index's skipped training,
    /// until a training, a rewind or a reset clears them. An index with no
    /// header keeps none.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the store fails; the index is then
    /// unchanged.
    fn skip_training(&mut self, trained: u64) -> Result<(), StorageError>;
}

/// What an index was built from: the topic, the version of the parsers and
/// the line ceiling.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Header {
    pub topic: TopicId,
    pub parsers: u32,
    pub line_ceiling: u64,
}

/// The topic chain at an LSN the index has applied.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Checkpoint {
    pub lsn: Lsn,
    pub topic_chain: Digest,
}

/// Docs and parent links parsed from one batch of entries, borrowing from
/// the entries and the batch's arena, and the topic chain at each entry from
/// the one just past the index's position on, so that the index knows the
/// chain at every LSN it holds docs for.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Batch<'b> {
    pub docs: Vec<DocRef<'b>>,
    pub links: Vec<LinkRef<'b>>,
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
    /// Panics if the batch has no entries, if the docs are not in
    /// [`DocId`] order between `position` and the batch's last entry, or if
    /// the links are not in LSN order between them.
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
        let mut previous = position.next();
        for link in &self.links {
            assert!(link.lsn >= previous, "links out of order");
            assert!(link.lsn <= upto, "link past the batch");
            previous = link.lsn;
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

impl fmt::Display for DocId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.lsn, self.n)
    }
}

/// Milliseconds since the Unix epoch.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Timestamp(pub i64);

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

/// A doc's place in the time orders: its time, then its [`DocId`]. A doc
/// without a time sorts as the earliest possible one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TimeKey {
    pub ts: Timestamp,
    pub doc: DocId,
}

impl TimeKey {
    /// The time of a doc that has none.
    pub const UNDATED: Timestamp = Timestamp(i64::MIN);

    #[must_use]
    pub fn new(ts: Option<Timestamp>, doc: DocId) -> Self {
        Self {
            ts: ts.unwrap_or(Self::UNDATED),
            doc,
        }
    }
}

/// What makes two docs copies of each other, together with their `n`.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum DocKey {
    /// The harness's own id for the record, such as Claude Code's `uuid`.
    Record(String),
    /// For records without an id: the line, within its stream.
    Line { stream: StreamId, digest: Digest },
    /// For a doc of a line's two ends, whose id may be in the bytes it
    /// dropped: the whole line's digest, across streams.
    Stub(Digest),
    /// For a skipped or a lost entry's placeholder: the line, within its
    /// stream. No parser gives it, so a placeholder is a copy only of
    /// another placeholder.
    Placeholder { stream: StreamId, digest: Digest },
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
            Self::Placeholder { stream, digest } => KeyRef::Placeholder {
                stream,
                digest: *digest,
            },
        }
    }
}

/// A [`DocKey`] borrowed from an entry.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum KeyRef<'b> {
    Record(&'b str),
    Line {
        stream: &'b StreamId,
        digest: Digest,
    },
    Stub(Digest),
    Placeholder {
        stream: &'b StreamId,
        digest: Digest,
    },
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
            Self::Placeholder { stream, digest } => DocKey::Placeholder {
                stream: stream.clone(),
                digest,
            },
        }
    }
}

/// A doc as a reader of the index gets it, owning its fields.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Doc {
    pub id: DocId,
    pub key: DocKey,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionHandle>,
    /// The stored main session: the one the doc's entry states, else its own
    /// session. Only on a doc with a session.
    pub main: Option<SessionHandle>,
    pub kind: Kind,
    pub tool: Option<String>,
    /// The harness's id for a tool invocation, on [`Kind::ToolCall`] and
    /// [`Kind::ToolOutput`] docs.
    pub call: Option<String>,
    pub text: String,
    pub truncated: bool,
}

/// A [`Doc`] as [`IndexRead::docs_of`] returns it: without its key, with
/// its handles and its tool as printed ([`Doc::printed_tool`] in the index
/// as read), and with the length of its text, in bytes, in place of the
/// text.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DocMeta {
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<Printed>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub len: usize,
    pub truncated: bool,
}

impl Doc {
    /// Returns what a doc whose text is `len` bytes adds to its index's
    /// trainable bytes: as for an entry, up to
    /// [`Kept::TRAINABLE_PREFIX`], and none if it is `truncated`.
    #[must_use]
    pub fn trainable(len: u64, truncated: bool) -> u64 {
        if truncated {
            0
        } else {
            len.min(Kept::TRAINABLE_PREFIX)
        }
    }

    /// Returns the doc as [`IndexRead::docs_of`] gives it, its handles
    /// printed among those of `index` and its tool as printed in `index` as
    /// read ([`Doc::printed_tool`]).
    ///
    /// # Errors
    ///
    /// Returns the first error `index` does.
    pub fn meta<I: IndexRead + ?Sized>(&self, index: &I) -> Result<DocMeta, StorageError> {
        Ok(DocMeta {
            id: self.id,
            ts: self.ts,
            session: self
                .session
                .map(|session| index.printed_session(session))
                .transpose()?,
            kind: self.kind,
            tool: self.printed_tool(index, Lsn::MAX)?,
            call: self.call.clone(),
            len: self.text.len(),
            truncated: self.truncated,
        })
    }

    /// Returns the tool the doc prints among the docs of `index` up to
    /// `upto`: its own, or for a [`Kind::ToolOutput`] stored without one,
    /// that of the first [`Kind::ToolCall`] of its session with its call.
    ///
    /// # Errors
    ///
    /// Returns the error of `index`.
    pub fn printed_tool<I: IndexRead + ?Sized>(
        &self,
        index: &I,
        upto: Lsn,
    ) -> Result<Option<String>, StorageError> {
        Self::printed_tool_of(
            index,
            self.tool.as_deref(),
            self.kind,
            self.session,
            self.call.as_deref(),
            upto,
        )
    }

    /// Returns what [`Doc::printed_tool`] does for a doc of `kind` and
    /// `session` that stores `tool` and names `call`.
    ///
    /// # Errors
    ///
    /// Returns the error of `index`.
    pub fn printed_tool_of<I: IndexRead + ?Sized>(
        index: &I,
        tool: Option<&str>,
        kind: Kind,
        session: Option<SessionHandle>,
        call: Option<&str>,
        upto: Lsn,
    ) -> Result<Option<String>, StorageError> {
        match (tool, kind, session, call) {
            (None, Kind::ToolOutput, Some(session), Some(call)) => Ok(index
                .first_call(session, call, upto)?
                .and_then(|(_, tool)| tool)),
            (tool, ..) => Ok(tool.map(str::to_owned)),
        }
    }
}

/// A doc as a parser makes it, naming its session and the main session its
/// entry states by their ids: borrowing from its entry where the bytes are
/// there as they are, and from the batch's arena where they had to be
/// rewritten, so that parsing a batch makes no allocations per doc.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DocRef<'b> {
    pub id: DocId,
    pub key: KeyRef<'b>,
    pub ts: Option<Timestamp>,
    /// Of the entry the doc was parsed from.
    pub harness: &'b Harness,
    pub session: Option<&'b str>,
    /// The main session the entry states, if it states one.
    pub main: Option<&'b str>,
    pub kind: Kind,
    pub tool: Option<&'b str>,
    pub call: Option<&'b str>,
    pub text: &'b str,
    pub truncated: bool,
}

impl DocRef<'_> {
    /// Returns the doc as the index of `topic` holds it, its ids replaced by
    /// their handles; a doc without a session has no stored main session.
    #[must_use]
    pub fn to_doc(&self, topic: TopicId) -> Doc {
        let rows = self.rows(topic);
        Doc {
            id: self.id,
            key: self.key.to_key(),
            ts: self.ts,
            session: rows.session.map(|(handle, _)| handle),
            main: rows.main.map(|(handle, _)| handle),
            kind: self.kind,
            tool: self.tool.map(str::to_owned),
            call: self.call.map(str::to_owned),
            text: self.text.to_owned(),
            truncated: self.truncated,
        }
    }

    /// Returns the rows of the doc's session and stored main session in the
    /// index of `topic`, which the doc makes there unless it is a copy.
    #[must_use]
    pub fn rows(&self, topic: TopicId) -> Rows {
        let row = |session: &str| {
            let handle = SessionHandle::derive(topic, self.harness, session);
            let row = SessionRow {
                harness: self.harness.clone(),
                session: session.to_owned(),
            };
            (handle, row)
        };
        Rows {
            session: self.session.map(row),
            main: self
                .session
                .map(|session| row(self.main.unwrap_or(session))),
        }
    }
}

/// A parent link as a parser states it: the entry at `lsn` says that the
/// session `child` was started within the session `parent`, both named by
/// their ids under `harness`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LinkRef<'b> {
    pub lsn: Lsn,
    pub harness: &'b Harness,
    pub child: &'b str,
    pub parent: &'b str,
}

impl LinkRef<'_> {
    /// Returns the link as the index of `topic` names it, or `None` for a
    /// link whose child and parent are the same session, which is never
    /// stored.
    #[must_use]
    pub fn to_link(&self, topic: TopicId) -> Option<Link> {
        let child = SessionHandle::derive(topic, self.harness, self.child);
        let parent = SessionHandle::derive(topic, self.harness, self.parent);
        (child != parent).then_some(Link {
            child,
            parent,
            lsn: self.lsn,
        })
    }
}

/// A parent link as the index holds it, stated by the entry at `lsn`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Link {
    pub child: SessionHandle,
    pub parent: SessionHandle,
    pub lsn: Lsn,
}

/// What a parser yields for one entry.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct Yielded<'b> {
    pub docs: Vec<DocRef<'b>>,
    pub links: Vec<LinkRef<'b>>,
}

/// What a session's handle is derived from, but its topic.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionRow {
    pub harness: Harness,
    /// The session's id as its parser gave it, cut to
    /// [`Parsers::MAX_SESSION_ID_BYTES`].
    pub session: String,
}

/// The rows a doc names, each with its handle.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Rows {
    pub session: Option<(SessionHandle, SessionRow)>,
    pub main: Option<(SessionHandle, SessionRow)>,
}

/// Turns one entry into docs and parent links. Depends on nothing but the
/// entry, so an index rebuilt from the log gets the same docs and links.
pub trait Parser: Send + Sync {
    /// Appends the docs and the parent links of `entry` to `out`, allocating
    /// what they cannot borrow from `entry` in `arena`.
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>);

    /// Returns what the doc of the two ends of an entry of the stream at
    /// `path` is, from the path alone, or `None` if such an entry yields no
    /// doc.
    fn path_gives<'b>(&self, _path: &'b [u8]) -> Option<PathGives<'b>> {
        Some(PathGives::NOTHING)
    }
}

/// The kind, the session and the call of the doc of an entry's two ends,
/// as its stream path gives them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PathGives<'b> {
    pub kind: Kind,
    pub session: Option<&'b str>,
    pub call: Option<&'b str>,
}

impl PathGives<'_> {
    /// What a path that gives no kind, session or call gives.
    pub const NOTHING: Self = Self {
        kind: Kind::Other,
        session: None,
        call: None,
    };
}

/// The parser for each harness. Entries of other harnesses yield no docs.
pub struct Parsers {
    version: u32,
    line_ceiling: u64,
    ceiling: usize,
    room: usize,
    harnesses: HashMap<Harness, Box<dyn Parser>>,
}

impl Parsers {
    /// Longest session id, of a doc's session or main session or of either
    /// end of a parent link, that a parser gives, in bytes; longer ones are
    /// cut at a character boundary.
    pub const MAX_SESSION_ID_BYTES: usize = 1024;

    /// Longest name of a tool, or call id, that a parser gives, in bytes;
    /// longer ones are cut at a character boundary.
    pub const MAX_TOOL_AND_CALL_BYTES: usize = 128;

    /// `version` and `line_ceiling` go into the index's [`Header`]; changing
    /// either rebuilds every index. Bump `version` with any change to what
    /// indexing makes of an entry. No doc's text is longer than
    /// `line_ceiling`.
    ///
    /// # Panics
    ///
    /// Panics if `line_ceiling` is 0 or does not fit in memory; the
    /// configuration holds it to at least 4,352 bytes and at most 16 MiB.
    #[must_use]
    pub fn new(version: u32, line_ceiling: u64) -> Self {
        let ceiling = usize::try_from(line_ceiling)
            .ok()
            .filter(|&ceiling| ceiling > 0)
            .expect("a line ceiling of at least one byte that fits in memory");
        Self {
            version,
            line_ceiling,
            ceiling,
            room: ceiling - 1,
            harnesses: HashMap::new(),
        }
    }

    #[must_use]
    pub fn with(mut self, harness: Harness, parser: Box<dyn Parser>) -> Self {
        self.harnesses.insert(harness, parser);
        self
    }

    #[must_use]
    pub fn header(&self, topic: TopicId) -> Header {
        Header {
            topic,
            parsers: self.version,
            line_ceiling: self.line_ceiling,
        }
    }

    /// Appends the docs and the parent links of `entry` to `out`, and returns
    /// whether `entry`'s harness has a parser: none and `false` for a harness
    /// without one. The docs and links are as its harness's parser makes them
    /// with their session ids cut to [`Self::MAX_SESSION_ID_BYTES`] and their
    /// tools and calls to [`Self::MAX_TOOL_AND_CALL_BYTES`]. An entry whose
    /// doc could be longer than the line ceiling is not parsed: its parser is
    /// given only its stream path, its doc is of its two ends, within the
    /// ceiling, and it states no link.
    pub fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) -> bool {
        if let Some(parser) = self.harnesses.get(&entry.harness) {
            let (docs, links) = (out.docs.len(), out.links.len());
            if let Some((first, last)) = self.two_ends(&entry.kept) {
                out.docs.extend(
                    parser
                        .path_gives(&entry.stream.path)
                        .map(|gives| DocRef::ends(entry, first, last, gives, arena)),
                );
            } else {
                parser.parse(entry, arena, out);
            }
            let cut = |max: usize| move |id: &mut &'b str| *id = &id[..id.floor_char_boundary(max)];
            let cut_session_id = cut(Self::MAX_SESSION_ID_BYTES);
            let cut_tool_or_call = cut(Self::MAX_TOOL_AND_CALL_BYTES);
            for doc in &mut out.docs[docs..] {
                [&mut doc.session, &mut doc.main]
                    .into_iter()
                    .flatten()
                    .for_each(cut_session_id);
                [&mut doc.tool, &mut doc.call]
                    .into_iter()
                    .flatten()
                    .for_each(cut_tool_or_call);
            }
            for link in &mut out.links[links..] {
                cut_session_id(&mut link.child);
                cut_session_id(&mut link.parent);
            }
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use proptest::prelude::*;

    use super::{
        Bump, DocId, DocKey, DocRef, KeyRef, Kind, LinkRef, Parser, Parsers, PathGives,
        SessionHandle, Timestamp, Yielded,
    };
    use crate::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId, TopicId};

    fn text_of(bytes: &[u8]) -> String {
        DocRef::text_of(bytes, &Bump::new()).to_owned()
    }

    const CEILING: u64 = 4352;
    const C: usize = 4352;

    struct Raw;

    impl Parser for Raw {
        fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
            out.docs.extend(match &entry.kept {
                Kept::Whole(line) => Some(DocRef {
                    id: DocId {
                        lsn: entry.lsn,
                        n: 0,
                    },
                    key: KeyRef::Record("record"),
                    ts: None,
                    harness: &entry.harness,
                    session: None,
                    main: None,
                    kind: Kind::Prompt,
                    tool: None,
                    call: None,
                    text: DocRef::text_of(line, arena),
                    truncated: false,
                }),
                Kept::Stub { prefix, suffix, .. } => Some(DocRef::ends(
                    entry,
                    prefix,
                    suffix,
                    PathGives::NOTHING,
                    arena,
                )),
                Kept::Lost { .. } => None,
            });
        }
    }

    /// Gives the doc of an entry's two ends the kind `ToolOutput` and the
    /// whole stream path as its session and its call, and none for the path
    /// `none`.
    struct Pathed;

    impl Parser for Pathed {
        fn parse<'b>(&self, _: &'b Entry, _: &'b Bump, _: &mut Yielded<'b>) {
            panic!("an entry over the line ceiling is given to no parser");
        }

        fn path_gives<'b>(&self, path: &'b [u8]) -> Option<PathGives<'b>> {
            let path = str::from_utf8(path).unwrap();
            (path != "none").then_some(PathGives {
                kind: Kind::ToolOutput,
                session: Some(path),
                call: Some(path),
            })
        }
    }

    /// Gives the line as every id of its one doc and of its one link.
    struct Echo;

    impl Parser for Echo {
        fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
            let Kept::Whole(line) = &entry.kept else {
                panic!("test lines are whole");
            };
            let id = str::from_utf8(line).unwrap();
            out.docs.push(DocRef {
                id: DocId {
                    lsn: entry.lsn,
                    n: 0,
                },
                key: KeyRef::Record("record"),
                ts: None,
                harness: &entry.harness,
                session: Some(id),
                main: Some(id),
                kind: Kind::ToolCall,
                tool: Some(id),
                call: Some(id),
                text: "text",
                truncated: false,
            });
            out.links.push(LinkRef {
                lsn: entry.lsn,
                harness: &entry.harness,
                child: id,
                parent: id,
            });
        }
    }

    const STORED: Timestamp = Timestamp(1_791_266_614_806);

    fn parsers() -> Parsers {
        Parsers::new(1, CEILING)
            .with("raw".into(), Box::new(Raw))
            .with("pathed".into(), Box::new(Pathed))
            .with("echo".into(), Box::new(Echo))
    }

    fn entry(harness: &str, kept: Kept) -> Entry {
        entry_at("s.jsonl", harness, kept)
    }

    fn entry_at(path: &str, harness: &str, kept: Kept) -> Entry {
        Entry {
            lsn: Lsn(3),
            stream: StreamId::new(IdentityId([1; 16]), path.to_owned()),
            harness: harness.into(),
            generation: 0,
            seq: 0,
            offset: 0,
            len: kept.len(),
            digest: Digest::of(b"the whole line"),
            kept,
            redacted: false,
            stored_digest: Digest::EMPTY_CHAIN,
            topic_chain: Digest::EMPTY_CHAIN,
            stored: STORED,
        }
    }

    fn parse(entry: &Entry) -> Vec<super::Doc> {
        let arena = Bump::new();
        let mut out = Yielded::default();
        parsers().parse(entry, &arena, &mut out);
        out.docs
            .iter()
            .map(|doc| doc.to_doc(TopicId([2; 16])))
            .collect()
    }

    fn whole(line: Vec<u8>) -> Entry {
        entry("raw", Kept::Whole(Bytes::from(line)))
    }

    fn stub(prefix: usize, suffix: usize) -> Entry {
        entry(
            "raw",
            Kept::Stub {
                prefix: Bytes::from(vec![b'p'; prefix]),
                suffix: Bytes::from(vec![b's'; suffix]),
                chaining_values: Bytes::new(),
            },
        )
    }

    fn line(len: usize) -> Vec<u8> {
        b"abcdefghijklmnopqrstuvwxyz"
            .iter()
            .copied()
            .cycle()
            .take(len)
            .collect()
    }

    #[test]
    fn a_whole_line_of_the_line_ceiling_is_parsed() {
        let docs = parse(&whole(line(C)));
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0].kind, Kind::Prompt);
        assert_eq!(docs[0].text.len(), C);
    }

    #[test]
    fn a_whole_line_over_the_line_ceiling_is_one_doc_of_its_two_ends() {
        for len in [C + 1, 16 << 20] {
            let line = line(len);
            let entry = whole(line.clone());
            let docs = parse(&entry);
            assert_eq!(docs.len(), 1);
            let doc = &docs[0];
            assert_eq!(doc.id, DocId { lsn: Lsn(3), n: 0 });
            assert_eq!(doc.kind, Kind::Other);
            assert_eq!(doc.key, DocKey::Stub(entry.digest));
            assert_eq!(doc.session, None);
            assert_eq!(doc.ts, Some(STORED));
            assert!(doc.truncated);
            assert_eq!(doc.text.len(), C);
            let (first, last) = doc.text.split_once('\n').unwrap();
            assert_eq!(first.as_bytes(), &line[..first.len()]);
            assert_eq!(last.as_bytes(), &line[len - last.len()..]);
            assert_eq!(first.len(), (C - 1) / 2);
        }
    }

    #[test]
    fn the_doc_of_two_ends_over_the_line_ceiling_has_the_kind_and_cut_ids_its_path_gives() {
        let path = "p".repeat(Parsers::MAX_SESSION_ID_BYTES + 72);
        let entry = entry_at(&path, "pathed", Kept::Whole(Bytes::from(line(C + 1))));
        let docs = parse(&entry);
        assert_eq!(docs.len(), 1);
        let doc = &docs[0];
        assert_eq!(doc.kind, Kind::ToolOutput);
        assert_eq!(
            doc.session,
            Some(SessionHandle::derive(
                TopicId([2; 16]),
                &"pathed".into(),
                &path[..Parsers::MAX_SESSION_ID_BYTES]
            ))
        );
        assert_eq!(
            doc.call.as_deref(),
            Some(&path[..Parsers::MAX_TOOL_AND_CALL_BYTES])
        );
        assert_eq!(
            doc.key,
            DocKey::Line {
                stream: entry.stream.clone(),
                digest: entry.digest
            }
        );
        assert_eq!(doc.ts, Some(STORED));
        assert!(doc.truncated);
        assert_eq!(doc.text.len(), C);
    }

    #[test]
    fn session_ids_are_cut_at_1024_bytes_and_tools_and_calls_at_128() {
        let cases = [
            (
                format!("{}é{}", "s".repeat(1023), "b".repeat(9)),
                "s".repeat(1023),
                "s".repeat(128),
            ),
            (
                format!("{}é{}", "t".repeat(127), "b".repeat(1000)),
                format!("{}é{}", "t".repeat(127), "b".repeat(895)),
                "t".repeat(127),
            ),
            ("w".repeat(1024), "w".repeat(1024), "w".repeat(128)),
        ];
        for (line, session, tool) in cases {
            let entry = entry("echo", Kept::Whole(Bytes::from(line.clone())));
            let arena = Bump::new();
            let mut out = Yielded::default();
            parsers().parse(&entry, &arena, &mut out);
            let [doc] = &out.docs[..] else {
                panic!("one doc");
            };
            assert_eq!(
                [doc.session, doc.main],
                [Some(session.as_str()); 2],
                "{line}"
            );
            assert_eq!([doc.tool, doc.call], [Some(tool.as_str()); 2], "{line}");
            let [link] = &out.links[..] else {
                panic!("one link");
            };
            assert_eq!([link.child, link.parent], [session.as_str(); 2], "{line}");
        }
    }

    #[test]
    fn an_entry_over_the_line_ceiling_whose_path_gives_no_doc_yields_none() {
        let entry = entry_at("none", "pathed", Kept::Whole(Bytes::from(line(C + 1))));
        assert_eq!(parse(&entry), []);
    }

    #[test]
    fn a_stub_whose_text_would_pass_the_line_ceiling_is_cut_to_two_ends_within_it() {
        let within = stub(C - 9, 8);
        assert!(parsers().two_ends(&within.kept).is_none());
        let parsed = parse(&within);
        assert_eq!(parsed.len(), 1);
        assert_eq!(
            parsed[0].text,
            format!("{}\n{}", "p".repeat(C - 9), "s".repeat(8))
        );

        for (prefix, suffix, first_len) in [
            (1024, C - 1024, 1024),
            (C, 8, C - 9),
            (8, 16 << 20, 8),
            (4096, 300, 4051),
            (16 << 20, 16 << 20, (C - 1) / 2),
        ] {
            let entry = stub(prefix, suffix);
            let docs = parse(&entry);
            assert_eq!(docs.len(), 1);
            let doc = &docs[0];
            assert_eq!((doc.kind, doc.truncated), (Kind::Other, true));
            assert_eq!(doc.key, DocKey::Stub(entry.digest));
            let (first, last) = doc.text.split_once('\n').unwrap();
            assert!(first.bytes().all(|b| b == b'p') && last.bytes().all(|b| b == b's'));
            assert_eq!(first.len(), first_len, "{prefix} {suffix}");
            assert_eq!(doc.text.len(), C, "{prefix} {suffix}");
        }
    }

    proptest! {
        #[test]
        fn two_ends_take_the_line_ceiling_less_their_line_break(
            ceiling in 2..64_u64,
            prefix in proptest::collection::vec(any::<u8>(), 1..96),
            suffix in proptest::collection::vec(any::<u8>(), 1..96),
            ascii in any::<bool>(),
        ) {
            let to_ascii = |bytes: Vec<u8>| -> Vec<u8> {
                if ascii { bytes.iter().map(|b| b'a' + b % 26).collect() } else { bytes }
            };
            let (prefix, suffix) = (to_ascii(prefix), to_ascii(suffix));
            let parsers = Parsers::new(1, ceiling).with("raw".into(), Box::new(Raw));
            let c = usize::try_from(ceiling).unwrap();
            let line = Kept::Whole(Bytes::from([prefix.clone(), suffix.clone()].concat()));
            let stub = Kept::Stub {
                prefix: Bytes::from(prefix),
                suffix: Bytes::from(suffix),
                chaining_values: Bytes::new(),
            };
            prop_assert_eq!(parsers.two_ends(&line).is_some(), line.len() > c as u64);
            prop_assert_eq!(parsers.two_ends(&stub).is_some(), stub.len() >= c as u64);
            for kept in [line, stub] {
                let Some((first, last)) = parsers.two_ends(&kept) else {
                    continue;
                };
                prop_assert_eq!(first.len() + 1 + last.len(), c);
                let entry = entry("raw", kept.clone());
                let arena = Bump::new();
                let mut out = Yielded::default();
                parsers.parse(&entry, &arena, &mut out);
                prop_assert!(out.docs[0].text.len() <= c);
                if ascii {
                    prop_assert_eq!(out.docs[0].text.len(), c);
                }
            }
        }
    }

    #[test]
    fn a_character_cut_at_an_end_becomes_a_question_mark() {
        let mut line = "é".repeat(C).into_bytes();
        line.push(b'z');
        let docs = parse(&whole(line));
        let (first, last) = docs[0].text.split_once('\n').unwrap();
        assert!(
            first.ends_with('?') && last.starts_with('?'),
            "{first} {last}"
        );
        assert!(docs[0].text.len() <= C);
    }

    #[test]
    fn an_entry_of_a_harness_without_a_parser_yields_no_doc_whatever_its_length() {
        let arena = Bump::new();
        let mut out = Yielded::default();
        let entry = entry("none", Kept::Whole(Bytes::from(line(C + 1))));
        parsers().parse(&entry, &arena, &mut out);
        assert_eq!(out, Yielded::default());
    }

    #[test]
    fn the_header_names_the_parsers_version_and_the_line_ceiling() {
        let header = parsers().header(TopicId([2; 16]));
        assert_eq!(
            (header.topic, header.parsers, header.line_ceiling),
            (TopicId([2; 16]), 1, CEILING)
        );
    }

    #[test]
    fn each_run_of_invalid_bytes_becomes_one_question_mark() {
        assert_eq!(text_of(b"\xff\xff\x41\xff"), "?A?");
        assert_eq!(text_of(b"a\xe2\x82"), "a?");
        assert_eq!(text_of(b"\xf0\x9f\xff\xc3"), "?");
        assert_eq!(text_of(b"\xff\0\xff"), "??");
    }

    #[test]
    fn valid_text_is_kept_but_for_nul_bytes() {
        assert_eq!(text_of("a\u{fffd}é€😀".as_bytes()), "a\u{fffd}é€😀");
        assert_eq!(text_of(b"a\0b\0"), "ab");
        assert_eq!(text_of(b""), "");
    }

    #[test]
    fn doc_id_displays_as_lsn_colon_n() {
        assert_eq!(DocId { lsn: Lsn(12), n: 0 }.to_string(), "12:0");
        assert_eq!(DocId { lsn: Lsn(99), n: 7 }.to_string(), "99:7");
    }

    proptest! {
        #[test]
        fn text_is_never_longer_than_its_bytes(bytes: Vec<u8>) {
            let text = text_of(&bytes);
            prop_assert!(text.len() <= bytes.len());
            prop_assert!(!text.contains('\0'));
        }

        #[test]
        fn valid_text_without_nul_is_its_own_text(text in "[^\0]*") {
            prop_assert_eq!(text_of(text.as_bytes()), text);
        }
    }
}
