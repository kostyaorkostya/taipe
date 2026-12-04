#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod handle;
mod indexer;
mod indexes;
mod memory;
mod trigram;
mod verify;
mod watch;

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;

pub use bumpalo::Bump;
use bumpalo::collections::String as BumpString;
pub use handle::{
    HandlePrefix, PrefixError, Printed, RefError, RefPrefix, SessionHandle, SubagentHandle,
};
pub use indexer::{IndexError, Indexer, Recovery, Step};
pub use indexes::{Indexes, Indexing, MemoryIndexes};
pub use memory::MemoryIndex;
pub use strum::VariantArray;
pub use trigram::{NulInTerm, match_expression, trigrams};
pub use verify::{Checked, Finding, Opened, ScrubbedLog, Verifiable, Verifier};
pub use watch::{Heartbeat, Skips, Watch};

use crate::log::{Digest, Entry, Harness, Kept, Lsn, StorageError, StreamId, TopicId};
use crate::search::{Candidate, MAX_CANDIDATES};

/// Longest session, agent, tool or call id a parser gives, in bytes; longer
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

    /// Returns the first [`Kind::ToolCall`] doc with `call` in [`DocId`]
    /// order.
    fn first_call(&self, call: &str) -> Result<Option<(DocId, Option<String>)>, StorageError> {
        Ok(self
            .scan(None, Lsn::MAX, usize::MAX)?
            .into_iter()
            .find(|doc| doc.kind == Kind::ToolCall && doc.call.as_deref() == Some(call))
            .map(|doc| (doc.id, doc.tool)))
    }

    /// Returns what the session's handle was derived from, if the index
    /// holds a row for it.
    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError>;

    /// Returns what the subagent's handle was derived from, if the index
    /// holds a row for it.
    fn subagent(&self, handle: SubagentHandle) -> Result<Option<SubagentRow>, StorageError>;

    /// Returns every session and subagent the index holds a row for that no
    /// doc names, read from one state of the index.
    fn unnamed(&self) -> Result<Unnamed, StorageError>;

    /// Returns up to `limit` of the sessions that docs name whose handles
    /// start with `prefix`, in handle order.
    fn sessions_starting(
        &self,
        prefix: &HandlePrefix,
        limit: usize,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        Ok(named(self)?
            .0
            .into_iter()
            .filter(|handle| prefix.matches(&handle.0))
            .take(limit)
            .collect())
    }

    /// Returns `handle` as printed among the sessions that docs name.
    fn printed_session(&self, handle: SessionHandle) -> Result<Printed, StorageError> {
        let (sessions, _) = named(self)?;
        Ok(Printed::handle(
            &handle.0,
            sessions.into_iter().map(|session| session.0),
        ))
    }

    /// Returns `handle` as printed among the subagents that docs name.
    fn printed_subagent(&self, handle: SubagentHandle) -> Result<Printed, StorageError> {
        let (_, subagents) = named(self)?;
        Ok(Printed::handle(
            &handle.0,
            subagents.into_iter().map(|subagent| subagent.0),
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

    /// Returns the newest doc of `session` in the time orders.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if no doc names `session`, as well as if the
    /// store fails.
    fn newest_of(&self, session: SessionHandle) -> Result<Doc, StorageError> {
        self.scan(None, Lsn::MAX, usize::MAX)?
            .into_iter()
            .filter(|doc| doc.session == Some(session))
            .max_by_key(|doc| TimeKey::new(doc.ts, doc.id))
            .ok_or_else(|| StorageError::new("no doc names the session"))
    }
}

/// Returns the sessions and the subagents that `index`'s docs name, each in
/// handle order.
fn named<I: IndexRead + ?Sized>(
    index: &I,
) -> Result<(BTreeSet<SessionHandle>, BTreeSet<SubagentHandle>), StorageError> {
    let docs = index.scan(None, Lsn::MAX, usize::MAX)?;
    Ok((
        docs.iter().filter_map(|doc| doc.session).collect(),
        docs.iter().filter_map(|doc| doc.subagent).collect(),
    ))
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
    pub session: Option<SessionHandle>,
    /// Only on a doc with a session.
    pub subagent: Option<SubagentHandle>,
    pub kind: Kind,
    pub tool: Option<String>,
    /// The harness's id for a tool invocation, on [`Kind::ToolCall`] and
    /// [`Kind::ToolOutput`] docs.
    pub call: Option<String>,
    pub text: String,
    pub truncated: bool,
}

/// A [`Doc`] as [`IndexRead::docs_of`] returns it: without its key, with
/// its handles as printed, and with the length of its text, in bytes, in
/// place of the text.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DocMeta {
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<Printed>,
    pub subagent: Option<Printed>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub len: usize,
    pub truncated: bool,
}

impl Doc {
    /// Returns the doc as [`IndexRead::docs_of`] gives it, its handles
    /// printed among those of `index`.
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
            subagent: self
                .subagent
                .map(|subagent| index.printed_subagent(subagent))
                .transpose()?,
            kind: self.kind,
            tool: self.tool.clone(),
            call: self.call.clone(),
            len: self.text.len(),
            truncated: self.truncated,
        })
    }
}

/// A doc as a parser makes it, naming its session and subagent by the ids
/// the agent gave them: borrowing from its entry where the bytes are there
/// as they are, and from the batch's arena where they had to be rewritten,
/// so that parsing a batch makes no allocations per doc.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DocRef<'b> {
    pub id: DocId,
    pub key: KeyRef<'b>,
    pub ts: Option<Timestamp>,
    /// Of the entry the doc was parsed from.
    pub harness: &'b Harness,
    pub session: Option<&'b str>,
    pub agent: Option<&'b str>,
    pub kind: Kind,
    pub tool: Option<&'b str>,
    pub call: Option<&'b str>,
    pub text: &'b str,
    pub truncated: bool,
}

impl<'b> DocRef<'b> {
    /// Returns `bytes` as a doc's text: without NULs, and with each maximal
    /// run of bytes that is not valid UTF-8 as one `?`, so never longer than
    /// `bytes`.
    #[must_use]
    #[deny(
        clippy::indexing_slicing,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::string_slice,
        clippy::arithmetic_side_effects
    )]
    pub fn text_of(bytes: &'b [u8], arena: &'b Bump) -> &'b str {
        if let Ok(text) = str::from_utf8(bytes)
            && !text.contains('\0')
        {
            return text;
        }
        let mut text = BumpString::with_capacity_in(bytes.len(), arena);
        let mut in_run = false;
        for chunk in bytes.utf8_chunks() {
            if !chunk.valid().is_empty() {
                in_run = false;
            }
            for part in chunk.valid().split('\0') {
                text.push_str(part);
            }
            if !chunk.invalid().is_empty() {
                if !in_run {
                    text.push('?');
                }
                in_run = true;
            }
        }
        text.into_bump_str()
    }

    /// Returns the one doc of a line's two ends, `first` and `last`: an
    /// `Other` doc of their texts with a line break between them, keyed by
    /// the whole line's digest across the topic and marked truncated.
    #[must_use]
    #[deny(
        clippy::indexing_slicing,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::string_slice,
        clippy::arithmetic_side_effects
    )]
    pub fn ends(entry: &'b Entry, first: &'b [u8], last: &'b [u8], arena: &'b Bump) -> Self {
        let capacity = first.len().saturating_add(last.len()).saturating_add(1);
        let mut text = BumpString::with_capacity_in(capacity, arena);
        text.push_str(Self::text_of(first, arena));
        text.push('\n');
        text.push_str(Self::text_of(last, arena));
        Self {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Stub(entry.digest),
            ts: None,
            harness: &entry.harness,
            session: None,
            agent: None,
            kind: Kind::Other,
            tool: None,
            call: None,
            text: text.into_bump_str(),
            truncated: true,
        }
    }
}

impl DocRef<'_> {
    /// Returns the doc as the index of `topic` holds it, its ids replaced by
    /// their handles; a doc without a session has no subagent.
    #[must_use]
    pub fn to_doc(&self, topic: TopicId) -> Doc {
        let (session, subagent) = self.handles(topic);
        Doc {
            id: self.id,
            key: self.key.to_key(),
            ts: self.ts,
            session,
            subagent,
            kind: self.kind,
            tool: self.tool.map(str::to_owned),
            call: self.call.map(str::to_owned),
            text: self.text.to_owned(),
            truncated: self.truncated,
        }
    }

    /// Returns the rows of the doc's session and subagent in the index of
    /// `topic`, which the doc makes there unless it is a copy.
    #[must_use]
    pub fn rows(&self, topic: TopicId) -> Rows {
        let (session, subagent) = self.handles(topic);
        Rows {
            session: session.zip(self.session).map(|(handle, session)| {
                let row = SessionRow {
                    harness: self.harness.clone(),
                    session: session.to_owned(),
                };
                (handle, row)
            }),
            subagent: subagent
                .zip(session.zip(self.agent))
                .map(|(handle, (session, agent))| {
                    let row = SubagentRow {
                        session,
                        agent: agent.to_owned(),
                    };
                    (handle, row)
                }),
        }
    }

    fn handles(&self, topic: TopicId) -> (Option<SessionHandle>, Option<SubagentHandle>) {
        let Some(session) = self.session else {
            return (None, None);
        };
        (
            Some(SessionHandle::derive(topic, self.harness, session)),
            self.agent
                .map(|agent| SubagentHandle::derive(topic, self.harness, session, agent)),
        )
    }
}

/// What a session's handle is derived from, but its topic.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionRow {
    pub harness: Harness,
    /// The id the agent gave the session.
    pub session: String,
}

/// What a subagent's handle is derived from, but its topic and harness.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SubagentRow {
    pub session: SessionHandle,
    /// The id the agent gave the subagent.
    pub agent: String,
}

/// The rows a doc names, each with its handle.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Rows {
    pub session: Option<(SessionHandle, SessionRow)>,
    pub subagent: Option<(SubagentHandle, SubagentRow)>,
}

/// The rows of an index that no doc names.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct Unnamed {
    pub sessions: Vec<SessionHandle>,
    pub subagents: Vec<SubagentHandle>,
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
    line_ceiling: u64,
    /// The line ceiling less the line break between two ends.
    room: usize,
    harnesses: HashMap<Harness, Box<dyn Parser>>,
}

impl Parsers {
    /// `version` and `line_ceiling` go into the index's [`Header`]; changing
    /// either rebuilds every index. Bump `version` whenever any parser's
    /// output changes. No doc's text is longer than `line_ceiling`.
    ///
    /// # Panics
    ///
    /// Panics if `line_ceiling` is 0 or does not fit in memory; the
    /// configuration holds it to at least 4,352 bytes and at most 16 MiB.
    #[must_use]
    pub fn new(version: u32, line_ceiling: u64) -> Self {
        let room = line_ceiling
            .checked_sub(1)
            .and_then(|room| usize::try_from(room).ok())
            .expect("a line ceiling of at least one byte that fits in memory");
        Self {
            version,
            line_ceiling,
            room,
            harnesses: HashMap::new(),
        }
    }

    #[must_use]
    pub fn with(mut self, harness: Harness, parser: Box<dyn Parser>) -> Self {
        self.harnesses.insert(harness, parser);
        self
    }

    /// Returns the header of the index of `topic` these parsers build.
    #[must_use]
    pub fn header(&self, topic: TopicId) -> Header {
        Header {
            topic,
            parsers: self.version,
            line_ceiling: self.line_ceiling,
        }
    }

    /// Appends the docs of `entry` to `out`, as its harness's parser makes
    /// them with their ids cut to [`MAX_ID_BYTES`]; none for a harness
    /// without one. An entry whose doc could be longer than the line ceiling
    /// is not parsed: its one doc is of its two ends, within the ceiling.
    pub fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        if let Some(parser) = self.harnesses.get(&entry.harness) {
            if let Some(doc) = self.ends(entry, arena) {
                out.push(doc);
                return;
            }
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

    /// Returns the doc of `entry`'s two ends if what it keeps, with a stub's
    /// line break, is longer than the line ceiling.
    fn ends<'b>(&self, entry: &'b Entry, arena: &'b Bump) -> Option<DocRef<'b>> {
        let (first, last) = self.two_ends(&entry.kept)?;
        Some(DocRef::ends(entry, first, last, arena))
    }

    /// Returns the two ends of `kept` if it is longer than the line ceiling,
    /// with a stub's line break. They take the line ceiling less one byte:
    /// half from each end of a whole line; from a stub, its prefix up to
    /// half and its suffix up to the rest, either taking what the other
    /// leaves.
    #[deny(
        clippy::indexing_slicing,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::string_slice,
        clippy::arithmetic_side_effects
    )]
    fn two_ends<'k>(&self, kept: &'k Kept) -> Option<(&'k [u8], &'k [u8])> {
        let room = self.room;
        let half = room / 2;
        let (first, last, first_len, last_len) = match kept {
            Kept::Whole(line) if line.len().saturating_sub(room) > 1 => {
                (line, line, half, room.checked_sub(half)?)
            }
            Kept::Stub { prefix, suffix, .. }
                if prefix.len().saturating_add(suffix.len()) > room =>
            {
                let first = prefix
                    .len()
                    .min(half.max(room.saturating_sub(suffix.len())));
                (
                    prefix,
                    suffix,
                    first,
                    suffix.len().min(room.checked_sub(first)?),
                )
            }
            _ => return None,
        };
        Some((
            first.get(..first_len)?,
            last.get(last.len().checked_sub(last_len)?..)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use proptest::prelude::*;

    use super::{Bump, DocId, DocKey, DocRef, KeyRef, Kind, Parser, Parsers};
    use crate::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId, TopicId};

    fn text_of(bytes: &[u8]) -> String {
        DocRef::text_of(bytes, &Bump::new()).to_owned()
    }

    const CEILING: u64 = 4352;
    const C: usize = 4352;

    /// Indexes a whole line as its text and a stub as its two ends.
    struct Raw;

    impl Parser for Raw {
        fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>) {
            out.push(match &entry.kept {
                Kept::Whole(line) => DocRef {
                    id: DocId {
                        lsn: entry.lsn,
                        n: 0,
                    },
                    key: KeyRef::Record("record"),
                    ts: None,
                    harness: &entry.harness,
                    session: None,
                    agent: None,
                    kind: Kind::Prompt,
                    tool: None,
                    call: None,
                    text: DocRef::text_of(line, arena),
                    truncated: false,
                },
                Kept::Stub { prefix, suffix, .. } => DocRef::ends(entry, prefix, suffix, arena),
            });
        }
    }

    fn parsers() -> Parsers {
        Parsers::new(1, CEILING).with("raw".into(), Box::new(Raw))
    }

    fn entry(harness: &str, kept: Kept) -> Entry {
        Entry {
            lsn: Lsn(3),
            stream: StreamId::new(IdentityId([1; 16]), "s.jsonl"),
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
        }
    }

    fn parse(entry: &Entry) -> Vec<super::Doc> {
        let arena = Bump::new();
        let mut out = Vec::new();
        parsers().parse(entry, &arena, &mut out);
        out.iter().map(|doc| doc.to_doc(TopicId([2; 16]))).collect()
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
            assert!(doc.truncated);
            assert_eq!(doc.text.len(), C);
            let (first, last) = doc.text.split_once('\n').unwrap();
            assert_eq!(first.as_bytes(), &line[..first.len()]);
            assert_eq!(last.as_bytes(), &line[len - last.len()..]);
            assert_eq!(first.len(), (C - 1) / 2);
        }
    }

    #[test]
    fn a_stub_whose_text_would_pass_the_line_ceiling_is_cut_to_two_ends_within_it() {
        let parsed = parse(&stub(C - 9, 8));
        assert_eq!(parsed[0].text.len(), C);
        assert_eq!(parsed[0].text.matches('p').count(), C - 9);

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
                let mut docs = Vec::new();
                parsers.parse(&entry, &arena, &mut docs);
                prop_assert!(docs[0].text.len() <= c);
                if ascii {
                    prop_assert_eq!(docs[0].text.len(), c);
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
        let mut out = Vec::new();
        let entry = entry("none", Kept::Whole(Bytes::from(line(C + 1))));
        parsers().parse(&entry, &arena, &mut out);
        assert_eq!(out.len(), 0);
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
