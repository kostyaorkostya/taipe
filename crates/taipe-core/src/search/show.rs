use super::EntryRef;
use crate::index::{Kind, Printed, Timestamp};
use crate::log::{Digest, Harness, StreamId};

/// Most entries with docs that showing an entry can ask for on either side.
pub const MAX_CONTEXT: u32 = 10;
/// Most entries of the stream read on either side of the named one, with
/// docs or without.
pub const MAX_READ_AROUND: u64 = 50;
/// Most entries past the index's position read to tell a reference the
/// index has not reached from a stale one; past them, it is taken as not
/// reached.
pub const MAX_READ_PAST: usize = 1_000;
/// What a [`Shown`] takes at most, each field counted at no less than its
/// protobuf encoding, so that it fits one wire message.
pub const SHOW_BYTES: usize = 56 << 10;
/// What the named entry takes at most.
pub const ENTRY_BYTES: usize = 32 << 10;
/// What each entry around it takes at most.
pub const CONTEXT_BYTES: usize = 4 << 10;

/// The entry a reference named and the entries around it that fit,
/// contiguous among those with docs, each with the docs the index holds for
/// it.
#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Shown {
    pub stream: StreamId,
    pub generation: u32,
    /// In stream order.
    pub entries: Vec<ShownEntry>,
    /// Whether the generation may hold entries with docs, or entries the
    /// index does not hold yet, before the first shown or after the last.
    pub more_before: bool,
    pub more_after: bool,
}

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ShownEntry {
    pub entry: EntryRef,
    /// The entry's reference, as printed.
    pub reference: Printed,
    /// Whether it is the entry the request named.
    pub named: bool,
    pub seq: u64,
    pub harness: Harness,
    pub stub: bool,
    pub redacted: bool,
    /// Docs the index holds for the entry, of which `docs` holds those that
    /// fit, in order.
    pub doc_count: u32,
    pub docs: Vec<ShownDoc>,
    /// Where the entry's text continues, if it was cut; never at the end of
    /// a doc's text.
    pub more: Option<TextPosition>,
}

#[derive(Clone, PartialEq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ShownDoc {
    pub n: u32,
    pub kind: Kind,
    /// Of the doc's whole text.
    pub digest: Digest,
    pub ts: Option<Timestamp>,
    pub session: Option<Printed>,
    pub subagent: Option<Printed>,
    pub tool: Option<String>,
    pub call: Option<String>,
    /// The part of the doc's text from byte `start`.
    pub text: String,
    pub start: u64,
    /// Length in bytes of the doc's whole text.
    pub len: u64,
}

/// A place in an entry's text: a doc, and a byte offset at a character
/// boundary in its text.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TextPosition {
    pub doc: u32,
    pub offset: u64,
}

impl TextPosition {
    /// Returns the place `offset` bytes into the text of doc `doc` of an
    /// entry, which has no more than 256 docs.
    #[must_use]
    pub fn new(doc: usize, offset: usize) -> Self {
        Self {
            doc: u32::try_from(doc).unwrap_or(u32::MAX),
            offset: offset as u64,
        }
    }
}
