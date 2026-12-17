//! Doc text made from an entry's untrusted bytes, under the lints the
//! parsers crate is held to.

#![deny(
    clippy::indexing_slicing,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::string_slice,
    clippy::arithmetic_side_effects
)]

use bumpalo::collections::String as BumpString;

use super::{Bump, DocId, DocRef, KeyRef, Kind, Parsers, PathGives};
use crate::log::{Entry, Kept};

impl<'b> DocRef<'b> {
    /// Returns `bytes` as a doc's text: without NULs, and with each maximal
    /// run of bytes that is not valid UTF-8 as one `?`, so never longer than
    /// `bytes`.
    #[must_use]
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

    /// Returns `line` of `entry` as one `Other` doc of its raw text, with no
    /// session, keyed by its line within its stream and dated by the entry's
    /// stored time.
    #[must_use]
    pub fn raw(entry: &'b Entry, line: &'b [u8], arena: &'b Bump) -> Self {
        Self {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Line {
                stream: &entry.stream,
                digest: entry.digest,
            },
            ts: Some(entry.stored),
            harness: &entry.harness,
            session: None,
            main: None,
            kind: Kind::Other,
            tool: None,
            call: None,
            text: Self::text_of(line, arena),
            truncated: false,
        }
    }

    /// Returns the one doc of a line's two ends, `first` and `last`: a doc of
    /// their texts with a line break between them, of the kind, session and
    /// call in `gives`, dated by the entry's stored time and marked truncated.
    /// It is keyed by the whole line's digest across the topic, or, if it
    /// has a session, by its line within its stream.
    #[must_use]
    pub fn ends(
        entry: &'b Entry,
        first: &'b [u8],
        last: &'b [u8],
        gives: PathGives<'b>,
        arena: &'b Bump,
    ) -> Self {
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
            key: match gives.session {
                Some(_) => KeyRef::Line {
                    stream: &entry.stream,
                    digest: entry.digest,
                },
                None => KeyRef::Stub(entry.digest),
            },
            ts: Some(entry.stored),
            harness: &entry.harness,
            session: gives.session,
            main: None,
            kind: gives.kind,
            tool: None,
            call: gives.call,
            text: text.into_bump_str(),
            truncated: true,
        }
    }
}

impl Parsers {
    /// Returns the two ends of `kept` if it is longer than the line ceiling,
    /// with a stub's line break. They take the line ceiling less one byte:
    /// half from each end of a whole line; from a stub, its prefix up to
    /// half and its suffix up to the rest, either taking what the other
    /// leaves.
    pub(super) fn two_ends<'k>(&self, kept: &'k Kept) -> Option<(&'k [u8], &'k [u8])> {
        let room = self.room;
        let half = room / 2;
        let (first, last, first_len, last_len) = match kept {
            Kept::Whole(line) if line.len() > self.ceiling => {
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
