use taipe_core::index::Doc;
use taipe_core::log::{Digest, Entry};
use taipe_core::search::{
    CONTEXT_BYTES, ENTRY_BYTES, EntryRef, MAX_CONTEXT, SHOW_BYTES, Shown, ShownDoc, ShownEntry,
    TextPosition,
};

use super::{Show, ShowError};

/// An entry of the stream around the named one, with the docs the index
/// holds for it, or `None` if it does not hold the entry.
pub(super) struct Around {
    pub entry: Entry,
    pub docs: Option<Vec<Doc>>,
}

/// Bytes counted for what a [`Shown`] holds besides text and names, each at
/// least what its protobuf encoding takes.
struct Cost;

impl Cost {
    const RESPONSE: usize = 64;
    const ENTRY: usize = 128;
    const DOC: usize = 128;

    fn doc(doc: &Doc) -> usize {
        let names = [
            doc.session.as_ref().map(|session| session.0.as_str()),
            doc.agent.as_deref(),
            doc.tool.as_deref(),
            doc.call.as_deref(),
        ];
        Self::DOC + names.into_iter().flatten().map(str::len).sum::<usize>()
    }
}

impl Show {
    /// Builds what the request shows of `around`, the stream's entries read
    /// around the named one, which is at `named`, in stream order. `ends`
    /// says whether the read reached the generation's start and its end.
    ///
    /// The named entry comes first, then the entries around it nearest first,
    /// alternating before and after, until either side has as many as asked,
    /// reaches an entry the index does not hold, or one does not fit.
    ///
    /// # Errors
    ///
    /// Returns [`ShowError::Stale`] if the index does not hold the named
    /// entry, and [`ShowError::Invalid`] if the request asks for more context
    /// than [`MAX_CONTEXT`] or starts its text where it has none.
    pub(super) fn shown(
        &self,
        around: &[Around],
        named: usize,
        ends: (bool, bool),
    ) -> Result<Shown, ShowError> {
        if self.before > MAX_CONTEXT || self.after > MAX_CONTEXT {
            return Err(ShowError::Invalid(format!(
                "context of {} before and {} after exceeds {MAX_CONTEXT} on a side",
                self.before, self.after
            )));
        }
        let shown = &around[named];
        let docs = shown.docs.as_ref().ok_or(ShowError::Stale)?;
        let from = Around::start(docs, self.from)?;
        let path = shown.entry.stream.path.as_os_str().len();
        let budget = SHOW_BYTES.saturating_sub(Cost::RESPONSE + path);
        let (named_entry, mut used) = shown
            .fill(docs, from, ENTRY_BYTES.min(budget), true)
            .expect("the named entry is always shown");
        let mut before = Side::new(self.before, ends.0, |i| i.checked_sub(1), around, named);
        let mut after = Side::new(self.after, ends.1, |i| i.checked_add(1), around, named);
        let (mut earlier, mut later) = (Vec::new(), Vec::new());
        let mut turn_before = true;
        while before.open || after.open {
            let (side, list) = if turn_before && before.open || !after.open {
                (&mut before, &mut earlier)
            } else {
                (&mut after, &mut later)
            };
            turn_before = !turn_before;
            let Some(i) = side.next(around, named) else {
                continue;
            };
            let docs = around[i]
                .docs
                .as_ref()
                .expect("a side stops at an entry not held");
            let limit = CONTEXT_BYTES.min(budget.saturating_sub(used));
            match around[i].fill(docs, (0, 0), limit, false) {
                Some((entry, cost)) => {
                    list.push(entry);
                    used += cost;
                    side.taken(i, around);
                }
                None => side.stop(true),
            }
        }
        earlier.reverse();
        earlier.push(named_entry);
        earlier.append(&mut later);
        Ok(Shown {
            stream: shown.entry.stream.clone(),
            generation: shown.entry.generation,
            entries: earlier,
            more_before: before.more,
            more_after: after.more,
        })
    }
}

/// How far one side of the named entry has been shown.
struct Side {
    wanted: u32,
    /// The entry of `around` reached last, the named one at first.
    last: Option<usize>,
    open: bool,
    more: bool,
    /// Whether the entries read reach the generation's end on this side.
    end: bool,
    step: fn(usize) -> Option<usize>,
}

impl Side {
    fn new(
        wanted: u32,
        end: bool,
        step: fn(usize) -> Option<usize>,
        around: &[Around],
        named: usize,
    ) -> Self {
        let mut side = Self {
            wanted,
            last: None,
            open: true,
            more: false,
            end,
            step,
        };
        if wanted == 0 {
            let more = side.next(around, named).is_some() || side.more;
            side.stop(more);
        }
        side
    }

    /// Returns the next entry with docs on this side, past those without,
    /// and stops the side at an entry the index does not hold or past the
    /// entries read.
    fn next(&mut self, around: &[Around], named: usize) -> Option<usize> {
        let mut i = self.last.unwrap_or(named);
        loop {
            let Some(next) = (self.step)(i).filter(|&next| next < around.len()) else {
                self.stop(!self.end);
                return None;
            };
            i = next;
            match &around[i].docs {
                None => {
                    self.stop(true);
                    return None;
                }
                Some(docs) if docs.is_empty() => self.last = Some(i),
                Some(_) => return Some(i),
            }
        }
    }

    fn taken(&mut self, i: usize, around: &[Around]) {
        self.last = Some(i);
        self.wanted -= 1;
        if self.wanted == 0 {
            let more = self.next(around, i).is_some() || self.more;
            self.stop(more);
        }
    }

    fn stop(&mut self, more: bool) {
        self.open = false;
        self.more = more;
    }
}

impl Around {
    /// Returns where the entry's text starts, as a doc and a byte offset in
    /// its text: at `from`, if it is a place in the entry's text, or at its
    /// first doc's start.
    fn start(docs: &[Doc], from: Option<TextPosition>) -> Result<(usize, usize), ShowError> {
        let Some(from) = from else {
            return Ok((0, 0));
        };
        let place = usize::try_from(from.doc)
            .ok()
            .zip(usize::try_from(from.offset).ok())
            .filter(|&(doc, offset)| {
                docs.get(doc).is_some_and(|doc| {
                    (offset < doc.text.len() || offset == 0) && doc.text.is_char_boundary(offset)
                })
            });
        place.ok_or_else(|| {
            ShowError::Invalid(format!(
                "the entry's text has no position {} in doc {}",
                from.offset, from.doc
            ))
        })
    }

    /// Returns the entry with as much of `docs`, its docs, from `from` as
    /// `limit` allows, and what it costs, or `None` if not even its first
    /// doc's start fits. With `force`, the first doc is taken in any case,
    /// with at least one character of its text, so that paging through an
    /// entry always moves on.
    fn fill(
        &self,
        docs: &[Doc],
        (first, offset): (usize, usize),
        limit: usize,
        force: bool,
    ) -> Option<(ShownEntry, usize)> {
        let entry = &self.entry;
        let mut cost = Cost::ENTRY + entry.harness.0.len();
        let mut shown = Vec::new();
        let mut more = None;
        for (i, doc) in docs.iter().enumerate().skip(first) {
            let start = if i == first { offset } else { 0 };
            let fixed = cost + Cost::doc(doc);
            let len = doc.text.len();
            let end = if fixed + (len - start) <= limit {
                len
            } else {
                let room = limit.saturating_sub(fixed);
                let end = doc.text.floor_char_boundary(start + room.min(len - start));
                if end > start {
                    end
                } else if force && shown.is_empty() {
                    start + doc.text[start..].chars().next().map_or(0, char::len_utf8)
                } else {
                    more = Some(TextPosition::new(i, start));
                    break;
                }
            };
            cost = fixed + (end - start);
            shown.push(ShownDoc {
                n: doc.id.n,
                kind: doc.kind,
                digest: Digest::of(doc.text.as_bytes()),
                ts: doc.ts,
                session: doc.session.clone(),
                agent: doc.agent.clone(),
                tool: doc.tool.clone(),
                call: doc.call.clone(),
                text: doc.text[start..end].to_owned(),
                start: start as u64,
                len: len as u64,
            });
            if end < len {
                more = Some(TextPosition::new(i, end));
                break;
            }
        }
        if shown.is_empty() && !force && !docs.is_empty() {
            return None;
        }
        Some((
            ShownEntry {
                entry: EntryRef {
                    lsn: entry.lsn,
                    topic_chain: entry.topic_chain,
                },
                seq: entry.seq,
                harness: entry.harness.clone(),
                stub: entry.is_stub(),
                redacted: entry.redacted,
                doc_count: u32::try_from(docs.len()).unwrap_or(u32::MAX),
                docs: shown,
                more,
            },
            cost,
        ))
    }
}
