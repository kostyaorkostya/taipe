//! The query protocol's messages to and from the core's types.

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;

use bytes::Bytes;
use taipe_core::index::{DocId, HandlePrefix, Kind, Printed, Timestamp};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
use taipe_core::search::{
    Candidate, Collapse, EntryRef, Filter, Hit, Input, MAX_LIMIT, Order, Page, Query, SealedCursor,
    Shown, ShownDoc, ShownEntry, Snippet, TextPosition,
};
use taipe_proto::query::v1::{self, failure};

use super::{Failure, SearchArgs, ShowArgs, Violation};

/// Converts a core type to the message the query protocol carries it in,
/// and back. A trait, as `From` cannot join two types foreign to this crate.
pub(super) trait Wire: Sized {
    type Message;

    fn into_wire(self) -> Self::Message;

    fn from_wire(message: Self::Message) -> Result<Self, Violation>;
}

impl SearchArgs {
    /// Reads the search a request asks for, or says why it cannot run.
    pub(super) fn from_wire(request: v1::SearchRequest) -> Result<Self, String> {
        let time = match request.time {
            None => None,
            Some(time) => {
                let start = Timestamp(time.from_ms.unwrap_or(i64::MIN));
                let end = Timestamp(time.until_ms.unwrap_or(i64::MAX));
                if start > end {
                    return Err(String::from("the time range starts after it ends"));
                }
                Some(start..end)
            }
        };
        let kinds = request
            .kinds
            .iter()
            .map(|&kind| {
                Kind::from_wire(kind)
                    .map_err(|_| format!("kind {kind} is not one this server knows"))
            })
            .collect::<Result<_, _>>()?;
        let order = match v1::Order::try_from(request.order) {
            Ok(v1::Order::Relevance) => Order::Relevance,
            Ok(v1::Order::Newest) => Order::Newest,
            Ok(v1::Order::Oldest) => Order::Oldest,
            Ok(v1::Order::Unspecified) => return Err(String::from("the order is unset")),
            Err(_) => {
                return Err(format!(
                    "order {} is not one this server knows",
                    request.order
                ));
            }
        };
        let collapse = match v1::Collapse::try_from(request.collapse) {
            Ok(v1::Collapse::Unspecified) => None,
            Ok(v1::Collapse::Session) => Some(Collapse::Session),
            Err(_) => {
                return Err(format!(
                    "collapse {} is not one this server knows",
                    request.collapse
                ));
            }
        };
        let limit = u16::try_from(request.limit)
            .map_err(|_| format!("limit {} is not in 1..={MAX_LIMIT}", request.limit))?;
        let after = if request.after.is_empty() {
            None
        } else {
            Some(
                SealedCursor::new(request.after)
                    .ok_or_else(|| String::from("the cursor is not one this server made"))?,
            )
        };
        let query = Query {
            terms: request.terms,
            exclude: request.exclude,
            filter: Filter {
                time,
                sessions: prefixes("session", request.sessions)?,
                exclude_sessions: prefixes("excluded session", request.exclude_sessions)?,
                kinds,
                tools: request.tools,
            },
            order,
            collapse,
            limit,
            after,
        };
        Ok(Self { query })
    }
}

/// Reads each of `values` as the start of a session handle, or says which
/// of the `list`s is not.
fn prefixes(list: &str, values: Vec<String>) -> Result<Vec<HandlePrefix>, String> {
    (1..)
        .zip(values)
        .map(|(place, value)| {
            value
                .parse()
                .map_err(|_| format!("{list} prefix {place} is not 1 to 32 hex digits"))
        })
        .collect()
}

impl SearchArgs {
    pub(super) fn to_wire(&self) -> v1::SearchRequest {
        let query = &self.query;
        let time = query.filter.time.as_ref().map(|time| v1::TimeRange {
            from_ms: (time.start.0 != i64::MIN).then_some(time.start.0),
            until_ms: (time.end.0 != i64::MAX).then_some(time.end.0),
        });
        let order = match query.order {
            Order::Relevance => v1::Order::Relevance,
            Order::Newest => v1::Order::Newest,
            Order::Oldest => v1::Order::Oldest,
        };
        let names = |sessions: &[HandlePrefix]| sessions.iter().map(ToString::to_string).collect();
        v1::SearchRequest {
            terms: query.terms.clone(),
            exclude: query.exclude.clone(),
            time,
            sessions: names(&query.filter.sessions),
            exclude_sessions: names(&query.filter.exclude_sessions),
            kinds: query
                .filter
                .kinds
                .iter()
                .copied()
                .map(Wire::into_wire)
                .collect(),
            tools: query.filter.tools.clone(),
            order: order.into(),
            collapse: match query.collapse {
                None => v1::Collapse::Unspecified,
                Some(Collapse::Session) => v1::Collapse::Session,
            }
            .into(),
            limit: query.limit.into(),
            after: query
                .after
                .clone()
                .map_or_else(Bytes::new, SealedCursor::into_bytes),
        }
    }
}

impl ShowArgs {
    pub(super) fn to_wire(&self) -> v1::ShowRequest {
        v1::ShowRequest {
            entry: self.entry.clone(),
            before: self.before,
            after: self.after,
            from: self.from.map(Wire::into_wire),
        }
    }

    pub(super) fn from_wire(request: v1::ShowRequest) -> Self {
        Self {
            entry: request.entry,
            before: request.before,
            after: request.after,
            from: request.from.map(text_position),
        }
    }
}

impl Wire for Page {
    type Message = v1::SearchResponse;

    fn into_wire(self) -> v1::SearchResponse {
        v1::SearchResponse {
            hits: self.hits.into_iter().map(Wire::into_wire).collect(),
            at: self.at.0,
            next: self.next.map_or_else(Bytes::new, Wire::into_wire),
        }
    }

    fn from_wire(page: v1::SearchResponse) -> Result<Self, Violation> {
        let next = if page.next.is_empty() {
            None
        } else {
            Some(SealedCursor::from_wire(page.next)?)
        };
        Ok(Self {
            hits: page
                .hits
                .into_iter()
                .map(Hit::from_wire)
                .collect::<Result<_, _>>()?,
            at: Lsn(page.at),
            next,
        })
    }
}

impl Wire for Hit {
    type Message = v1::Hit;

    fn into_wire(self) -> v1::Hit {
        v1::Hit {
            entry: Some(self.entry.into_wire()),
            reference: self.reference.0,
            doc: self.doc.n,
            text: self.text.into_wire(),
            len: self.len,
            truncated: self.truncated,
            ts_ms: self.ts.map(|ts| ts.0),
            session: self.session.map(|session| session.0),
            subagent: self.subagent.map(|subagent| subagent.0),
            kind: self.kind.into_wire(),
            tool: self.tool,
            call: self.call,
            score: self.score,
            snippet: Some(v1::Snippet {
                text: self.snippet.text,
                start: self.snippet.start as u64,
                matches: self
                    .snippet
                    .matches
                    .into_iter()
                    .flat_map(|range| [range.start, range.end])
                    .map(|at| u32::try_from(at).unwrap_or(u32::MAX))
                    .collect(),
            }),
        }
    }

    fn from_wire(hit: v1::Hit) -> Result<Self, Violation> {
        let entry = EntryRef::from_wire(hit.entry.ok_or(Violation::Missing("Hit.entry"))?)?;
        let snippet = hit.snippet.ok_or(Violation::Missing("Hit.snippet"))?;
        let (pairs, rest) = snippet.matches.as_chunks::<2>();
        if !rest.is_empty() || pairs.iter().any(|[start, end]| start >= end) {
            return Err(Violation::Matches);
        }
        Ok(Self {
            doc: DocId {
                lsn: entry.lsn,
                n: hit.doc,
            },
            entry,
            reference: Printed(hit.reference),
            text: Digest::from_wire(hit.text)?,
            len: hit.len,
            truncated: hit.truncated,
            ts: hit.ts_ms.map(Timestamp),
            session: hit.session.map(Printed),
            subagent: hit.subagent.map(Printed),
            kind: Kind::from_wire(hit.kind).unwrap_or(Kind::Other),
            tool: hit.tool,
            call: hit.call,
            score: hit.score,
            snippet: Snippet {
                text: snippet.text,
                start: usize::try_from(snippet.start).unwrap_or(usize::MAX),
                matches: pairs
                    .iter()
                    .map(|&[start, end]| start as usize..end as usize)
                    .collect(),
            },
        })
    }
}

impl Wire for Shown {
    type Message = v1::ShowResponse;

    fn into_wire(self) -> v1::ShowResponse {
        v1::ShowResponse {
            identity: Bytes::copy_from_slice(&self.stream.identity.0),
            path: self.stream.path.into_os_string().into_vec().into(),
            generation: self.generation,
            entries: self.entries.into_iter().map(Wire::into_wire).collect(),
            more_before: self.more_before,
            more_after: self.more_after,
        }
    }

    fn from_wire(shown: v1::ShowResponse) -> Result<Self, Violation> {
        let identity =
            <[u8; 16]>::try_from(&shown.identity[..]).map_err(|_| Violation::IdentityLength)?;
        let path: PathBuf = OsString::from_vec(shown.path.to_vec()).into();
        Ok(Self {
            stream: StreamId::new(IdentityId(identity), path),
            generation: shown.generation,
            entries: shown
                .entries
                .into_iter()
                .map(ShownEntry::from_wire)
                .collect::<Result<_, _>>()?,
            more_before: shown.more_before,
            more_after: shown.more_after,
        })
    }
}

impl Wire for ShownEntry {
    type Message = v1::ShownEntry;

    fn into_wire(self) -> v1::ShownEntry {
        v1::ShownEntry {
            entry: Some(self.entry.into_wire()),
            reference: self.reference.0,
            named: self.named,
            seq: self.seq,
            harness: self.harness.0,
            stub: self.stub,
            redacted: self.redacted,
            doc_count: self.doc_count,
            docs: self.docs.into_iter().map(Wire::into_wire).collect(),
            more: self.more.map(Wire::into_wire),
        }
    }

    fn from_wire(entry: v1::ShownEntry) -> Result<Self, Violation> {
        Ok(Self {
            entry: EntryRef::from_wire(entry.entry.ok_or(Violation::Missing("ShownEntry.entry"))?)?,
            reference: Printed(entry.reference),
            named: entry.named,
            seq: entry.seq,
            harness: Harness(entry.harness),
            stub: entry.stub,
            redacted: entry.redacted,
            doc_count: entry.doc_count,
            docs: entry
                .docs
                .into_iter()
                .map(ShownDoc::from_wire)
                .collect::<Result<_, _>>()?,
            more: entry.more.map(TextPosition::from_wire).transpose()?,
        })
    }
}

impl Wire for ShownDoc {
    type Message = v1::Doc;

    fn into_wire(self) -> v1::Doc {
        v1::Doc {
            n: self.n,
            kind: self.kind.into_wire(),
            digest: self.digest.into_wire(),
            ts_ms: self.ts.map(|ts| ts.0),
            session: self.session.map(|session| session.0),
            subagent: self.subagent.map(|subagent| subagent.0),
            tool: self.tool,
            call: self.call,
            text: self.text,
            start: self.start,
            len: self.len,
        }
    }

    fn from_wire(doc: v1::Doc) -> Result<Self, Violation> {
        Ok(Self {
            n: doc.n,
            kind: Kind::from_wire(doc.kind).unwrap_or(Kind::Other),
            digest: Digest::from_wire(doc.digest)?,
            ts: doc.ts_ms.map(Timestamp),
            session: doc.session.map(Printed),
            subagent: doc.subagent.map(Printed),
            tool: doc.tool,
            call: doc.call,
            text: doc.text,
            start: doc.start,
            len: doc.len,
        })
    }
}

impl Wire for Failure {
    type Message = v1::Failure;

    fn into_wire(self) -> v1::Failure {
        self.into()
    }

    fn from_wire(failure: v1::Failure) -> Result<Self, Violation> {
        Ok(match failure::Reason::try_from(failure.reason) {
            Ok(failure::Reason::Denied) => Self::Denied,
            Ok(failure::Reason::Unavailable) => Self::Unavailable,
            Ok(failure::Reason::Unsupported) => Self::Unsupported,
            Ok(failure::Reason::Invalid) => Self::Invalid(failure.detail),
            Ok(failure::Reason::NotIndexed) => Self::NotIndexed,
            Ok(failure::Reason::Stale) => Self::Stale(Option::<Input>::from_wire(failure.input)?),
            Ok(failure::Reason::Ambiguous) => Self::Ambiguous {
                input: Option::<Input>::from_wire(failure.input)?,
                candidates: failure
                    .candidates
                    .into_iter()
                    .map(Candidate::from_wire)
                    .collect::<Result<_, _>>()?,
                more: failure.more,
            },
            Ok(failure::Reason::Deadline) => Self::Deadline,
            Ok(failure::Reason::Busy) => Self::Busy {
                retry_after_ms: failure.retry_after_ms,
            },
            Ok(failure::Reason::Unspecified) | Err(_) => Self::Unspecified,
        })
    }
}

/// The input a failure refuses, if any; an input naming a field this build
/// does not know decodes as none.
impl Wire for Option<Input> {
    type Message = Option<v1::Input>;

    fn into_wire(self) -> Option<v1::Input> {
        let (field, index) = match self? {
            Input::After => (v1::input::Field::After, 0),
            Input::Session(index) => (v1::input::Field::Sessions, index),
            Input::ExcludedSession(index) => (v1::input::Field::ExcludeSessions, index),
            Input::Entry => (v1::input::Field::Entry, 0),
        };
        Some(v1::Input {
            field: field.into(),
            index: u32::try_from(index).expect("an item's place is below `MAX_LISTED`"),
        })
    }

    fn from_wire(input: Option<v1::Input>) -> Result<Self, Violation> {
        let Some(input) = input else {
            return Ok(None);
        };
        let index = usize::try_from(input.index).expect("a `u32` fits a `usize`");
        Ok(match v1::input::Field::try_from(input.field) {
            Ok(v1::input::Field::After) => Some(Input::After),
            Ok(v1::input::Field::Sessions) => Some(Input::Session(index)),
            Ok(v1::input::Field::ExcludeSessions) => Some(Input::ExcludedSession(index)),
            Ok(v1::input::Field::Entry) => Some(Input::Entry),
            Ok(v1::input::Field::Unspecified) | Err(_) => None,
        })
    }
}

impl Wire for Candidate {
    type Message = v1::Candidate;

    fn into_wire(self) -> v1::Candidate {
        v1::Candidate {
            handle: self.handle.0,
            ts_ms: self.ts.map(|ts| ts.0),
            kind: self.kind.into_wire(),
            text: self.text,
            len: self.len,
            tool: self.tool,
            session: self.session.map(|session| session.0),
            opens_cursor: self.opens_cursor,
        }
    }

    fn from_wire(candidate: v1::Candidate) -> Result<Self, Violation> {
        Ok(Self {
            handle: Printed(candidate.handle),
            ts: candidate.ts_ms.map(Timestamp),
            kind: Kind::from_wire(candidate.kind).unwrap_or(Kind::Other),
            text: candidate.text,
            len: candidate.len,
            tool: candidate.tool,
            session: candidate.session.map(Printed),
            opens_cursor: candidate.opens_cursor,
        })
    }
}

impl Wire for EntryRef {
    type Message = v1::EntryRef;

    fn into_wire(self) -> v1::EntryRef {
        v1::EntryRef {
            lsn: self.lsn.0,
            topic_chain: self.topic_chain.into_wire(),
        }
    }

    fn from_wire(entry: v1::EntryRef) -> Result<Self, Violation> {
        Ok(Self {
            lsn: Lsn(entry.lsn),
            topic_chain: Digest::from_wire(entry.topic_chain)?,
        })
    }
}

impl Wire for TextPosition {
    type Message = v1::TextPosition;

    fn into_wire(self) -> v1::TextPosition {
        v1::TextPosition {
            doc: self.doc,
            offset: self.offset,
        }
    }

    fn from_wire(position: v1::TextPosition) -> Result<Self, Violation> {
        Ok(text_position(position))
    }
}

fn text_position(position: v1::TextPosition) -> TextPosition {
    TextPosition {
        doc: position.doc,
        offset: position.offset,
    }
}

impl Wire for Digest {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        Bytes::copy_from_slice(self.as_bytes())
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        <[u8; 32]>::try_from(&bytes[..])
            .map(Self::from_bytes)
            .map_err(|_| Violation::DigestLength)
    }
}

/// A kind as the schema numbers it. One unset or that this build does not
/// know does not convert: a request naming it is refused, and a response
/// naming it is read as [`Kind::Other`].
impl Wire for Kind {
    type Message = i32;

    fn into_wire(self) -> i32 {
        let kind = match self {
            Self::Prompt => v1::Kind::Prompt,
            Self::Response => v1::Kind::Response,
            Self::ToolCall => v1::Kind::ToolCall,
            Self::ToolOutput => v1::Kind::ToolOutput,
            Self::Thinking => v1::Kind::Thinking,
            Self::Other => v1::Kind::Other,
        };
        kind.into()
    }

    fn from_wire(kind: i32) -> Result<Self, Violation> {
        match v1::Kind::try_from(kind) {
            Ok(v1::Kind::Prompt) => Ok(Self::Prompt),
            Ok(v1::Kind::Response) => Ok(Self::Response),
            Ok(v1::Kind::ToolCall) => Ok(Self::ToolCall),
            Ok(v1::Kind::ToolOutput) => Ok(Self::ToolOutput),
            Ok(v1::Kind::Thinking) => Ok(Self::Thinking),
            Ok(v1::Kind::Other) => Ok(Self::Other),
            Ok(v1::Kind::Unspecified) | Err(_) => Err(Violation::Kind(kind)),
        }
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::index::{Kind, Printed, Timestamp};
    use taipe_core::search::{Candidate, Input};
    use taipe_proto::query::v1;

    use super::Wire;
    use crate::query::Failure;

    #[test]
    fn every_failure_reads_back_as_it_was_sent() {
        for failure in [
            Failure::Unspecified,
            Failure::Denied,
            Failure::Unavailable,
            Failure::Unsupported,
            Failure::Invalid("why".to_owned()),
            Failure::NotIndexed,
            Failure::Stale(None),
            Failure::Stale(Some(Input::After)),
            Failure::Stale(Some(Input::Entry)),
            Failure::Ambiguous {
                input: Some(Input::Session(1)),
                candidates: vec![Candidate {
                    handle: Printed("0d54d8fc".to_owned()),
                    ts: None,
                    kind: Kind::Thinking,
                    text: "t".to_owned(),
                    len: 1,
                    tool: None,
                    session: None,
                    opens_cursor: true,
                }],
                more: true,
            },
            Failure::Ambiguous {
                input: Some(Input::Entry),
                candidates: vec![Candidate {
                    handle: Printed("zyxwvuts".to_owned()),
                    ts: Some(Timestamp(5)),
                    kind: Kind::ToolCall,
                    text: "call".to_owned(),
                    len: 4,
                    tool: Some("Bash".to_owned()),
                    session: Some(Printed("0d54d8fc".to_owned())),
                    opens_cursor: false,
                }],
                more: false,
            },
            Failure::Deadline,
            Failure::Busy { retry_after_ms: 7 },
        ] {
            assert_eq!(
                Failure::from_wire(failure.clone().into_wire()).unwrap(),
                failure
            );
        }
    }

    #[test]
    fn a_candidate_without_the_flag_does_not_open_the_cursor() {
        let candidate = Candidate::from_wire(v1::Candidate::default()).unwrap();
        assert!(!candidate.opens_cursor);
    }

    #[test]
    fn a_refused_input_this_build_does_not_know_names_no_input() {
        let failure = |reason: v1::failure::Reason, input| {
            Failure::from_wire(v1::Failure {
                reason: reason.into(),
                input,
                ..v1::Failure::default()
            })
            .unwrap()
        };
        let input = |field: i32, index| Some(v1::Input { field, index });
        for reason in [v1::failure::Reason::Stale, v1::failure::Reason::Ambiguous] {
            for unknown in [None, input(0, 0), input(5, 1), input(-1, 0)] {
                let read = failure(reason, unknown);
                assert!(
                    matches!(
                        read,
                        Failure::Stale(None) | Failure::Ambiguous { input: None, .. }
                    ),
                    "{unknown:?}: {read:?}"
                );
            }
        }
        assert_eq!(
            failure(
                v1::failure::Reason::Stale,
                input(v1::input::Field::Sessions.into(), u32::MAX)
            ),
            Failure::Stale(Some(Input::Session(u32::MAX as usize)))
        );
    }
}
