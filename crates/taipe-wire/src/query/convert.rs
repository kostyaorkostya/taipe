//! The query protocol's messages to and from the core's types.

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use taipe_core::index::{DocId, Kind, SessionId, Timestamp};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
use taipe_core::search::{
    Collapse, Cursor, EntryRef, Filter, Hit, MAX_LIMIT, Order, Page, Query, Shown, ShownDoc,
    ShownEntry, Snippet, TextPosition,
};
use taipe_proto::query::v1;

use super::{CursorBytes, SearchArgs, ShowArgs, Violation};

/// Converts a core type to the message the query protocol carries it in,
/// and back. A trait, as `From` cannot join two types foreign to this crate.
pub(super) trait Wire: Sized {
    type Message;

    fn into_wire(self) -> Self::Message;

    fn from_wire(message: Self::Message) -> Result<Self, Violation>;
}

/// Why the server does not run a request it read: one that broke the
/// protocol ends the connection, one it cannot run is answered so.
pub(super) enum Refusal {
    Violation(Violation),
    Invalid(String),
}

impl Refusal {
    fn invalid(detail: impl Into<String>) -> Self {
        Self::Invalid(detail.into())
    }
}

impl From<Violation> for Refusal {
    fn from(violation: Violation) -> Self {
        Self::Violation(violation)
    }
}

/// Returns the time a search request's `budget_ms` allows it, `None` for
/// the server's default.
pub(super) fn budget(budget_ms: u32) -> Option<Duration> {
    (budget_ms > 0).then(|| Duration::from_millis(budget_ms.into()))
}

impl SearchArgs {
    /// Reads the search a request asks for.
    pub(super) fn from_wire(request: v1::SearchRequest) -> Result<Self, Refusal> {
        let time = match request.time {
            None => None,
            Some(time) => {
                let start = Timestamp(time.from_ms.unwrap_or(i64::MIN));
                let end = Timestamp(time.until_ms.unwrap_or(i64::MAX));
                if start > end {
                    return Err(Refusal::invalid("the time range starts after it ends"));
                }
                Some(start..end)
            }
        };
        let kinds = request
            .kinds
            .iter()
            .map(|&kind| {
                Kind::from_wire(kind).map_err(|_| {
                    Refusal::invalid(format!("kind {kind} is not one this server knows"))
                })
            })
            .collect::<Result<_, _>>()?;
        let order = match v1::Order::try_from(request.order) {
            Ok(v1::Order::Relevance) => Order::Relevance,
            Ok(v1::Order::Newest) => Order::Newest,
            Ok(v1::Order::Oldest) => Order::Oldest,
            Ok(v1::Order::Unspecified) => return Err(Refusal::invalid("the order is unset")),
            Err(_) => {
                return Err(Refusal::invalid(format!(
                    "order {} is not one this server knows",
                    request.order
                )));
            }
        };
        let collapse = match v1::Collapse::try_from(request.collapse) {
            Ok(v1::Collapse::Unspecified) => None,
            Ok(v1::Collapse::Session) => Some(Collapse::Session),
            Err(_) => {
                return Err(Refusal::invalid(format!(
                    "collapse {} is not one this server knows",
                    request.collapse
                )));
            }
        };
        let limit = u16::try_from(request.limit).map_err(|_| {
            Refusal::invalid(format!("limit {} is not in 1..={MAX_LIMIT}", request.limit))
        })?;
        let after = if request.after.is_empty() {
            None
        } else {
            Some(
                Cursor::from_wire(request.after)
                    .map_err(|_| Refusal::invalid("the cursor is not one this server made"))?,
            )
        };
        let query = Query {
            terms: request.terms,
            exclude: request.exclude,
            filter: Filter {
                time,
                sessions: request.sessions.into_iter().map(SessionId).collect(),
                exclude_sessions: request
                    .exclude_sessions
                    .into_iter()
                    .map(SessionId)
                    .collect(),
                kinds,
                tools: request.tools,
            },
            order,
            collapse,
            limit,
            after,
            exclude_entries: request
                .exclude_entries
                .into_iter()
                .map(EntryRef::from_wire)
                .collect::<Result<_, _>>()?,
            exclude_texts: request
                .exclude_texts
                .into_iter()
                .map(Digest::from_wire)
                .collect::<Result<_, _>>()?,
        };
        Ok(Self {
            query,
            budget: budget(request.budget_ms),
        })
    }
}

impl SearchArgs<CursorBytes> {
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
        let names = |sessions: &[SessionId]| sessions.iter().map(|s| s.0.clone()).collect();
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
            after: query.after.clone().map_or_else(Bytes::new, Wire::into_wire),
            exclude_entries: query
                .exclude_entries
                .iter()
                .copied()
                .map(Wire::into_wire)
                .collect(),
            exclude_texts: query
                .exclude_texts
                .iter()
                .copied()
                .map(Wire::into_wire)
                .collect(),
            budget_ms: self.budget.map_or(0, |budget| {
                u32::try_from(budget.as_millis()).unwrap_or(u32::MAX).max(1)
            }),
        }
    }
}

impl Wire for ShowArgs {
    type Message = v1::ShowRequest;

    fn into_wire(self) -> v1::ShowRequest {
        v1::ShowRequest {
            entry: Some(self.entry.into_wire()),
            before: self.before,
            after: self.after,
            from: self.from.map(Wire::into_wire),
        }
    }

    fn from_wire(request: v1::ShowRequest) -> Result<Self, Violation> {
        let entry = request
            .entry
            .ok_or(Violation::Missing("ShowRequest.entry"))?;
        Ok(Self {
            entry: EntryRef::from_wire(entry)?,
            before: request.before,
            after: request.after,
            from: request.from.map(TextPosition::from_wire).transpose()?,
        })
    }
}

impl<C: Wire<Message = Bytes>> Wire for Page<C> {
    type Message = v1::SearchResponse;

    fn into_wire(self) -> v1::SearchResponse {
        v1::SearchResponse {
            hits: self.hits.into_iter().map(Wire::into_wire).collect(),
            at: self.at.0,
            next: self.next.map_or_else(Bytes::new, Wire::into_wire),
            ignored: self
                .ignored
                .iter()
                .map(|&at| u32::try_from(at).unwrap_or(u32::MAX))
                .collect(),
        }
    }

    fn from_wire(page: v1::SearchResponse) -> Result<Self, Violation> {
        let next = if page.next.is_empty() {
            None
        } else {
            Some(C::from_wire(page.next)?)
        };
        Ok(Self {
            hits: page
                .hits
                .into_iter()
                .map(Hit::from_wire)
                .collect::<Result<_, _>>()?,
            at: Lsn(page.at),
            next,
            ignored: page.ignored.into_iter().map(|at| at as usize).collect(),
        })
    }
}

impl Wire for Hit {
    type Message = v1::Hit;

    fn into_wire(self) -> v1::Hit {
        v1::Hit {
            entry: Some(self.entry.into_wire()),
            doc: self.doc.n,
            text: self.text.into_wire(),
            len: self.len,
            truncated: self.truncated,
            ts_ms: self.ts.map(|ts| ts.0),
            session: self.session.map(|session| session.0),
            agent: self.agent,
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
            text: Digest::from_wire(hit.text)?,
            len: hit.len,
            truncated: hit.truncated,
            ts: hit.ts_ms.map(Timestamp),
            session: hit.session.map(SessionId),
            agent: hit.agent,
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
            agent: self.agent,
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
            session: doc.session.map(SessionId),
            agent: doc.agent,
            tool: doc.tool,
            call: doc.call,
            text: doc.text,
            start: doc.start,
            len: doc.len,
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
        Ok(Self {
            doc: position.doc,
            offset: position.offset,
        })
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
