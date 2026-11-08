//! The query protocol's messages to and from the core's types.

use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use taipe_core::index::{DocId, Kind, SessionId, Timestamp};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
use taipe_core::search::{
    Collapse, EntryRef, Filter, Hit, MAX_LIMIT, Order, Page, Query, Shown, ShownDoc, ShownEntry,
    Snippet, TextPosition,
};
use taipe_proto::query::v1;

use super::{ShowArgs, Violation, cursor};

/// Why the server does not run a request it read: one that broke the
/// protocol ends the connection, one it cannot run is answered so.
pub(super) enum Refusal {
    Violation(Violation),
    Invalid(String),
}

impl From<Violation> for Refusal {
    fn from(violation: Violation) -> Self {
        Self::Violation(violation)
    }
}

fn invalid(detail: impl Into<String>) -> Refusal {
    Refusal::Invalid(detail.into())
}

/// Returns the query a request asks for and its budget, unset for the
/// server's default.
pub(super) fn search_request(
    request: v1::SearchRequest,
) -> Result<(Query, Option<Duration>), Refusal> {
    let time = match request.time {
        None => None,
        Some(time) => {
            let start = Timestamp(time.from_ms.unwrap_or(i64::MIN));
            let end = Timestamp(time.until_ms.unwrap_or(i64::MAX));
            if start > end {
                return Err(invalid("the time range starts after it ends"));
            }
            Some(start..end)
        }
    };
    let kinds = request
        .kinds
        .iter()
        .map(|&kind| {
            v1::Kind::try_from(kind)
                .ok()
                .and_then(kind_from_wire)
                .ok_or_else(|| invalid(format!("kind {kind} is not one this server knows")))
        })
        .collect::<Result<_, _>>()?;
    let order = match v1::Order::try_from(request.order) {
        Ok(v1::Order::Relevance) => Order::Relevance,
        Ok(v1::Order::Newest) => Order::Newest,
        Ok(v1::Order::Oldest) => Order::Oldest,
        Ok(v1::Order::Unspecified) => return Err(invalid("the order is unset")),
        Err(_) => {
            return Err(invalid(format!(
                "order {} is not one this server knows",
                request.order
            )));
        }
    };
    let collapse = match v1::Collapse::try_from(request.collapse) {
        Ok(v1::Collapse::Unspecified) => None,
        Ok(v1::Collapse::Session) => Some(Collapse::Session),
        Err(_) => {
            return Err(invalid(format!(
                "collapse {} is not one this server knows",
                request.collapse
            )));
        }
    };
    let limit = u16::try_from(request.limit)
        .map_err(|_| invalid(format!("limit {} is not in 1..={MAX_LIMIT}", request.limit)))?;
    let after = if request.after.is_empty() {
        None
    } else {
        Some(
            cursor::decode(&request.after)
                .ok_or_else(|| invalid("the cursor is not one this server made"))?,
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
            .iter()
            .map(entry_from_wire)
            .collect::<Result<_, _>>()?,
        exclude_texts: request
            .exclude_texts
            .iter()
            .map(digest)
            .collect::<Result<_, _>>()?,
    };
    let budget = (request.budget_ms > 0).then(|| Duration::from_millis(request.budget_ms.into()));
    Ok((query, budget))
}

pub(super) fn search_request_to_wire(query: &Query, budget: Option<Duration>) -> v1::SearchRequest {
    let time = query.filter.time.as_ref().map(|time| v1::TimeRange {
        from_ms: (time.start.0 != i64::MIN).then_some(time.start.0),
        until_ms: (time.end.0 != i64::MAX).then_some(time.end.0),
    });
    let order = match query.order {
        Order::Relevance => v1::Order::Relevance,
        Order::Newest => v1::Order::Newest,
        Order::Oldest => v1::Order::Oldest,
    };
    v1::SearchRequest {
        terms: query.terms.clone(),
        exclude: query.exclude.clone(),
        time,
        sessions: query.filter.sessions.iter().map(|s| s.0.clone()).collect(),
        exclude_sessions: query
            .filter
            .exclude_sessions
            .iter()
            .map(|s| s.0.clone())
            .collect(),
        kinds: query
            .filter
            .kinds
            .iter()
            .map(|&kind| kind_to_wire(kind).into())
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
            .as_ref()
            .map_or_else(Bytes::new, |after| cursor::encode(after).into()),
        exclude_entries: query.exclude_entries.iter().map(entry_to_wire).collect(),
        exclude_texts: query.exclude_texts.iter().map(digest_to_wire).collect(),
        budget_ms: budget.map_or(0, |budget| {
            u32::try_from(budget.as_millis()).unwrap_or(u32::MAX).max(1)
        }),
    }
}

pub(super) fn show_request(request: &v1::ShowRequest) -> Result<ShowArgs, Refusal> {
    let entry = request
        .entry
        .as_ref()
        .ok_or(Violation::Missing("ShowRequest.entry"))?;
    Ok(ShowArgs {
        entry: entry_from_wire(entry)?,
        before: request.before,
        after: request.after,
        from: request.from.as_ref().map(position_from_wire),
    })
}

pub(super) fn show_request_to_wire(show: &ShowArgs) -> v1::ShowRequest {
    v1::ShowRequest {
        entry: Some(entry_to_wire(&show.entry)),
        before: show.before,
        after: show.after,
        from: show.from.map(position_to_wire),
    }
}

pub(super) fn page_to_wire(page: &Page) -> v1::SearchResponse {
    v1::SearchResponse {
        hits: page.hits.iter().map(hit_to_wire).collect(),
        at: page.at.0,
        next: page
            .next
            .as_ref()
            .map_or_else(Bytes::new, |next| cursor::encode(next).into()),
        ignored: page
            .ignored
            .iter()
            .map(|&at| u32::try_from(at).unwrap_or(u32::MAX))
            .collect(),
    }
}

pub(super) fn page_from_wire(page: v1::SearchResponse) -> Result<Page, Violation> {
    let next = if page.next.is_empty() {
        None
    } else {
        Some(cursor::decode(&page.next).ok_or(Violation::Cursor)?)
    };
    Ok(Page {
        hits: page
            .hits
            .into_iter()
            .map(hit_from_wire)
            .collect::<Result<_, _>>()?,
        at: Lsn(page.at),
        next,
        ignored: page.ignored.into_iter().map(|at| at as usize).collect(),
    })
}

fn hit_to_wire(hit: &Hit) -> v1::Hit {
    v1::Hit {
        entry: Some(entry_to_wire(&hit.entry)),
        doc: hit.doc.n,
        text: digest_to_wire(&hit.text),
        len: hit.len,
        truncated: hit.truncated,
        ts_ms: hit.ts.map(|ts| ts.0),
        session: hit.session.as_ref().map(|session| session.0.clone()),
        agent: hit.agent.clone(),
        kind: kind_to_wire(hit.kind).into(),
        tool: hit.tool.clone(),
        call: hit.call.clone(),
        score: hit.score,
        snippet: Some(v1::Snippet {
            text: hit.snippet.text.clone(),
            start: hit.snippet.start as u64,
            matches: hit
                .snippet
                .matches
                .iter()
                .flat_map(|range| [range.start, range.end])
                .map(|at| u32::try_from(at).unwrap_or(u32::MAX))
                .collect(),
        }),
    }
}

fn hit_from_wire(hit: v1::Hit) -> Result<Hit, Violation> {
    let entry = entry_from_wire(hit.entry.as_ref().ok_or(Violation::Missing("Hit.entry"))?)?;
    let snippet = hit.snippet.ok_or(Violation::Missing("Hit.snippet"))?;
    let (pairs, rest) = snippet.matches.as_chunks::<2>();
    if !rest.is_empty() || pairs.iter().any(|[start, end]| start >= end) {
        return Err(Violation::Matches);
    }
    Ok(Hit {
        doc: DocId {
            lsn: entry.lsn,
            n: hit.doc,
        },
        entry,
        text: digest(&hit.text)?,
        len: hit.len,
        truncated: hit.truncated,
        ts: hit.ts_ms.map(Timestamp),
        session: hit.session.map(SessionId),
        agent: hit.agent,
        kind: kind_shown(hit.kind),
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

pub(super) fn shown_to_wire(shown: &Shown) -> v1::ShowResponse {
    v1::ShowResponse {
        identity: Bytes::copy_from_slice(&shown.stream.identity.0),
        path: Bytes::copy_from_slice(shown.stream.path.as_os_str().as_bytes()),
        generation: shown.generation,
        entries: shown
            .entries
            .iter()
            .map(|entry| v1::ShownEntry {
                entry: Some(entry_to_wire(&entry.entry)),
                seq: entry.seq,
                harness: entry.harness.0.clone(),
                stub: entry.stub,
                redacted: entry.redacted,
                doc_count: entry.doc_count,
                docs: entry.docs.iter().map(doc_to_wire).collect(),
                more: entry.more.map(position_to_wire),
            })
            .collect(),
        more_before: shown.more_before,
        more_after: shown.more_after,
    }
}

pub(super) fn shown_from_wire(shown: v1::ShowResponse) -> Result<Shown, Violation> {
    let identity =
        <[u8; 16]>::try_from(&shown.identity[..]).map_err(|_| Violation::IdentityLength)?;
    let path: PathBuf = OsString::from_vec(shown.path.to_vec()).into();
    Ok(Shown {
        stream: StreamId::new(IdentityId(identity), path),
        generation: shown.generation,
        entries: shown
            .entries
            .into_iter()
            .map(|entry| {
                Ok(ShownEntry {
                    entry: entry_from_wire(
                        entry
                            .entry
                            .as_ref()
                            .ok_or(Violation::Missing("ShownEntry.entry"))?,
                    )?,
                    seq: entry.seq,
                    harness: Harness(entry.harness),
                    stub: entry.stub,
                    redacted: entry.redacted,
                    doc_count: entry.doc_count,
                    docs: entry
                        .docs
                        .into_iter()
                        .map(doc_from_wire)
                        .collect::<Result<_, _>>()?,
                    more: entry.more.as_ref().map(position_from_wire),
                })
            })
            .collect::<Result<_, Violation>>()?,
        more_before: shown.more_before,
        more_after: shown.more_after,
    })
}

fn doc_to_wire(doc: &ShownDoc) -> v1::Doc {
    v1::Doc {
        n: doc.n,
        kind: kind_to_wire(doc.kind).into(),
        digest: digest_to_wire(&doc.digest),
        ts_ms: doc.ts.map(|ts| ts.0),
        session: doc.session.as_ref().map(|session| session.0.clone()),
        agent: doc.agent.clone(),
        tool: doc.tool.clone(),
        call: doc.call.clone(),
        text: doc.text.clone(),
        start: doc.start,
        len: doc.len,
    }
}

fn doc_from_wire(doc: v1::Doc) -> Result<ShownDoc, Violation> {
    Ok(ShownDoc {
        n: doc.n,
        kind: kind_shown(doc.kind),
        digest: digest(&doc.digest)?,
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

fn entry_from_wire(entry: &v1::EntryRef) -> Result<EntryRef, Violation> {
    Ok(EntryRef {
        lsn: Lsn(entry.lsn),
        topic_chain: digest(&entry.topic_chain)?,
    })
}

fn entry_to_wire(entry: &EntryRef) -> v1::EntryRef {
    v1::EntryRef {
        lsn: entry.lsn.0,
        topic_chain: digest_to_wire(&entry.topic_chain),
    }
}

fn position_from_wire(position: &v1::TextPosition) -> TextPosition {
    TextPosition {
        doc: position.doc,
        offset: position.offset,
    }
}

fn position_to_wire(position: TextPosition) -> v1::TextPosition {
    v1::TextPosition {
        doc: position.doc,
        offset: position.offset,
    }
}

fn digest(bytes: &Bytes) -> Result<Digest, Violation> {
    <[u8; 32]>::try_from(&bytes[..])
        .map(Digest::from_bytes)
        .map_err(|_| Violation::DigestLength)
}

fn digest_to_wire(digest: &Digest) -> Bytes {
    Bytes::copy_from_slice(digest.as_bytes())
}

fn kind_from_wire(kind: v1::Kind) -> Option<Kind> {
    match kind {
        v1::Kind::Unspecified => None,
        v1::Kind::Prompt => Some(Kind::Prompt),
        v1::Kind::Response => Some(Kind::Response),
        v1::Kind::ToolCall => Some(Kind::ToolCall),
        v1::Kind::ToolOutput => Some(Kind::ToolOutput),
        v1::Kind::Thinking => Some(Kind::Thinking),
        v1::Kind::Other => Some(Kind::Other),
    }
}

/// Reads a kind the server sent, one this build does not know as
/// [`Kind::Other`].
fn kind_shown(kind: i32) -> Kind {
    v1::Kind::try_from(kind)
        .ok()
        .and_then(kind_from_wire)
        .unwrap_or(Kind::Other)
}

fn kind_to_wire(kind: Kind) -> v1::Kind {
    match kind {
        Kind::Prompt => v1::Kind::Prompt,
        Kind::Response => v1::Kind::Response,
        Kind::ToolCall => v1::Kind::ToolCall,
        Kind::ToolOutput => v1::Kind::ToolOutput,
        Kind::Thinking => v1::Kind::Thinking,
        Kind::Other => v1::Kind::Other,
    }
}
