use std::borrow::Cow;

use serde::Deserialize;
use serde_json::value::RawValue;
use taipe_core::index::{Doc, DocId, DocKey, Kind, Parser, SessionId, Timestamp};
use taipe_core::log::{Entry, Kept};

use crate::walk::Strings;

/// Docs one line may yield; blocks past the last one join it.
const MAX_DOCS: usize = 256;

/// Wrapper keys that carry no conversation, left out when a whole record
/// becomes a doc. A key Claude Code adds later only adds noise.
const WRAPPER: &[&str] = &[
    "type",
    "uuid",
    "parentUuid",
    "leafUuid",
    "sessionId",
    "session_id",
    "agentId",
    "timestamp",
    "cwd",
    "version",
    "gitBranch",
    "userType",
    "entrypoint",
    "slug",
    "isSidechain",
    "renderedRole",
    "renderedInHumanTurn",
    "promptId",
    "requestId",
];

/// Claude Code transcripts. Anchors on the Anthropic Messages API message
/// inside each record; of the record around it, reads only the id, session,
/// subagent and time.
pub struct ClaudeCode;

#[derive(Deserialize)]
struct Record<'a> {
    #[serde(rename = "type", borrow, default)]
    kind: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    uuid: Option<Cow<'a, str>>,
    #[serde(rename = "sessionId", borrow, default)]
    session: Option<Cow<'a, str>>,
    #[serde(rename = "agentId", borrow, default)]
    agent: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    timestamp: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    message: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Message<'a> {
    #[serde(borrow, default)]
    role: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Block<'a> {
    #[serde(rename = "type", borrow, default)]
    kind: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    text: Option<&'a RawValue>,
    #[serde(borrow, default)]
    thinking: Option<&'a RawValue>,
    #[serde(borrow, default)]
    name: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    id: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    input: Option<&'a RawValue>,
    #[serde(borrow, default)]
    tool_use_id: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
}

impl Parser for ClaudeCode {
    fn parse(&self, entry: &Entry) -> Vec<Doc> {
        match &entry.kept {
            Kept::Whole(line) => parse_line(entry, line).unwrap_or_else(|_| vec![raw(entry, line)]),
            Kept::Stub { prefix, suffix } => vec![stub(entry, prefix, suffix)],
        }
    }
}

/// What every doc of one record shares.
struct Common {
    lsn: taipe_core::log::Lsn,
    key: DocKey,
    ts: Option<Timestamp>,
    session: Option<SessionId>,
    agent: Option<String>,
}

impl Common {
    fn doc(&self, n: usize, kind: Kind, text: String) -> Option<Doc> {
        Some(Doc {
            id: DocId {
                lsn: self.lsn,
                n: u32::try_from(n).ok()?,
            },
            key: self.key.clone(),
            ts: self.ts,
            session: self.session.clone(),
            agent: self.agent.clone(),
            kind,
            tool: None,
            call: None,
            text: clean(text),
            truncated: false,
        })
    }
}

fn parse_line(entry: &Entry, line: &[u8]) -> serde_json::Result<Vec<Doc>> {
    let record: Record<'_> = serde_json::from_slice(line)?;
    let common = Common {
        lsn: entry.lsn,
        key: record.uuid.as_deref().map_or_else(
            || DocKey::Line {
                stream: entry.stream.clone(),
                digest: entry.digest,
            },
            |uuid| DocKey::Record(uuid.to_owned()),
        ),
        ts: record.timestamp.as_deref().and_then(timestamp),
        session: record.session.as_deref().map(SessionId::from),
        agent: record.agent.map(Cow::into_owned),
    };
    if let Some(message) = record.message {
        return message_docs(&common, message);
    }
    match record.kind.as_deref() {
        Some("ai-title" | "attachment") => {
            let mut strings = Strings::default();
            strings.walk(
                &RawValue::from_string(String::from_utf8_lossy(line).into_owned())?,
                WRAPPER,
            )?;
            if strings.denied {
                return Ok(Vec::new());
            }
            Ok(common
                .doc(0, Kind::Other, strings.join())
                .into_iter()
                .filter(|doc| !doc.text.is_empty())
                .collect())
        }
        _ => Ok(Vec::new()),
    }
}

/// Returns an `Other` doc of every string in `value`, for JSON whose shape the
/// parser does not know, unless it has no text.
fn other(common: &Common, n: usize, value: &RawValue) -> serde_json::Result<Option<Doc>> {
    let mut strings = Strings::default();
    strings.walk(value, &[])?;
    Ok(common
        .doc(n, Kind::Other, strings.join())
        .filter(|doc| !doc.text.is_empty()))
}

fn message_docs(common: &Common, raw: &RawValue) -> serde_json::Result<Vec<Doc>> {
    let Ok(message) = serde_json::from_str::<Message<'_>>(raw.get()) else {
        return Ok(other(common, 0, raw)?.into_iter().collect());
    };
    let role = message.role.as_deref();
    let Some(content) = message.content else {
        return Ok(Vec::new());
    };
    let text_kind = match role {
        Some("user") => Kind::Prompt,
        Some("assistant") => Kind::Response,
        _ => Kind::Other,
    };
    match content.get().trim_start().as_bytes().first() {
        Some(b'"') => {
            let text: Cow<'_, str> = serde_json::from_str(content.get())?;
            Ok(common
                .doc(0, text_kind, text.into_owned())
                .into_iter()
                .filter(|doc| !doc.text.is_empty())
                .collect())
        }
        Some(b'[') => {
            let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
            let mut docs = Vec::new();
            let mut overflow = Vec::new();
            for (n, block) in blocks.into_iter().enumerate() {
                let Some(mut doc) = block_doc(common, n, block, text_kind)? else {
                    continue;
                };
                if n.saturating_add(1) >= MAX_DOCS {
                    overflow.push(std::mem::take(&mut doc.text));
                } else {
                    docs.push(doc);
                }
            }
            if !overflow.is_empty() {
                docs.extend(common.doc(
                    MAX_DOCS.saturating_sub(1),
                    Kind::Other,
                    overflow.join("\n"),
                ));
            }
            Ok(docs)
        }
        _ => Ok(other(common, 0, content)?.into_iter().collect()),
    }
}

fn block_doc(
    common: &Common,
    n: usize,
    block: &RawValue,
    text_kind: Kind,
) -> serde_json::Result<Option<Doc>> {
    let Ok(parsed) = serde_json::from_str::<Block<'_>>(block.get()) else {
        return other(common, n, block);
    };
    let mut strings = Strings::default();
    let walk = |value: Option<&RawValue>, strings: &mut Strings| {
        value.map_or(Ok(()), |value| strings.walk(value, &[]))
    };
    let (kind, tool, call) = match parsed.kind.as_deref() {
        Some("text") => {
            walk(parsed.text, &mut strings)?;
            (text_kind, None, None)
        }
        Some("thinking") => {
            walk(parsed.thinking, &mut strings)?;
            (Kind::Thinking, None, None)
        }
        Some("tool_use") => {
            strings
                .texts
                .extend(parsed.name.as_deref().map(str::to_owned));
            walk(parsed.input, &mut strings)?;
            (
                Kind::ToolCall,
                parsed.name.map(Cow::into_owned),
                parsed.id.map(Cow::into_owned),
            )
        }
        Some("tool_result") => {
            walk(parsed.content, &mut strings)?;
            (
                Kind::ToolOutput,
                None,
                parsed.tool_use_id.map(Cow::into_owned),
            )
        }
        Some("image" | "document" | "redacted_thinking") => return Ok(None),
        _ => {
            strings.walk(block, &["type"])?;
            (Kind::Other, None, None)
        }
    };
    let text = strings.join();
    if text.is_empty() && kind != Kind::ToolCall {
        return Ok(None);
    }
    Ok(common
        .doc(n, kind, text)
        .map(|doc| Doc { tool, call, ..doc }))
}

fn timestamp(text: &str) -> Option<Timestamp> {
    text.parse::<jiff::Timestamp>()
        .ok()
        .map(|ts| Timestamp(ts.as_millisecond()))
}

fn clean(text: String) -> String {
    if text.contains('\0') {
        text.replace('\0', "")
    } else {
        text
    }
}

/// A line that does not parse, indexed as its text so that malformed records
/// cannot hide their content.
fn raw(entry: &Entry, line: &[u8]) -> Doc {
    Doc {
        id: DocId {
            lsn: entry.lsn,
            n: 0,
        },
        key: DocKey::Line {
            stream: entry.stream.clone(),
            digest: entry.digest,
        },
        ts: None,
        session: None,
        agent: None,
        kind: Kind::Other,
        tool: None,
        call: None,
        text: clean(String::from_utf8_lossy(line).into_owned()),
        truncated: false,
    }
}

/// A line too long to store, indexed as the text of its two ends.
fn stub(entry: &Entry, prefix: &[u8], suffix: &[u8]) -> Doc {
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(prefix),
        String::from_utf8_lossy(suffix)
    );
    Doc {
        key: DocKey::Stub(entry.digest),
        truncated: true,
        text: clean(text),
        ..raw(entry, &[])
    }
}

#[cfg(test)]
mod tests;
