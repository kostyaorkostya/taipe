use std::borrow::Cow;

use serde::Deserialize;
use serde::de::Error as _;
use serde_json::value::RawValue;
use taipe_core::index::{Doc, DocId, DocKey, Kind, Parser, SessionId, Timestamp};
use taipe_core::log::{Entry, Kept};

use crate::walk::Text;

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
    kind: Option<Str<'a>>,
    #[serde(borrow, default)]
    uuid: Option<Str<'a>>,
    #[serde(rename = "sessionId", borrow, default)]
    session: Option<Str<'a>>,
    #[serde(rename = "agentId", borrow, default)]
    agent: Option<Str<'a>>,
    #[serde(borrow, default)]
    timestamp: Option<Str<'a>>,
    #[serde(borrow, default)]
    message: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Message<'a> {
    #[serde(borrow, default)]
    role: Option<Str<'a>>,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Block<'a> {
    #[serde(rename = "type", borrow, default)]
    kind: Option<Str<'a>>,
    #[serde(borrow, default)]
    text: Option<&'a RawValue>,
    #[serde(borrow, default)]
    thinking: Option<&'a RawValue>,
    #[serde(borrow, default)]
    name: Option<Str<'a>>,
    #[serde(borrow, default)]
    id: Option<Str<'a>>,
    #[serde(borrow, default)]
    input: Option<&'a RawValue>,
    #[serde(borrow, default)]
    tool_use_id: Option<Str<'a>>,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
}

/// A string borrowed from the line unless it had escapes. serde borrows into a
/// `Cow` only when the `Cow` is the field itself; an `Option<Cow<str>>` field
/// always allocates, which this wrapper avoids.
#[derive(Deserialize)]
#[serde(transparent)]
struct Str<'a>(#[serde(borrow)] Cow<'a, str>);

impl Str<'_> {
    fn into_owned(self) -> String {
        self.0.into_owned()
    }
}

impl std::ops::Deref for Str<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl Parser for ClaudeCode {
    fn parse(&self, entry: &Entry) -> Vec<Doc> {
        match &entry.kept {
            Kept::Whole(line) => parse_line(entry, line).unwrap_or_else(|_| vec![raw(entry, line)]),
            Kept::Stub { prefix, suffix } => vec![stub(entry, prefix, suffix)],
        }
    }
}

/// The docs of one parsed record: what they share, and how each is made.
struct RecordDocs {
    lsn: taipe_core::log::Lsn,
    key: DocKey,
    ts: Option<Timestamp>,
    session: Option<SessionId>,
    agent: Option<String>,
}

fn parse_line(entry: &Entry, line: &[u8]) -> serde_json::Result<Vec<Doc>> {
    let record: Record<'_> = serde_json::from_slice(line)?;
    let docs = RecordDocs::new(entry, &record);
    if let Some(message) = record.message {
        return docs.message(message);
    }
    match record.kind.as_deref() {
        Some("ai-title" | "attachment") => docs.whole_record(line),
        _ => Ok(Vec::new()),
    }
}

impl RecordDocs {
    fn new(entry: &Entry, record: &Record<'_>) -> Self {
        Self {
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
            agent: record.agent.as_deref().map(str::to_owned),
        }
    }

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
            text,
            truncated: false,
        })
    }

    /// Returns the doc unless it has no text.
    fn nonempty(&self, n: usize, kind: Kind, text: String) -> Option<Doc> {
        self.doc(n, kind, text).filter(|doc| !doc.text.is_empty())
    }

    /// Returns one `Other` doc of a record without a message: its strings
    /// outside the wrapper, or none if it carries a denied field.
    fn whole_record(&self, line: &[u8]) -> serde_json::Result<Vec<Doc>> {
        let json = std::str::from_utf8(line).map_err(serde_json::Error::custom)?;
        let mut out = String::new();
        let mut text = Text::new(&mut out);
        text.walk(json, WRAPPER)?;
        if text.denied {
            return Ok(Vec::new());
        }
        Ok(self.nonempty(0, Kind::Other, out).into_iter().collect())
    }

    /// Returns an `Other` doc of every string in `value`, for JSON whose shape
    /// the parser does not know, unless it has no text.
    fn other(&self, n: usize, value: &RawValue) -> serde_json::Result<Option<Doc>> {
        let mut out = String::new();
        Text::new(&mut out).walk(value.get(), &[])?;
        Ok(self.nonempty(n, Kind::Other, out))
    }

    fn message(&self, raw: &RawValue) -> serde_json::Result<Vec<Doc>> {
        let Ok(message) = serde_json::from_str::<Message<'_>>(raw.get()) else {
            return Ok(self.other(0, raw)?.into_iter().collect());
        };
        let Some(content) = message.content else {
            return Ok(Vec::new());
        };
        let text_kind = match message.role.as_deref() {
            Some("user") => Kind::Prompt,
            Some("assistant") => Kind::Response,
            _ => Kind::Other,
        };
        match content.get().trim_start().as_bytes().first() {
            Some(b'"') => {
                let text: Cow<'_, str> = serde_json::from_str(content.get())?;
                Ok(self
                    .nonempty(0, text_kind, clean(text.into_owned()))
                    .into_iter()
                    .collect())
            }
            Some(b'[') => self.blocks(content, text_kind),
            _ => Ok(self.other(0, content)?.into_iter().collect()),
        }
    }

    /// Returns a doc per content block, the blocks past [`MAX_DOCS`] joined
    /// into the last.
    fn blocks(&self, content: &RawValue, text_kind: Kind) -> serde_json::Result<Vec<Doc>> {
        let blocks: Vec<&RawValue> = serde_json::from_str(content.get())?;
        let mut docs = Vec::new();
        let mut overflow = String::new();
        let mut overflowed = false;
        {
            let mut joined = Text::new(&mut overflow);
            for (n, block) in blocks.into_iter().enumerate() {
                let Some(doc) = self.block(n, block, text_kind)? else {
                    continue;
                };
                if n.saturating_add(1) >= MAX_DOCS {
                    joined.push(&doc.text);
                    overflowed = true;
                } else {
                    docs.push(doc);
                }
            }
        }
        if overflowed {
            docs.extend(self.doc(MAX_DOCS.saturating_sub(1), Kind::Other, overflow));
        }
        Ok(docs)
    }

    fn block(
        &self,
        n: usize,
        block: &RawValue,
        text_kind: Kind,
    ) -> serde_json::Result<Option<Doc>> {
        let Ok(parsed) = serde_json::from_str::<Block<'_>>(block.get()) else {
            return self.other(n, block);
        };
        let mut out = String::new();
        let mut text = Text::new(&mut out);
        let walk = |value: Option<&RawValue>, text: &mut Text<'_, String>| {
            value.map_or(Ok(()), |value| text.walk(value.get(), &[]))
        };
        let (kind, tool, call) = match parsed.kind.as_deref() {
            Some("text") => {
                walk(parsed.text, &mut text)?;
                (text_kind, None, None)
            }
            Some("thinking") => {
                walk(parsed.thinking, &mut text)?;
                (Kind::Thinking, None, None)
            }
            Some("tool_use") => {
                if let Some(name) = parsed.name.as_deref() {
                    text.push(name);
                }
                walk(parsed.input, &mut text)?;
                (
                    Kind::ToolCall,
                    parsed.name.map(Str::into_owned),
                    parsed.id.map(Str::into_owned),
                )
            }
            Some("tool_result") => {
                walk(parsed.content, &mut text)?;
                (
                    Kind::ToolOutput,
                    None,
                    parsed.tool_use_id.map(Str::into_owned),
                )
            }
            Some("image" | "document" | "redacted_thinking") => return Ok(None),
            _ => {
                text.walk(block.get(), &["type"])?;
                (Kind::Other, None, None)
            }
        };
        if out.is_empty() && kind != Kind::ToolCall {
            return Ok(None);
        }
        Ok(self.doc(n, kind, out).map(|doc| Doc { tool, call, ..doc }))
    }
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
