use std::borrow::Cow;
use std::fmt;

use bumpalo::collections::{String as BumpString, Vec as BumpVec};
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use taipe_core::index::{
    Bump, DocId, DocRef, KeyRef, Kind, LinkRef, Parser, PathGives, Timestamp, Yielded,
};
use taipe_core::log::{Entry, Harness, Kept, Lsn};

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

/// Claude Code's session logs. Tells a transcript's line from a tool output
/// file and a subagent's metadata file by the stream path. Anchors on the
/// Anthropic Messages API message inside each record; of the record around
/// it, reads only the id, the ids of the session and of the subagent, and
/// the time. A subagent's records belong to the session
/// `<sessionId>/<agentId>`, state `sessionId` as their main session and
/// state the link to it.
pub struct ClaudeCode;

/// What an entry is, by its stream path, counted from the root's name.
#[derive(Clone, Copy)]
enum File<'b> {
    Transcript,
    ToolOutput { session: &'b str },
    Meta,
    Unknown,
}

impl<'b> File<'b> {
    #[expect(
        clippy::case_sensitive_file_extension_comparisons,
        reason = "compared case-sensitively, as root patterns match paths"
    )]
    fn of(path: &'b [u8]) -> Self {
        let Ok(path) = std::str::from_utf8(path) else {
            return Self::Unknown;
        };
        let mut parts = path.split('/');
        let components = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        );
        match components {
            (Some(_), Some(_), Some(session), Some("tool-results"), Some(name), None)
                if name.ends_with(".txt") =>
            {
                Self::ToolOutput { session }
            }
            (Some(_), Some(_), Some(_), Some("subagents"), Some(name), None)
                if name.ends_with(".meta.json") =>
            {
                Self::Meta
            }
            _ if path.ends_with(".jsonl") => Self::Transcript,
            _ => Self::Unknown,
        }
    }

    fn gives(self) -> Option<PathGives<'b>> {
        match self {
            Self::Transcript | Self::Unknown => Some(PathGives::NEITHER),
            Self::ToolOutput { session } => Some(PathGives {
                kind: Kind::ToolOutput,
                session: Some(session),
                call: None,
            }),
            Self::Meta => None,
        }
    }
}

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
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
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

impl<'b> Str<'b> {
    /// Returns the string for the batch's lifetime: borrowed from the line, or
    /// copied into `arena` if serde had to unescape it.
    fn keep(&self, arena: &'b Bump) -> &'b str {
        match &self.0 {
            Cow::Borrowed(text) => text,
            Cow::Owned(text) => arena.alloc_str(text),
        }
    }
}

impl std::ops::Deref for Str<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl Parser for ClaudeCode {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
        match &entry.kept {
            Kept::Whole(line) => match File::of(&entry.stream.path) {
                File::Transcript => {
                    let (docs, links) = (out.docs.len(), out.links.len());
                    if parse_line(entry, line, arena, out).is_err() {
                        out.docs.truncate(docs);
                        out.links.truncate(links);
                        out.docs.push(raw(entry, line, arena));
                    }
                }
                File::ToolOutput { session } => {
                    let doc = DocRef {
                        kind: Kind::ToolOutput,
                        session: Some(session),
                        ..raw(entry, line, arena)
                    };
                    out.docs
                        .extend(Some(doc).filter(|doc| !doc.text.is_empty()));
                }
                File::Meta => {}
                File::Unknown => out.docs.push(raw(entry, line, arena)),
            },
            Kept::Stub { prefix, suffix, .. } => {
                out.docs.extend(
                    self.path_gives(&entry.stream.path)
                        .map(|gives| DocRef::ends(entry, prefix, suffix, gives, arena)),
                );
            }
            Kept::Lost { .. } => {}
        }
    }

    fn path_gives<'b>(&self, path: &'b [u8]) -> Option<PathGives<'b>> {
        File::of(path).gives()
    }
}

/// The docs of one parsed record: what they share, and how each is made.
struct RecordDocs<'b> {
    arena: &'b Bump,
    lsn: Lsn,
    key: KeyRef<'b>,
    ts: Option<Timestamp>,
    harness: &'b Harness,
    session: Option<&'b str>,
    /// The main session the record states: its `sessionId`, if it is a
    /// subagent's.
    main: Option<&'b str>,
}

fn parse_line<'b>(
    entry: &'b Entry,
    line: &'b [u8],
    arena: &'b Bump,
    out: &mut Yielded<'b>,
) -> serde_json::Result<()> {
    let record: Record<'b> = serde_json::from_slice(line)?;
    let docs = RecordDocs::new(entry, &record, arena);
    if let (Some(child), Some(parent)) = (docs.session, docs.main) {
        out.links.push(LinkRef {
            lsn: entry.lsn,
            harness: &entry.harness,
            child,
            parent,
        });
    }
    let out = &mut out.docs;
    if let Some(message) = record.message {
        return docs.message(message, out);
    }
    match record.kind.as_deref() {
        Some("ai-title" | "summary" | "attachment") => docs.whole_record(line, out),
        Some("system") => {
            if let Some(content) = record.content {
                out.extend(docs.other(0, content)?);
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

impl<'b> RecordDocs<'b> {
    fn new(entry: &'b Entry, record: &Record<'b>, arena: &'b Bump) -> Self {
        let main = record.session.as_ref().map(|session| session.keep(arena));
        let session = match (main, &record.agent) {
            (Some(main), Some(agent)) => {
                let mut id = BumpString::new_in(arena);
                id.push_str(main);
                id.push('/');
                id.push_str(agent);
                Some(id.into_bump_str())
            }
            _ => main,
        };
        Self {
            arena,
            lsn: entry.lsn,
            key: record.uuid.as_ref().map_or(
                KeyRef::Line {
                    stream: &entry.stream,
                    digest: entry.digest,
                },
                |uuid| KeyRef::Record(uuid.keep(arena)),
            ),
            ts: Some(
                record
                    .timestamp
                    .as_deref()
                    .and_then(timestamp)
                    .unwrap_or(entry.stored),
            ),
            harness: &entry.harness,
            session,
            main: main.filter(|_| record.agent.is_some()),
        }
    }

    fn doc(&self, n: usize, kind: Kind, text: &'b str) -> Option<DocRef<'b>> {
        Some(DocRef {
            id: DocId {
                lsn: self.lsn,
                n: u32::try_from(n).ok()?,
            },
            key: self.key,
            ts: self.ts,
            harness: self.harness,
            session: self.session,
            main: self.main,
            kind,
            tool: None,
            call: None,
            text,
            truncated: false,
        })
    }

    /// Returns the doc unless it has no text.
    fn nonempty(&self, n: usize, kind: Kind, text: &'b str) -> Option<DocRef<'b>> {
        self.doc(n, kind, text).filter(|doc| !doc.text.is_empty())
    }

    /// Adds one `Other` doc of a record without a message: its strings
    /// outside the wrapper, or none if it carries a denied field.
    fn whole_record(&self, line: &[u8], out: &mut Vec<DocRef<'b>>) -> serde_json::Result<()> {
        let json = std::str::from_utf8(line).map_err(serde_json::Error::custom)?;
        let mut buffer = BumpString::new_in(self.arena);
        let mut text = Text::new(&mut buffer);
        text.walk(json, WRAPPER)?;
        if text.denied {
            return Ok(());
        }
        out.extend(self.nonempty(0, Kind::Other, buffer.into_bump_str()));
        Ok(())
    }

    /// Returns an `Other` doc of every string in `value`, for JSON whose shape
    /// the parser does not know, unless it has no text.
    fn other(&self, n: usize, value: &RawValue) -> serde_json::Result<Option<DocRef<'b>>> {
        let mut buffer = BumpString::new_in(self.arena);
        Text::new(&mut buffer).walk(value.get(), &[])?;
        Ok(self.nonempty(n, Kind::Other, buffer.into_bump_str()))
    }

    fn message(&self, raw: &'b RawValue, out: &mut Vec<DocRef<'b>>) -> serde_json::Result<()> {
        let Ok(message) = serde_json::from_str::<Message<'b>>(raw.get()) else {
            out.extend(self.other(0, raw)?);
            return Ok(());
        };
        let Some(content) = message.content else {
            return Ok(());
        };
        let text_kind = match message.role.as_deref() {
            Some("user") => Kind::Prompt,
            Some("assistant") => Kind::Response,
            _ => Kind::Other,
        };
        match content.get().trim_start().as_bytes().first() {
            Some(b'"') => {
                let text: Str<'b> = serde_json::from_str(content.get())?;
                out.extend(self.nonempty(0, text_kind, clean(text.0, self.arena)));
            }
            Some(b'[') => self.blocks(content, text_kind, out)?,
            _ => out.extend(self.other(0, content)?),
        }
        Ok(())
    }

    /// Adds a doc per content block, the blocks past [`MAX_DOCS`] joined into
    /// the last.
    fn blocks(
        &self,
        content: &'b RawValue,
        text_kind: Kind,
        out: &mut Vec<DocRef<'b>>,
    ) -> serde_json::Result<()> {
        let mut deserializer = serde_json::Deserializer::from_str(content.get());
        let blocks = deserializer.deserialize_seq(Blocks(self.arena))?;
        let mut overflow = BumpString::new_in(self.arena);
        let mut overflowed = false;
        {
            let mut joined = Text::new(&mut overflow);
            for (n, block) in blocks.into_iter().enumerate() {
                let Some(doc) = self.block(n, block, text_kind)? else {
                    continue;
                };
                if n.saturating_add(1) >= MAX_DOCS {
                    joined.push(doc.text);
                    overflowed = true;
                } else {
                    out.push(doc);
                }
            }
        }
        if overflowed {
            out.extend(self.doc(
                MAX_DOCS.saturating_sub(1),
                Kind::Other,
                overflow.into_bump_str(),
            ));
        }
        Ok(())
    }

    fn block(
        &self,
        n: usize,
        block: &'b RawValue,
        text_kind: Kind,
    ) -> serde_json::Result<Option<DocRef<'b>>> {
        let Ok(parsed) = serde_json::from_str::<Block<'b>>(block.get()) else {
            return self.other(n, block);
        };
        let mut buffer = BumpString::new_in(self.arena);
        let mut text = Text::new(&mut buffer);
        let walk = |value: Option<&RawValue>, text: &mut Text<'_, BumpString<'b>>| {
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
                    parsed.name.as_ref().map(|name| name.keep(self.arena)),
                    parsed.id.as_ref().map(|id| id.keep(self.arena)),
                )
            }
            Some("tool_result") => {
                walk(parsed.content, &mut text)?;
                (
                    Kind::ToolOutput,
                    None,
                    parsed.tool_use_id.as_ref().map(|id| id.keep(self.arena)),
                )
            }
            Some("image" | "document" | "redacted_thinking") => return Ok(None),
            _ => {
                text.walk(block.get(), &["type"])?;
                (Kind::Other, None, None)
            }
        };
        let text = buffer.into_bump_str();
        if text.is_empty() && kind != Kind::ToolCall {
            return Ok(None);
        }
        Ok(self
            .doc(n, kind, text)
            .map(|doc| DocRef { tool, call, ..doc }))
    }
}

/// Collects a JSON array's elements unparsed, into the arena.
struct Blocks<'b>(&'b Bump);

impl<'b> Visitor<'b> for Blocks<'b> {
    type Value = BumpVec<'b, &'b RawValue>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of content blocks")
    }

    fn visit_seq<A: SeqAccess<'b>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut blocks = BumpVec::new_in(self.0);
        while let Some(block) = seq.next_element::<&'b RawValue>()? {
            blocks.push(block);
        }
        Ok(blocks)
    }
}

fn timestamp(text: &str) -> Option<Timestamp> {
    text.parse::<jiff::Timestamp>()
        .ok()
        .map(|ts| Timestamp(ts.as_millisecond()))
}

/// Returns `text` without NUL bytes, borrowed if it has none and needs no
/// copy, otherwise written into `arena`.
fn clean<'b>(text: Cow<'b, str>, arena: &'b Bump) -> &'b str {
    match text {
        Cow::Borrowed(text) if !text.contains('\0') => text,
        text => {
            let mut buffer = BumpString::new_in(arena);
            Text::new(&mut buffer).push(&text);
            buffer.into_bump_str()
        }
    }
}

/// A line that does not parse, or an entry of a path the parser does not
/// know, indexed as its text so that malformed records cannot hide their
/// content.
fn raw<'b>(entry: &'b Entry, line: &'b [u8], arena: &'b Bump) -> DocRef<'b> {
    DocRef {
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
        text: DocRef::text_of(line, arena),
        truncated: false,
    }
}

#[cfg(test)]
mod tests;
