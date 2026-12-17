use std::borrow::Cow;
use std::fmt;

use bumpalo::collections::{String as BumpString, Vec as BumpVec};
use serde::de::{DeserializeSeed, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use taipe_core::index::{
    Bump, DocId, DocRef, KeyRef, Kind, LinkRef, Parser, PathGives, Timestamp, Yielded,
};
use taipe_core::log::{Entry, Kept};

use crate::walk::Text;

/// Docs one record may yield; tool calls past the last one join it.
const MAX_DOCS: usize = 256;

/// The number of the doc of a record's first tool call.
const FIRST_CALL: usize = 2;

/// Antigravity CLI's session logs. Tells a transcript's record from a tool
/// output file and a subagent's metadata file by the stream path, whose
/// conversation directory is the session of every doc. Its records embed no
/// API object, so it reads the keys of the harness's own rows that give the
/// kind, the text and the call, and names a tool's call by its position in
/// the conversation.
pub struct AntigravityCli;

/// What an entry is, by its stream path, counted from the root's name.
#[derive(Clone, Copy)]
enum File<'b> {
    Transcript { session: &'b str },
    ToolOutput { session: &'b str, step: &'b str },
    Meta { session: &'b str },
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
            parts.next(),
        );
        match components {
            (
                Some(_),
                Some(session),
                Some(".system_generated"),
                Some("logs"),
                Some("transcript_full.jsonl"),
                None,
                None,
            ) => Self::Transcript { session },
            (
                Some(_),
                Some(session),
                Some(".system_generated"),
                Some("steps"),
                Some(step),
                Some("output.txt"),
                None,
            ) => Self::ToolOutput { session, step },
            (
                Some(_),
                Some(session),
                Some(".system_generated"),
                Some("subagents"),
                Some(name),
                None,
                None,
            ) if name.ends_with(".json") => Self::Meta { session },
            _ => Self::Unknown,
        }
    }

    fn gives(self) -> PathGives<'b> {
        match self {
            Self::Transcript { session } | Self::Meta { session } => PathGives {
                kind: Kind::Other,
                session: Some(session),
                call: None,
            },
            Self::ToolOutput { session, step } => PathGives {
                kind: Kind::ToolOutput,
                session: Some(session),
                call: Some(step),
            },
            Self::Unknown => PathGives::NEITHER,
        }
    }
}

#[derive(Deserialize)]
struct Record<'a> {
    step_index: u64,
    #[serde(borrow, default)]
    source: Option<&'a RawValue>,
    #[serde(rename = "type", borrow, default)]
    kind: Option<&'a RawValue>,
    #[serde(borrow, default)]
    created_at: Option<&'a RawValue>,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
    #[serde(borrow, default)]
    thinking: Option<&'a RawValue>,
    #[serde(borrow, default)]
    tool_calls: Option<&'a RawValue>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Call<'a> {
    #[serde(borrow, default)]
    name: Option<Str<'a>>,
    #[serde(borrow, default)]
    args: Option<&'a RawValue>,
}

/// A string borrowed from the line unless it had escapes, as in the Claude
/// Code parser.
#[derive(Deserialize)]
#[serde(transparent)]
struct Str<'a>(#[serde(borrow)] Cow<'a, str>);

impl<'b> Str<'b> {
    fn keep(&self, arena: &'b Bump) -> &'b str {
        match &self.0 {
            Cow::Borrowed(text) => text,
            Cow::Owned(text) => arena.alloc_str(text),
        }
    }

    /// Returns `value` if it is a JSON string.
    fn of(value: Option<&'b RawValue>) -> Option<Self> {
        value.and_then(|value| serde_json::from_str(value.get()).ok())
    }
}

/// Whether `json` is an object, so that a struct read from it cannot be read
/// from an array, which serde's derived structs also accept.
fn is_object(json: &[u8]) -> bool {
    json.trim_ascii_start().first() == Some(&b'{')
}

impl Parser for AntigravityCli {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
        match &entry.kept {
            Kept::Whole(line) => match File::of(&entry.stream.path) {
                File::Transcript { session } => {
                    let docs = RecordDocs::new(entry, session, arena);
                    let start = out.docs.len();
                    if docs.record(line, &mut out.docs).is_err() {
                        out.docs.truncate(start);
                        out.docs.push(docs.raw(line));
                    }
                }
                File::ToolOutput { session, step } => {
                    let doc = DocRef {
                        kind: Kind::ToolOutput,
                        call: Some(step),
                        ..RecordDocs::new(entry, session, arena).raw(line)
                    };
                    out.docs
                        .extend(Some(doc).filter(|doc| !doc.text.is_empty()));
                }
                File::Meta { session } => meta(entry, line, session, arena, out),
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
        Some(File::of(path).gives())
    }
}

/// Adds the link a subagent's metadata file states, or else the doc of its
/// text.
fn meta<'b>(
    entry: &'b Entry,
    line: &'b [u8],
    session: &'b str,
    arena: &'b Bump,
    out: &mut Yielded<'b>,
) {
    let docs = RecordDocs::new(entry, session, arena);
    let child = std::str::from_utf8(line)
        .map_err(serde_json::Error::custom)
        .and_then(|json| {
            let mut deserializer = serde_json::Deserializer::from_str(json);
            let child = ChildSeed(arena).deserialize(&mut deserializer)?;
            deserializer.end().map(|()| child)
        });
    match child {
        Ok(Some(child)) => out.links.push(LinkRef {
            lsn: entry.lsn,
            harness: &entry.harness,
            child,
            parent: session,
        }),
        Ok(None) => match docs.whole(line) {
            Ok(doc) => out.docs.extend(doc),
            Err(_) => out.docs.push(docs.raw(line)),
        },
        Err(_) => out.docs.push(docs.raw(line)),
    }
}

/// Reads a metadata file: the string `conversationId` of a JSON object, or
/// `None` for any other JSON value. A second `conversationId` is an error.
struct ChildSeed<'b>(&'b Bump);

impl<'de, 'b> DeserializeSeed<'de> for ChildSeed<'b> {
    type Value = Option<&'b str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, 'b> Visitor<'de> for ChildSeed<'b> {
    type Value = Option<&'b str>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a subagent's metadata")
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut child = None;
        let mut seen = false;
        while let Some(key) = map.next_key::<Cow<'_, str>>()? {
            if key == "conversationId" {
                if seen {
                    return Err(A::Error::duplicate_field("conversationId"));
                }
                seen = true;
                child = map.next_value_seed(StringSeed(self.0))?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(child)
    }
}

/// Reads a value as a string, kept in the arena, or as `None` if it is not
/// one.
struct StringSeed<'b>(&'b Bump);

impl<'de, 'b> DeserializeSeed<'de> for StringSeed<'b> {
    type Value = Option<&'b str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, 'b> Visitor<'de> for StringSeed<'b> {
    type Value = Option<&'b str>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(Some(self.0.alloc_str(value)))
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

/// The docs of one entry: what they share, and how each is made.
#[derive(Clone, Copy)]
struct RecordDocs<'b> {
    entry: &'b Entry,
    arena: &'b Bump,
    session: &'b str,
    ts: Timestamp,
}

impl<'b> RecordDocs<'b> {
    fn new(entry: &'b Entry, session: &'b str, arena: &'b Bump) -> Self {
        Self {
            entry,
            arena,
            session,
            ts: entry.stored,
        }
    }

    fn doc(&self, n: usize, kind: Kind, text: &'b str) -> Option<DocRef<'b>> {
        Some(DocRef {
            id: DocId {
                lsn: self.entry.lsn,
                n: u32::try_from(n).ok()?,
            },
            key: KeyRef::Line {
                stream: &self.entry.stream,
                digest: self.entry.digest,
            },
            ts: Some(self.ts),
            harness: &self.entry.harness,
            session: Some(self.session),
            main: None,
            kind,
            tool: None,
            call: None,
            text,
            truncated: false,
        })
    }

    /// Returns the doc of `n` unless it has no text.
    fn nonempty(&self, n: usize, kind: Kind, text: &'b str) -> Option<DocRef<'b>> {
        self.doc(n, kind, text).filter(|doc| !doc.text.is_empty())
    }

    /// The `Other` doc of `line` as raw text, of the session, dated by the
    /// stored time.
    fn raw(&self, line: &'b [u8]) -> DocRef<'b> {
        DocRef {
            session: Some(self.session),
            ..raw(self.entry, line, self.arena)
        }
    }

    /// The `Other` doc of the strings of the JSON `line`, unless it has
    /// none or carries a denied key.
    fn whole(&self, line: &'b [u8]) -> serde_json::Result<Option<DocRef<'b>>> {
        let json = std::str::from_utf8(line).map_err(serde_json::Error::custom)?;
        let mut buffer = BumpString::new_in(self.arena);
        let mut text = Text::new(&mut buffer);
        text.walk(json, &[])?;
        if text.denied {
            return Ok(None);
        }
        Ok(self.nonempty(0, Kind::Other, buffer.into_bump_str()))
    }

    /// Returns the strings of `values`, in order.
    fn strings(&self, values: &[Option<&RawValue>]) -> serde_json::Result<&'b str> {
        let mut buffer = BumpString::new_in(self.arena);
        let mut text = Text::new(&mut buffer);
        for value in values.iter().flatten() {
            text.walk(value.get(), &[])?;
        }
        Ok(buffer.into_bump_str())
    }

    fn decimal(&self, number: u64) -> &'b str {
        bumpalo::format!(in self.arena, "{}", number).into_bump_str()
    }

    /// Adds the docs of the transcript record `line`, or fails if it does
    /// not parse.
    fn record(self, line: &'b [u8], out: &mut Vec<DocRef<'b>>) -> serde_json::Result<()> {
        if !is_object(line) {
            return Err(serde_json::Error::custom("not an object"));
        }
        let json = std::str::from_utf8(line).map_err(serde_json::Error::custom)?;
        let record: Record<'b> = serde_json::from_str(json)?;
        let docs = Self {
            ts: Str::of(record.created_at)
                .and_then(|at| timestamp(&at.0))
                .unwrap_or(self.ts),
            ..self
        };
        docs.listed(&record, line, out)
    }

    fn listed(
        &self,
        record: &Record<'b>,
        line: &'b [u8],
        out: &mut Vec<DocRef<'b>>,
    ) -> serde_json::Result<()> {
        let source = Str::of(record.source);
        let kind = Str::of(record.kind);
        match (source.as_ref().map(|s| &*s.0), kind.as_ref().map(|k| &*k.0)) {
            (Some("USER_EXPLICIT"), Some("USER_INPUT"))
            | (Some("SYSTEM"), Some("SYSTEM_MESSAGE")) => {
                out.extend(self.nonempty(0, Kind::Prompt, self.strings(&[record.content])?));
            }
            (Some("MODEL"), Some("PLANNER_RESPONSE")) => {
                out.extend(self.nonempty(0, Kind::Thinking, self.strings(&[record.thinking])?));
                out.extend(self.nonempty(1, Kind::Response, self.strings(&[record.content])?));
                if let Some(calls) = record.tool_calls {
                    self.calls(record.step_index, calls, out)?;
                }
            }
            (Some("MODEL"), Some("GENERIC")) => {
                let text = self.strings(&[record.content, record.error])?;
                out.extend(self.nonempty(0, Kind::ToolOutput, text).map(|doc| DocRef {
                    call: Some(self.decimal(record.step_index)),
                    ..doc
                }));
            }
            _ => out.extend(self.whole(line)?),
        }
        Ok(())
    }

    /// Adds a `ToolCall` per item of `calls`, those past [`MAX_DOCS`] joined
    /// into the last doc.
    fn calls(
        &self,
        step: u64,
        calls: &'b RawValue,
        out: &mut Vec<DocRef<'b>>,
    ) -> serde_json::Result<()> {
        if !calls.get().trim_start().starts_with('[') {
            out.extend(self.nonempty(FIRST_CALL, Kind::Other, self.strings(&[Some(calls)])?));
            return Ok(());
        }
        let mut deserializer = serde_json::Deserializer::from_str(calls.get());
        let items = deserializer.deserialize_seq(Items(self.arena))?;
        let mut overflow = BumpString::new_in(self.arena);
        let mut overflowed = false;
        {
            let mut joined = Text::new(&mut overflow);
            for (index, item) in items.into_iter().enumerate() {
                let n = FIRST_CALL.saturating_add(index);
                let Some(doc) = self.call(n, step, index, item)? else {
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

    fn call(
        &self,
        n: usize,
        step: u64,
        index: usize,
        item: &'b RawValue,
    ) -> serde_json::Result<Option<DocRef<'b>>> {
        let parsed = is_object(item.get().as_bytes())
            .then(|| serde_json::from_str::<Call<'b>>(item.get()).ok())
            .flatten();
        let Some(parsed) = parsed else {
            return Ok(self.nonempty(n, Kind::Other, self.strings(&[Some(item)])?));
        };
        let mut buffer = BumpString::new_in(self.arena);
        let mut text = Text::new(&mut buffer);
        if let Some(name) = &parsed.name {
            text.push(&name.0);
        }
        if let Some(args) = parsed.args {
            text.walk(args.get(), &[])?;
        }
        let call = u64::try_from(index)
            .ok()
            .and_then(|index| step.checked_add(1)?.checked_add(index))
            .map(|call| self.decimal(call));
        Ok(self
            .doc(n, Kind::ToolCall, buffer.into_bump_str())
            .map(|doc| DocRef {
                tool: parsed.name.as_ref().map(|name| name.keep(self.arena)),
                call,
                ..doc
            }))
    }
}

/// Collects a JSON array's elements unparsed, into the arena.
struct Items<'b>(&'b Bump);

impl<'b> Visitor<'b> for Items<'b> {
    type Value = BumpVec<'b, &'b RawValue>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of tool calls")
    }

    fn visit_seq<A: SeqAccess<'b>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = BumpVec::new_in(self.0);
        while let Some(item) = seq.next_element::<&'b RawValue>()? {
            items.push(item);
        }
        Ok(items)
    }
}

/// An entry's line as one `Other` doc of its raw text, with no session,
/// dated by the stored time.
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

fn timestamp(text: &str) -> Option<Timestamp> {
    text.parse::<jiff::Timestamp>()
        .ok()
        .map(|ts| Timestamp(ts.as_millisecond()))
}

#[cfg(test)]
mod sample;
#[cfg(test)]
mod tests;
