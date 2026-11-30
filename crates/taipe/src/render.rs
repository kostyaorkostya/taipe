//! Pages and shown entries as an agent reads them: text by default, JSON on
//! request. Their text is untrusted, so text output escapes whatever could
//! steer a terminal or reorder what is shown.

use std::borrow::Cow;
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;

use serde_json::{Value, json};
use taipe_core::index::{Kind, Printed, Timestamp};
use taipe_core::search::{Candidate, Hit, MAX_CONTEXT, Page, Shown, ShownDoc, ShownEntry};

use crate::Invocation;
use crate::args::Listing;
use crate::token::{Position, Text};

/// Returns whether `c` is a control, other than tab and, in `lines`,
/// newline, or a character that reorders text.
pub fn is_hidden(c: char, lines: bool) -> bool {
    (c.is_control() && c != '\t' && !(lines && c == '\n'))
        || matches!(
            c,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Returns `text` with each character [`is_hidden`] finds written as
/// `\u{…}`.
pub fn escape(text: &str, lines: bool) -> Cow<'_, str> {
    if !text.contains(|c| is_hidden(c, lines)) {
        return Cow::Borrowed(text);
    }
    let mut escaped = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if is_hidden(c, lines) {
            let _ = write!(escaped, "\\u{{{:x}}}", u32::from(c));
        } else {
            escaped.push(c);
        }
    }
    Cow::Owned(escaped)
}

/// Returns `ts` in UTC as `format` says, or as its milliseconds if no date
/// holds it.
fn time(ts: Timestamp, format: &str) -> String {
    jiff::Timestamp::from_millisecond(ts.0)
        .map_or_else(|_| ts.0.to_string(), |at| at.strftime(format).to_string())
}

fn time_json(ts: Option<Timestamp>) -> Value {
    ts.map_or(Value::Null, |ts| {
        Value::String(time(ts, "%Y-%m-%dT%H:%M:%SZ"))
    })
}

/// Writes `text` indented by `indent`, each of its lines escaped.
fn block(out: &mut impl Write, indent: &str, text: &str) -> io::Result<()> {
    for line in escape(text, true).split('\n') {
        writeln!(out, "{indent}{line}")?;
    }
    Ok(())
}

/// Returns `text`, which shows bytes `start` to `stop` of a doc's text of
/// `len` bytes, with `…` where the doc's text goes on.
fn excerpt(text: &str, start: u64, stop: u64, len: u64) -> String {
    let mut excerpt = String::new();
    if start > 0 {
        excerpt.push('…');
    }
    excerpt.push_str(text);
    if stop < len {
        excerpt.push('…');
    }
    excerpt
}

/// What produced a doc, as its header line says it.
struct Header<'a> {
    kind: Kind,
    tool: Option<&'a str>,
    session: Option<&'a Printed>,
    ts: Option<Timestamp>,
    subagent: Option<&'a Printed>,
    cut: bool,
    redacted: bool,
}

impl Header<'_> {
    fn new(kind: Kind, ts: Option<Timestamp>) -> Self {
        Self {
            kind,
            tool: None,
            session: None,
            ts,
            subagent: None,
            cut: false,
            redacted: false,
        }
    }

    fn write(&self, out: &mut impl Write, text: &str) -> io::Result<()> {
        writeln!(out, "    {self}")?;
        block(out, "        ", text)
    }
}

impl<'a> From<&'a Hit> for Header<'a> {
    fn from(hit: &'a Hit) -> Self {
        Self {
            tool: hit.tool.as_deref(),
            session: hit.session.as_ref(),
            subagent: hit.subagent.as_ref(),
            cut: hit.truncated,
            ..Self::new(hit.kind, hit.ts)
        }
    }
}

impl<'a> From<&'a ShownDoc> for Header<'a> {
    fn from(doc: &'a ShownDoc) -> Self {
        Self {
            tool: doc.tool.as_deref(),
            session: doc.session.as_ref(),
            subagent: doc.subagent.as_ref(),
            ..Self::new(doc.kind, doc.ts)
        }
    }
}

impl fmt::Display for Header<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind.name())?;
        if let Some(tool) = self.tool {
            write!(f, " {}", escape(tool, false))?;
        }
        if let Some(session) = self.session {
            write!(f, " · {}", escape(&session.0, false))?;
        }
        if let Some(ts) = self.ts {
            write!(f, " · {}", time(ts, "%Y-%m-%d %H:%MZ"))?;
        }
        if let Some(subagent) = self.subagent {
            write!(f, " · agent {}", escape(&subagent.0, false))?;
        }
        if self.cut {
            f.write_str(" (cut)")?;
        }
        if self.redacted {
            f.write_str(" (redacted)")?;
        }
        Ok(())
    }
}

/// Writes a session or an entry an ambiguous prefix offers: `command`, the
/// agent's command with it in the prefix's place, then the header and the
/// text of its doc.
pub fn candidate(out: &mut impl Write, command: &str, offered: &Candidate) -> io::Result<()> {
    writeln!(out, "{command}")?;
    let header = Header {
        tool: offered.tool.as_deref(),
        session: offered.session.as_ref(),
        ..Header::new(offered.kind, offered.ts)
    };
    let text = &offered.text;
    header.write(out, &excerpt(text, 0, end(0, text.len()), offered.len))
}

/// A page of a search, with the command that gives the next one.
pub struct Results<'a> {
    pub page: &'a Page,
    /// The command the page answers.
    pub listing: &'a Listing,
    /// The cursor of the next page, if there is one.
    pub next: Option<String>,
    /// The command line that gives the next page.
    pub next_command: Option<String>,
}

impl Results<'_> {
    pub fn text(&self, out: &mut impl Write) -> io::Result<()> {
        for (n, hit) in self.page.hits.iter().enumerate() {
            let reference = escape(&hit.reference.0, false);
            let mut header = Header::from(hit);
            match self.listing {
                Listing::Search(_) => writeln!(out, "{}. {reference}", n + 1)?,
                Listing::Session(_) => {
                    header.session = None;
                    writeln!(out, "{reference}")?;
                }
                Listing::Sessions(_) => {
                    let named = hit.session.as_ref().unwrap_or(&hit.reference);
                    writeln!(out, "{}", escape(&named.0, false))?;
                    header = Header::new(hit.kind, hit.ts);
                }
            }
            header.write(out, &marked(hit))?;
        }
        if let Some(command) = &self.next_command {
            writeln!(out, "-- next: {command}")?;
        }
        Ok(())
    }

    pub fn json(&self, out: &mut impl Write) -> io::Result<()> {
        let value = json!({
            "hits": self.page.hits.iter().map(hit_json).collect::<Vec<_>>(),
            "at": self.page.at.0,
            "next_cursor": self.next,
            "next_command": self.next_command,
        });
        writeln!(out, "{value}")
    }
}

/// Returns `start + len`, the end of a part of a text, as far as it can.
fn end(start: u64, len: usize) -> u64 {
    start.saturating_add(u64::try_from(len).unwrap_or(u64::MAX))
}

/// Returns a hit's snippet with its matches marked, as an excerpt of its
/// doc's text.
fn marked(hit: &Hit) -> String {
    let snippet = &hit.snippet;
    let mut marked = String::new();
    let mut at = 0;
    for range in &snippet.matches {
        let (Some(before), Some(matched)) = (
            snippet.text.get(at..range.start),
            snippet.text.get(range.clone()),
        ) else {
            break;
        };
        let _ = write!(marked, "{before}[[{matched}]]");
        at = range.end;
    }
    marked.push_str(snippet.text.get(at..).unwrap_or_default());
    let start = u64::try_from(snippet.start).unwrap_or(u64::MAX);
    excerpt(&marked, start, end(start, snippet.text.len()), hit.len)
}

fn hit_json(hit: &Hit) -> Value {
    json!({
        "ref": hit.reference.0,
        "doc": hit.doc.n,
        "digest": Text(hit.text).to_string(),
        "len": hit.len,
        "stub": hit.truncated,
        "time": time_json(hit.ts),
        "session": hit.session.as_ref().map(|session| &session.0),
        "agent": hit.subagent.as_ref().map(|subagent| &subagent.0),
        "kind": hit.kind.name(),
        "tool": hit.tool,
        "call": hit.call,
        "score": hit.score,
        "snippet": {
            "text": hit.snippet.text,
            "start": hit.snippet.start,
            "matches": hit.snippet.matches.iter().map(|range| [range.start, range.end]).collect::<Vec<_>>(),
        },
    })
}

/// An entry and the entries around it, with the commands that show more.
pub struct Entries<'a> {
    pub shown: &'a Shown,
    pub invocation: &'a Invocation,
}

impl Entries<'_> {
    fn show(&self, entry: &ShownEntry, rest: &[String]) -> String {
        let mut words = vec!["show".to_owned(), entry.reference.0.clone()];
        words.extend_from_slice(rest);
        self.invocation.command(&words)
    }

    pub fn text(&self, out: &mut impl Write) -> io::Result<()> {
        let shown = self.shown;
        for entry in &shown.entries {
            self.entry_text(out, entry)?;
        }
        let context = MAX_CONTEXT.to_string();
        if let (true, Some(first)) = (shown.more_before, shown.entries.first()) {
            let command = self.show(first, &["-B".to_owned(), context.clone()]);
            writeln!(out, "-- earlier: {command}")?;
        }
        if let (true, Some(last)) = (shown.more_after, shown.entries.last()) {
            let command = self.show(last, &["-A".to_owned(), context]);
            writeln!(out, "-- later: {command}")?;
        }
        Ok(())
    }

    fn entry_text(&self, out: &mut impl Write, entry: &ShownEntry) -> io::Result<()> {
        let marker = if entry.named { '>' } else { ' ' };
        writeln!(out, "{marker} {}", escape(&entry.reference.0, false))?;
        for doc in &entry.docs {
            let header = Header {
                cut: entry.stub,
                redacted: entry.redacted,
                ..Header::from(doc)
            };
            let stop = end(doc.start, doc.text.len());
            header.write(out, &excerpt(&doc.text, doc.start, stop, doc.len))?;
        }
        if let Some(more) = entry.more {
            let from = ["--from".to_owned(), Position(more).to_string()];
            writeln!(out, "    -- continues: {}", self.show(entry, &from))?;
        }
        Ok(())
    }

    pub fn json(&self, out: &mut impl Write) -> io::Result<()> {
        let shown = self.shown;
        let value = json!({
            "path": String::from_utf8_lossy(shown.stream.path.as_os_str().as_bytes()),
            "identity": hex::encode(shown.stream.identity.0),
            "generation": shown.generation,
            "more_before": shown.more_before,
            "more_after": shown.more_after,
            "entries": shown.entries.iter().map(|entry| json!({
                "ref": entry.reference.0,
                "named": entry.named,
                "seq": entry.seq,
                "harness": entry.harness.0,
                "stub": entry.stub,
                "redacted": entry.redacted,
                "doc_count": entry.doc_count,
                "docs": entry.docs.iter().map(doc_json).collect::<Vec<_>>(),
                "more_from": entry.more.map(|more| Position(more).to_string()),
            })).collect::<Vec<_>>(),
        });
        writeln!(out, "{value}")
    }
}

fn doc_json(doc: &ShownDoc) -> Value {
    json!({
        "n": doc.n,
        "kind": doc.kind.name(),
        "digest": Text(doc.digest).to_string(),
        "time": time_json(doc.ts),
        "session": doc.session.as_ref().map(|session| &session.0),
        "agent": doc.subagent.as_ref().map(|subagent| &subagent.0),
        "tool": doc.tool,
        "call": doc.call,
        "text": doc.text,
        "start": doc.start,
        "len": doc.len,
    })
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use proptest::prelude::*;
    use taipe_core::index::{DocId, Kind};
    use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
    use taipe_core::search::{EntryRef, Snippet, TextPosition};

    use super::*;
    use crate::args::Command;

    fn entry(lsn: u64) -> EntryRef {
        EntryRef {
            lsn: Lsn(lsn),
            topic_chain: Digest::of(&lsn.to_le_bytes()),
        }
    }

    fn reference(lsn: u64) -> String {
        Printed::reference(&entry(lsn).topic_chain, []).0
    }

    fn hit(text: &str) -> Hit {
        Hit {
            doc: DocId { lsn: Lsn(4), n: 0 },
            entry: entry(4),
            reference: Printed(reference(4)),
            text: Digest::of(text.as_bytes()),
            len: 1000,
            truncated: false,
            ts: Some(Timestamp(1_762_689_600_000)),
            session: Some(Printed("0d54d8fc".to_owned())),
            subagent: None,
            kind: Kind::ToolOutput,
            tool: Some("Bash".to_owned()),
            call: None,
            score: Some(0.5),
            snippet: Snippet {
                text: text.to_owned(),
                start: 10,
                matches: vec![Range { start: 4, end: 9 }],
            },
        }
    }

    /// A hit whose snippet is its doc's whole text, with no time, session,
    /// tool or subagent.
    fn bare(lsn: u64, text: &str) -> Hit {
        Hit {
            entry: entry(lsn),
            reference: Printed(reference(lsn)),
            len: text.len() as u64,
            ts: None,
            session: None,
            kind: Kind::Prompt,
            tool: None,
            score: None,
            snippet: Snippet {
                text: text.to_owned(),
                start: 0,
                matches: Vec::new(),
            },
            ..hit(text)
        }
    }

    fn rendered(write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> String {
        let mut out = Vec::new();
        write(&mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    fn listing(args: &[&str]) -> Listing {
        match crate::args::parse("taipe", args).unwrap().command {
            Command::Search(search) => Listing::Search(search),
            Command::Session(session) => Listing::Session(session),
            Command::Sessions(sessions) => Listing::Sessions(sessions),
            Command::Show(_) => panic!("not a listing"),
        }
    }

    fn text(hits: Vec<Hit>, args: &[&str], next_command: Option<&str>) -> String {
        let page = Page {
            hits,
            at: Lsn(9),
            next: None,
        };
        rendered(|out| {
            Results {
                page: &page,
                listing: &listing(args),
                next: next_command.map(|_| "TOKEN".to_owned()),
                next_command: next_command.map(str::to_owned),
            }
            .text(out)
        })
    }

    #[test]
    fn a_time_no_date_holds_prints_as_its_milliseconds() {
        assert_eq!(
            time(Timestamp(i64::MAX), "%Y-%m-%d %H:%MZ"),
            i64::MAX.to_string()
        );
    }

    #[test]
    fn escapes_what_steers_a_terminal_or_reorders_text() {
        assert_eq!(escape("plain\ttext", false), "plain\ttext");
        assert_eq!(escape("a\x1b[2Jb", true), "a\\u{1b}[2Jb");
        assert_eq!(escape("a\rb\nc", true), "a\\u{d}b\nc");
        assert_eq!(escape("a\nb", false), "a\\u{a}b");
        assert_eq!(
            escape("\u{202e}evil\u{2066}", true),
            "\\u{202e}evil\\u{2066}"
        );
        assert_eq!(escape("\u{9b}31m", true), "\\u{9b}31m");
    }

    proptest! {
        #[test]
        fn escaped_text_holds_no_control_but_newline_and_tab(text in any::<String>()) {
            let escaped = escape(&text, true);
            prop_assert!(escaped.chars().all(|c| !c.is_control() || c == '\n' || c == '\t'));
            let reordering = ['\u{202e}', '\u{2066}', '\u{200f}'];
            prop_assert!(!escaped.contains(reordering), "{escaped:?}");
        }
    }

    #[test]
    fn search_numbers_its_hits_names_each_by_its_reference_and_says_what_made_it() {
        let text = text(
            vec![hit("the error\x1b[31m here\nnext"), bare(5, "whole")],
            &["search", "error"],
            Some("taipe search error --cursor TOKEN"),
        );
        assert_eq!(
            text,
            format!(
                "1. {}\n\
                 \x20   tool_output Bash · 0d54d8fc · 2025-11-09 12:00Z\n\
                 \x20       …the [[error]]\\u{{1b}}[31m here\n\
                 \x20       next…\n\
                 2. {}\n\
                 \x20   prompt\n\
                 \x20       whole\n\
                 -- next: taipe search error --cursor TOKEN\n",
                reference(4),
                reference(5)
            )
        );
    }

    #[test]
    fn a_page_without_hits_or_a_next_one_prints_nothing() {
        assert_eq!(text(Vec::new(), &["search", "error"], None), "");
    }

    #[test]
    fn a_stub_and_a_subagent_are_said_in_the_header() {
        let text = text(
            vec![Hit {
                truncated: true,
                subagent: Some(Printed("e9adc223".to_owned())),
                ..hit("the error")
            }],
            &["search", "error"],
            None,
        );
        assert_eq!(
            text.lines().nth(1),
            Some("    tool_output Bash · 0d54d8fc · 2025-11-09 12:00Z · agent e9adc223 (cut)"),
            "{text}"
        );
    }

    #[test]
    fn the_session_command_names_each_doc_by_its_reference_alone_and_no_session() {
        let text = text(
            vec![Hit {
                subagent: Some(Printed("e9adc223".to_owned())),
                ..hit("the error")
            }],
            &["session", "0d54"],
            None,
        );
        assert_eq!(
            text,
            format!(
                "{}\n\
                 \x20   tool_output Bash · 2025-11-09 12:00Z · agent e9adc223\n\
                 \x20       …the [[error]]…\n",
                reference(4)
            )
        );
    }

    #[test]
    fn sessions_names_each_by_its_handle_or_a_lone_doc_by_its_reference() {
        let text = text(
            vec![
                Hit {
                    subagent: Some(Printed("e9adc223".to_owned())),
                    truncated: true,
                    ..hit("the error")
                },
                bare(5, "alone"),
            ],
            &["sessions"],
            None,
        );
        assert_eq!(
            text,
            format!(
                "0d54d8fc\n\
                 \x20   tool_output · 2025-11-09 12:00Z\n\
                 \x20       …the [[error]]…\n\
                 {}\n\
                 \x20   prompt\n\
                 \x20       alone\n",
                reference(5)
            )
        );
    }

    #[test]
    fn json_hits_carry_tokens_the_cli_takes_back() {
        let page = Page {
            hits: vec![hit("the error")],
            at: Lsn(9),
            next: None,
        };
        let text = rendered(|out| {
            Results {
                page: &page,
                listing: &listing(&["search", "error"]),
                next: None,
                next_command: None,
            }
            .json(out)
        });
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["hits"][0]["ref"], reference(4));
        assert_eq!(value["hits"][0]["kind"], "tool_output");
        assert_eq!(value["hits"][0]["time"], "2025-11-09T12:00:00Z");
        assert_eq!(value["next_cursor"], Value::Null);
        assert_eq!(
            value["hits"][0]["digest"],
            Text(Digest::of(b"the error")).to_string()
        );
        assert_eq!(value["hits"][0]["snippet"]["matches"], json!([[4, 9]]));
    }

    fn doc(n: u32, text: &str, start: u64, len: u64) -> ShownDoc {
        ShownDoc {
            n,
            kind: Kind::Prompt,
            digest: Digest::of(text.as_bytes()),
            ts: None,
            session: None,
            subagent: None,
            tool: None,
            call: None,
            text: text.to_owned(),
            start,
            len,
        }
    }

    fn shown_entry(lsn: u64, docs: Vec<ShownDoc>, more: Option<TextPosition>) -> ShownEntry {
        ShownEntry {
            entry: entry(lsn),
            reference: Printed(reference(lsn)),
            named: false,
            seq: lsn,
            harness: Harness::from("claude-code"),
            stub: false,
            redacted: false,
            doc_count: u32::try_from(docs.len()).unwrap(),
            docs,
            more,
        }
    }

    fn shown_text(shown: &Shown) -> String {
        rendered(|out| {
            Entries {
                shown,
                invocation: &Invocation {
                    program: "taipe".to_owned(),
                    config: Some("/etc/taipe/q.toml".to_owned()),
                },
            }
            .text(out)
        })
    }

    #[test]
    fn show_names_each_entry_once_marks_the_named_one_and_says_how_to_read_on() {
        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "/logs/a\u{202e}.jsonl"),
            generation: 0,
            entries: vec![
                ShownEntry {
                    stub: true,
                    redacted: true,
                    ..shown_entry(
                        3,
                        vec![
                            ShownDoc {
                                ts: Some(Timestamp(1_762_689_600_000)),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ..doc(0, "before", 0, 6)
                            },
                            ShownDoc {
                                kind: Kind::ToolCall,
                                tool: Some("Bash".to_owned()),
                                ..doc(1, "ls", 0, 2)
                            },
                        ],
                        None,
                    )
                },
                ShownEntry {
                    named: true,
                    ..shown_entry(
                        4,
                        vec![doc(0, "named", 3, 9000)],
                        Some(TextPosition { doc: 0, offset: 8 }),
                    )
                },
                shown_entry(5, vec![doc(0, "after", 0, 5)], None),
            ],
            more_before: true,
            more_after: true,
        };
        assert_eq!(
            shown_text(&shown),
            format!(
                "  {r3}\n\
                 \x20   prompt · 0d54d8fc · 2025-11-09 12:00Z (cut) (redacted)\n\
                 \x20       before\n\
                 \x20   tool_call Bash (cut) (redacted)\n\
                 \x20       ls\n\
                 > {r4}\n\
                 \x20   prompt\n\
                 \x20       …named…\n\
                 \x20   -- continues: taipe --config /etc/taipe/q.toml show {r4} --from 0:8\n\
                 \x20 {r5}\n\
                 \x20   prompt\n\
                 \x20       after\n\
                 -- earlier: taipe --config /etc/taipe/q.toml show {r3} -B 10\n\
                 -- later: taipe --config /etc/taipe/q.toml show {r5} -A 10\n",
                r3 = reference(3),
                r4 = reference(4),
                r5 = reference(5),
            )
        );
    }

    #[test]
    fn every_handle_reference_and_tool_a_record_prints_is_escaped() {
        let hidden = |text: &str| Some(Printed(format!("{text}\x1b")));
        let hit = Hit {
            reference: Printed("zy\x1bx".to_owned()),
            tool: Some("Ba\x1bsh".to_owned()),
            session: hidden("0d"),
            subagent: hidden("e9"),
            ..bare(4, "x")
        };
        assert_eq!(
            text(vec![hit.clone()], &["search", "error"], None),
            "1. zy\\u{1b}x\n    prompt Ba\\u{1b}sh · 0d\\u{1b} · agent e9\\u{1b}\n        x\n"
        );
        assert_eq!(
            text(vec![hit.clone()], &["sessions"], None),
            "0d\\u{1b}\n    prompt\n        x\n"
        );
        let lone = Hit {
            session: None,
            ..hit
        };
        assert_eq!(
            text(vec![lone], &["sessions"], None),
            "zy\\u{1b}x\n    prompt\n        x\n"
        );
        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "a.jsonl"),
            generation: 0,
            entries: vec![ShownEntry {
                reference: Printed("zy\x1bx".to_owned()),
                named: true,
                ..shown_entry(
                    4,
                    vec![ShownDoc {
                        tool: Some("Ba\x1bsh".to_owned()),
                        session: hidden("0d"),
                        subagent: hidden("e9"),
                        ..doc(0, "x", 0, 1)
                    }],
                    None,
                )
            }],
            more_before: false,
            more_after: false,
        };
        assert_eq!(
            shown_text(&shown),
            "> zy\\u{1b}x\n    prompt Ba\\u{1b}sh · 0d\\u{1b} · agent e9\\u{1b}\n        x\n"
        );
    }

    #[test]
    fn show_says_nothing_earlier_or_later_when_there_is_none() {
        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "/logs/a.jsonl"),
            generation: 0,
            entries: vec![ShownEntry {
                named: true,
                ..shown_entry(4, vec![doc(0, "named", 0, 5)], None)
            }],
            more_before: false,
            more_after: false,
        };
        assert_eq!(
            shown_text(&shown),
            format!("> {}\n    prompt\n        named\n", reference(4))
        );
    }

    #[test]
    fn a_subagents_hit_and_doc_carry_both_handles_in_json() {
        let subagent = Some(Printed("e9adc223".to_owned()));
        let page = Page {
            hits: vec![Hit {
                subagent: subagent.clone(),
                ..hit("the error")
            }],
            at: Lsn(9),
            next: None,
        };
        let json: Value = serde_json::from_str(&rendered(|out| {
            Results {
                page: &page,
                listing: &listing(&["search", "error"]),
                next: None,
                next_command: None,
            }
            .json(out)
        }))
        .unwrap();
        assert_eq!(json["hits"][0]["session"], "0d54d8fc");
        assert_eq!(json["hits"][0]["agent"], "e9adc223");

        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "a.jsonl"),
            generation: 0,
            entries: vec![shown_entry(
                4,
                vec![ShownDoc {
                    session: Some(Printed("0d54d8fc".to_owned())),
                    subagent,
                    ..doc(0, "done", 0, 4)
                }],
                None,
            )],
            more_before: false,
            more_after: false,
        };
        let json: Value = serde_json::from_str(&rendered(|out| {
            Entries {
                shown: &shown,
                invocation: &Invocation {
                    program: "taipe".to_owned(),
                    config: None,
                },
            }
            .json(out)
        }))
        .unwrap();
        let doc = &json["entries"][0]["docs"][0];
        assert_eq!(doc["session"], "0d54d8fc");
        assert_eq!(doc["agent"], "e9adc223");
    }
}
