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

fn time(ts: Timestamp) -> String {
    jiff::Timestamp::from_millisecond(ts.0).map_or_else(
        |_| ts.0.to_string(),
        |at| at.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
    )
}

fn time_json(ts: Option<Timestamp>) -> Value {
    ts.map_or(Value::Null, |ts| Value::String(time(ts)))
}

/// Writes `text` indented by `indent`, each of its lines escaped.
fn block(out: &mut impl Write, indent: &str, text: &str) -> io::Result<()> {
    for line in escape(text, true).split('\n') {
        writeln!(out, "{indent}{line}")?;
    }
    Ok(())
}

/// What produced a hit or a doc, as its header line says it.
struct Source<'a> {
    kind: Kind,
    tool: Option<&'a str>,
    ts: Option<Timestamp>,
    session: Option<&'a Printed>,
    subagent: Option<&'a Printed>,
}

impl<'a> From<&'a Hit> for Source<'a> {
    fn from(hit: &'a Hit) -> Self {
        Self {
            kind: hit.kind,
            tool: hit.tool.as_deref(),
            ts: hit.ts,
            session: hit.session.as_ref(),
            subagent: hit.subagent.as_ref(),
        }
    }
}

impl<'a> From<&'a ShownDoc> for Source<'a> {
    fn from(doc: &'a ShownDoc) -> Self {
        Self {
            kind: doc.kind,
            tool: doc.tool.as_deref(),
            ts: doc.ts,
            session: doc.session.as_ref(),
            subagent: doc.subagent.as_ref(),
        }
    }
}

impl fmt::Display for Source<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind.name())?;
        if let Some(tool) = self.tool {
            write!(f, " {}", escape(tool, false))?;
        }
        if let Some(ts) = self.ts {
            write!(f, "  {}", time(ts))?;
        }
        if let Some(session) = self.session {
            write!(f, "  session {}", escape(&session.0, false))?;
        }
        if let Some(subagent) = self.subagent {
            write!(f, "  agent {}", escape(&subagent.0, false))?;
        }
        Ok(())
    }
}

/// Writes the sessions or entries an ambiguous prefix offers, each as its
/// handle or reference and what its doc is, then that doc's text, and says
/// if there are more.
pub fn candidates(out: &mut impl Write, candidates: &[Candidate], more: bool) -> io::Result<()> {
    for candidate in candidates {
        let source = Source {
            kind: candidate.kind,
            tool: candidate.tool.as_deref(),
            ts: candidate.ts,
            session: candidate.session.as_ref(),
            subagent: None,
        };
        let marker = if candidate.opens_cursor {
            "  (the cursor's session: keeps --cursor)"
        } else {
            ""
        };
        writeln!(
            out,
            "{}  {source}{marker}",
            escape(&candidate.handle.0, false)
        )?;
        let mut text = candidate.text.clone();
        if (text.len() as u64) < candidate.len {
            text.push('…');
        }
        block(out, "    ", &text)?;
    }
    if more {
        writeln!(out, "and more")?;
    }
    Ok(())
}

/// A page of a search, with the command that gives the next one.
pub struct Results<'a> {
    pub page: &'a Page,
    /// The cursor of the next page, if there is one.
    pub next: Option<String>,
    /// The command line that gives the next page.
    pub next_command: Option<String>,
}

impl Results<'_> {
    pub fn text(&self, out: &mut impl Write) -> io::Result<()> {
        for hit in &self.page.hits {
            hit_text(out, hit)?;
        }
        let count = self.page.hits.len();
        let noun = if count == 1 { "hit" } else { "hits" };
        writeln!(out, "-- {count} {noun}, index at {}", self.page.at.0)?;
        if let Some(command) = &self.next_command {
            writeln!(out, "-- next page: {command}")?;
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

fn hit_text(out: &mut impl Write, hit: &Hit) -> io::Result<()> {
    let mut header = format!("{}  {}", escape(&hit.reference.0, false), Source::from(hit));
    if let Some(score) = hit.score {
        let _ = write!(header, "  score {score:.2}");
    }
    let _ = write!(header, "  {} bytes  digest {}", hit.len, Text(hit.text));
    if hit.truncated {
        header.push_str("  stub");
    }
    writeln!(out, "{header}")?;
    let snippet = &hit.snippet;
    let mut marked = String::new();
    if snippet.start > 0 {
        marked.push('…');
    }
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
    if end(start, snippet.text.len()) < hit.len {
        marked.push('…');
    }
    block(out, "    ", &marked)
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
        let path = String::from_utf8_lossy(shown.stream.path.as_os_str().as_bytes());
        writeln!(
            out,
            "{}  generation {}  identity {}",
            escape(&path, false),
            shown.generation,
            hex::encode(shown.stream.identity.0)
        )?;
        let context = MAX_CONTEXT.to_string();
        if let (true, Some(first)) = (shown.more_before, shown.entries.first()) {
            let command = self.show(first, &["-B".to_owned(), context.clone()]);
            writeln!(out, "-- earlier: {command}")?;
        }
        for entry in &shown.entries {
            self.entry_text(out, entry)?;
        }
        if let (true, Some(last)) = (shown.more_after, shown.entries.last()) {
            let command = self.show(last, &["-A".to_owned(), context]);
            writeln!(out, "-- later: {command}")?;
        }
        Ok(())
    }

    fn entry_text(&self, out: &mut impl Write, entry: &ShownEntry) -> io::Result<()> {
        let marker = if entry.named { '>' } else { ' ' };
        let mut header = format!(
            "{marker} {}  seq {}  {}",
            escape(&entry.reference.0, false),
            entry.seq,
            escape(&entry.harness.0, false)
        );
        if entry.stub {
            header.push_str("  stub");
        }
        if entry.redacted {
            header.push_str("  redacted");
        }
        let left = (entry.doc_count as usize).saturating_sub(entry.docs.len());
        if left > 0 {
            let _ = write!(header, "  {left} more docs");
        }
        writeln!(out, "{header}")?;
        for doc in &entry.docs {
            doc_text(out, doc)?;
        }
        if let Some(more) = entry.more {
            let from = ["--from".to_owned(), Position(more).to_string()];
            writeln!(out, "    -- continues: {}", self.show(entry, &from))?;
        } else if !entry.named && is_cut(entry) {
            writeln!(out, "    -- cut short: {}", self.show(entry, &[]))?;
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

fn is_cut(entry: &ShownEntry) -> bool {
    entry.docs.len() < entry.doc_count as usize
        || entry
            .docs
            .iter()
            .any(|doc| doc.start > 0 || end(doc.start, doc.text.len()) < doc.len)
}

fn doc_text(out: &mut impl Write, doc: &ShownDoc) -> io::Result<()> {
    writeln!(out, "    [{}] {}", doc.n, Source::from(doc))?;
    let mut text = String::new();
    if doc.start > 0 {
        text.push('…');
    }
    text.push_str(&doc.text);
    let end = end(doc.start, doc.text.len());
    if end < doc.len {
        let _ = write!(text, "… ({} more bytes)", doc.len - end);
    }
    block(out, "        ", &text)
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

    fn rendered(write: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> String {
        let mut out = Vec::new();
        write(&mut out).unwrap();
        String::from_utf8(out).unwrap()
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
    fn a_hit_says_what_produced_it_and_marks_its_matches() {
        let page = Page {
            hits: vec![hit("the error\x1b[31m here\nnext")],
            at: Lsn(9),
            next: None,
        };
        let text = rendered(|out| {
            Results {
                page: &page,
                next: Some("TOKEN".to_owned()),
                next_command: Some("taipe search error --cursor TOKEN".to_owned()),
            }
            .text(out)
        });
        let lines: Vec<&str> = text.lines().collect();
        assert!(
            lines[0].starts_with(&format!(
                "{}  tool_output Bash  2025-11-09T12:00:00Z  session 0d54d8fc  score 0.50",
                reference(4)
            )),
            "{text}"
        );
        assert_eq!(lines[1], "    …the [[error]]\\u{1b}[31m here");
        assert_eq!(lines[2], "    next…");
        assert_eq!(lines[3], "-- 1 hit, index at 9");
        assert_eq!(lines[4], "-- next page: taipe search error --cursor TOKEN");
        assert_eq!(lines.len(), 5, "{text}");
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
                next: None,
                next_command: None,
            }
            .json(out)
        });
        let value: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["hits"][0]["ref"], reference(4));
        assert_eq!(value["hits"][0]["kind"], "tool_output");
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

    #[test]
    fn shown_entries_mark_the_named_one_and_say_how_to_read_on() {
        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "/logs/a\u{202e}.jsonl"),
            generation: 0,
            entries: vec![
                shown_entry(3, vec![doc(0, "before", 0, 6)], None),
                ShownEntry {
                    named: true,
                    ..shown_entry(
                        4,
                        vec![doc(0, "named", 0, 9000)],
                        Some(TextPosition { doc: 0, offset: 5 }),
                    )
                },
                shown_entry(5, vec![doc(0, "after", 0, 9000)], None),
            ],
            more_before: true,
            more_after: false,
        };
        let text = rendered(|out| {
            Entries {
                shown: &shown,
                invocation: &Invocation {
                    program: "taipe".to_owned(),
                    config: Some("/etc/taipe/q.toml".to_owned()),
                },
            }
            .text(out)
        });
        assert!(
            text.starts_with("/logs/a\\u{202e}.jsonl  generation 0"),
            "{text}"
        );
        assert!(text.contains(&format!(
            "-- earlier: taipe --config /etc/taipe/q.toml show {} -B 10",
            reference(3)
        )));
        assert!(text.contains(&format!("> {}  seq 4", reference(4))));
        assert!(text.contains(&format!("  {}  seq 3", reference(3))));
        assert!(text.contains("named… (8995 more bytes)"));
        assert!(text.contains(&format!(
            "-- continues: taipe --config /etc/taipe/q.toml show {} --from 0:5",
            reference(4)
        )));
        assert!(text.contains(&format!(
            "-- cut short: taipe --config /etc/taipe/q.toml show {}",
            reference(5)
        )));
        assert!(!text.contains("-- later"));
    }

    #[test]
    fn shown_entries_with_more_after_say_how_to_read_later() {
        let shown = Shown {
            stream: StreamId::new(IdentityId([1; 16]), "/logs/a.jsonl"),
            generation: 0,
            entries: vec![
                ShownEntry {
                    named: true,
                    ..shown_entry(4, vec![doc(0, "named", 0, 5)], None)
                },
                shown_entry(5, vec![doc(0, "after", 0, 5)], None),
            ],
            more_before: false,
            more_after: true,
        };
        let text = rendered(|out| {
            Entries {
                shown: &shown,
                invocation: &Invocation {
                    program: "taipe".to_owned(),
                    config: Some("/etc/taipe/q.toml".to_owned()),
                },
            }
            .text(out)
        });
        assert!(
            text.contains(&format!(
                "-- later: taipe --config /etc/taipe/q.toml show {} -A 10",
                reference(5)
            )),
            "{text}"
        );
        assert!(!text.contains("-- earlier"), "{text}");
    }

    #[test]
    fn a_subagents_hit_and_doc_print_both_handles() {
        let subagent = Some(Printed("e9adc223".to_owned()));
        let page = Page {
            hits: vec![Hit {
                subagent: subagent.clone(),
                ..hit("the error")
            }],
            at: Lsn(9),
            next: None,
        };
        let results = |json| {
            rendered(|out| {
                let results = Results {
                    page: &page,
                    next: None,
                    next_command: None,
                };
                if json {
                    results.json(out)
                } else {
                    results.text(out)
                }
            })
        };
        assert!(
            results(false)
                .lines()
                .next()
                .unwrap()
                .contains("session 0d54d8fc  agent e9adc223"),
            "{}",
            results(false)
        );
        let json: Value = serde_json::from_str(&results(true)).unwrap();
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
        let entries = |json| {
            rendered(|out| {
                let entries = Entries {
                    shown: &shown,
                    invocation: &Invocation {
                        program: "taipe".to_owned(),
                        config: None,
                    },
                };
                if json {
                    entries.json(out)
                } else {
                    entries.text(out)
                }
            })
        };
        assert!(
            entries(false).contains("session 0d54d8fc  agent e9adc223"),
            "{}",
            entries(false)
        );
        let json: Value = serde_json::from_str(&entries(true)).unwrap();
        let doc = &json["entries"][0]["docs"][0];
        assert_eq!(doc["session"], "0d54d8fc");
        assert_eq!(doc["agent"], "e9adc223");
    }
}
