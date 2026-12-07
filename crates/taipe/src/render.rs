//! Pages, shown entries and listed topics as an agent reads them: text by
//! default, JSON on request. Their text is untrusted, so text output escapes whatever could
//! steer a terminal or reorder what is shown.

use std::borrow::Cow;
use std::fmt::{self, Write as _};
use std::io::{self, Write};

use serde_json::{Map, Value};
use taipe_core::index::{Kind, Printed, Timestamp};
use taipe_core::registry::{Capabilities, TopicPage};
use taipe_core::search::{Candidate, Hit, Input, MAX_CONTEXT, Page, Shown, ShownDoc, ShownEntry};

use crate::Invocation;
use crate::args::Listing;
use crate::token::Position;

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

/// Returns `ts` as RFC 3339 in UTC to the millisecond.
fn rfc3339(ts: Timestamp) -> String {
    time(ts, "%Y-%m-%dT%H:%M:%S%.3fZ")
}

/// A JSON object of the keys that have a value, false being none.
#[derive(Default)]
pub struct Object(Map<String, Value>);

impl Object {
    #[must_use]
    pub fn with<V: Into<Value>>(mut self, key: &str, value: Option<V>) -> Self {
        if let Some(value) = value {
            self.0.insert(key.to_owned(), value.into());
        }
        self
    }

    #[must_use]
    pub fn flag(self, key: &str, set: bool) -> Self {
        self.with(key, set.then_some(true))
    }

    #[must_use]
    fn printed(self, key: &str, printed: Option<&Printed>) -> Self {
        self.with(key, printed.map(|printed| printed.0.as_str()))
    }

    /// Writes the object as one line.
    pub fn write(self, out: &mut impl Write) -> io::Result<()> {
        writeln!(out, "{}", Value::Object(self.0))
    }
}

impl From<Object> for Value {
    fn from(object: Object) -> Self {
        Self::Object(object.0)
    }
}

/// Writes `text` indented by `indent`, each of its lines escaped.
fn block(out: &mut impl Write, indent: &str, text: &str) -> io::Result<()> {
    for line in escape(text, true).split('\n') {
        writeln!(out, "{indent}{line}")?;
    }
    Ok(())
}

/// Bytes `start` to `stop` of a doc's text of `len` bytes.
struct Part {
    start: u64,
    stop: u64,
    len: u64,
}

impl Part {
    /// Returns the part of a doc's text of `len` bytes that `shown` is, from
    /// byte `start`.
    fn new(start: u64, shown: &str, len: u64) -> Self {
        let stop = start.saturating_add(u64::try_from(shown.len()).unwrap_or(u64::MAX));
        Self { start, stop, len }
    }

    /// Returns whether the part leaves out some of the doc's text before
    /// it, and some after it.
    fn left_out(&self) -> (bool, bool) {
        (self.start > 0, self.stop < self.len)
    }

    /// Returns whether the part is less than all of the doc's text.
    fn is_excerpt(&self) -> bool {
        let (before, after) = self.left_out();
        before || after
    }

    /// Returns `text`, which shows the part, with `…` where the doc's text
    /// goes on.
    fn excerpt(&self, text: &str) -> String {
        let (before, after) = self.left_out();
        let mut excerpt = String::new();
        if before {
            excerpt.push('…');
        }
        excerpt.push_str(text);
        if after {
            excerpt.push('…');
        }
        excerpt
    }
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
            cut: doc.truncated,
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
    header.write(out, &Part::new(0, text, offered.len).excerpt(text))
}

/// Returns a session or an entry an ambiguous prefix offers as JSON, with
/// `command`: a session as a `sessions` record, an entry as a hit.
pub fn candidate_json(command: &str, offered: &Candidate, input: Input) -> Value {
    let text = &offered.text;
    let head = if input == Input::Entry {
        Object::default()
            .with("ref", Some(offered.handle.0.as_str()))
            .with("kind", Some(offered.kind.name()))
            .with("tool", offered.tool.as_deref())
            .printed("session", offered.session.as_ref())
    } else {
        Object::default()
            .with("session", Some(offered.handle.0.as_str()))
            .with("kind", Some(offered.kind.name()))
    };
    head.with("time", offered.ts.map(rfc3339))
        .with("text", Some(text.as_str()))
        .flag("excerpt", Part::new(0, text, offered.len).is_excerpt())
        .with("command", Some(command))
        .into()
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
            header.write(out, &Self::marked(hit))?;
        }
        if let Some(command) = &self.next_command {
            writeln!(out, "-- next: {command}")?;
        }
        Ok(())
    }

    pub fn json(&self, out: &mut impl Write) -> io::Result<()> {
        for hit in &self.page.hits {
            let record = match self.listing {
                Listing::Search(_) | Listing::Session(_) => Self::hit_json(hit),
                Listing::Sessions(_) => Self::session_json(hit),
            };
            record.write(out)?;
        }
        if let Some(command) = &self.next_command {
            Object::default()
                .with("next", Some(command.as_str()))
                .with("cursor", self.next.as_deref())
                .write(out)?;
        }
        Ok(())
    }

    /// Returns the part of its doc's text a hit's snippet shows.
    fn part(hit: &Hit) -> Part {
        let start = u64::try_from(hit.snippet.start).unwrap_or(u64::MAX);
        Part::new(start, &hit.snippet.text, hit.len)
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
        Self::part(hit).excerpt(&marked)
    }

    fn hit_json(hit: &Hit) -> Object {
        Object::default()
            .with("ref", Some(hit.reference.0.as_str()))
            .with("kind", Some(hit.kind.name()))
            .with("tool", hit.tool.as_deref())
            .printed("agent", hit.subagent.as_ref())
            .printed("session", hit.session.as_ref())
            .with("time", hit.ts.map(rfc3339))
            .with("text", Some(hit.snippet.text.as_str()))
            .flag("excerpt", Self::part(hit).is_excerpt())
            .flag("cut", hit.truncated)
    }

    /// Returns a `sessions` record: a session by its newest doc, or a doc
    /// without a session by its reference.
    fn session_json(hit: &Hit) -> Object {
        let named = match &hit.session {
            Some(session) => Object::default().with("session", Some(session.0.as_str())),
            None => Object::default().with("ref", Some(hit.reference.0.as_str())),
        };
        named
            .with("kind", Some(hit.kind.name()))
            .with("time", hit.ts.map(rfc3339))
            .with("text", Some(hit.snippet.text.as_str()))
            .flag("excerpt", Self::part(hit).is_excerpt())
    }
}

/// An entry and the entries around it, with the commands that show more.
pub struct Entries<'a> {
    pub shown: &'a Shown,
    pub invocation: &'a Invocation,
}

impl Entries<'_> {
    /// Returns the command that shows `entry` with `rest`, and `--json` if
    /// `json`.
    fn show(&self, entry: &ShownEntry, rest: &[String], json: bool) -> String {
        let mut words = vec!["show".to_owned(), entry.reference.0.clone()];
        words.extend_from_slice(rest);
        self.invocation.command_as(&words, json)
    }

    /// Returns the commands that show more before the first entry and after
    /// the last, each if the generation may hold more that way.
    fn around(&self, json: bool) -> (Option<String>, Option<String>) {
        let shown = self.shown;
        let context = MAX_CONTEXT.to_string();
        let earlier = shown
            .entries
            .first()
            .filter(|_| shown.more_before)
            .map(|first| self.show(first, &["-B".to_owned(), context.clone()], json));
        let later = shown
            .entries
            .last()
            .filter(|_| shown.more_after)
            .map(|last| self.show(last, &["-A".to_owned(), context], json));
        (earlier, later)
    }

    /// Returns the command that shows `entry` from where its text was cut,
    /// if it was.
    fn continues(&self, entry: &ShownEntry, json: bool) -> Option<String> {
        entry.more.map(|more| {
            let from = ["--from".to_owned(), Position(more).to_string()];
            self.show(entry, &from, json)
        })
    }

    pub fn text(&self, out: &mut impl Write) -> io::Result<()> {
        let shown = self.shown;
        for entry in &shown.entries {
            self.entry_text(out, entry)?;
        }
        let (earlier, later) = self.around(false);
        if let Some(command) = earlier {
            writeln!(out, "-- earlier: {command}")?;
        }
        if let Some(command) = later {
            writeln!(out, "-- later: {command}")?;
        }
        Ok(())
    }

    fn entry_text(&self, out: &mut impl Write, entry: &ShownEntry) -> io::Result<()> {
        let marker = if entry.named { '>' } else { ' ' };
        writeln!(out, "{marker} {}", escape(&entry.reference.0, false))?;
        for doc in &entry.docs {
            let header = Header {
                redacted: entry.redacted,
                ..Header::from(doc)
            };
            let part = Part::new(doc.start, &doc.text, doc.len);
            header.write(out, &part.excerpt(&doc.text))?;
        }
        if let Some(command) = self.continues(entry, false) {
            writeln!(out, "    -- continues: {command}")?;
        }
        Ok(())
    }

    /// Writes a record per doc, the last doc of an entry cut short with
    /// `continues`, then the commands that show more, if any.
    pub fn json(&self, out: &mut impl Write) -> io::Result<()> {
        for entry in &self.shown.entries {
            let (last, rest) = entry
                .docs
                .split_last()
                .expect("show shows only entries with docs");
            let docs = rest.iter().map(|doc| (doc, None));
            for (doc, continues) in docs.chain([(last, self.continues(entry, true))]) {
                let part = Part::new(doc.start, &doc.text, doc.len);
                Object::default()
                    .with("ref", Some(entry.reference.0.as_str()))
                    .with("kind", Some(doc.kind.name()))
                    .with("tool", doc.tool.as_deref())
                    .printed("agent", doc.subagent.as_ref())
                    .printed("session", doc.session.as_ref())
                    .with("time", doc.ts.map(rfc3339))
                    .with("text", Some(doc.text.as_str()))
                    .flag("excerpt", part.is_excerpt())
                    .flag("cut", doc.truncated)
                    .flag("named", entry.named)
                    .flag("redacted", entry.redacted)
                    .with("continues", continues)
                    .write(out)?;
            }
        }
        match self.around(true) {
            (None, None) => Ok(()),
            (earlier, later) => Object::default()
                .with("earlier", earlier)
                .with("later", later)
                .write(out),
        }
    }
}

/// A page of the topics the identity may use, with the command that gives
/// the next one.
pub struct Listed<'a> {
    pub page: &'a TopicPage,
    /// The command line that gives the next page.
    pub next_command: Option<String>,
}

impl Listed<'_> {
    pub fn text(&self, out: &mut impl Write) -> io::Result<()> {
        for topic in &self.page.topics {
            writeln!(
                out,
                "{} {} {}",
                hex::encode(topic.id.0),
                Self::capabilities(topic.capabilities),
                Self::name(&topic.name)
            )?;
        }
        if let Some(command) = &self.next_command {
            writeln!(out, "-- next: {command}")?;
        }
        Ok(())
    }

    pub fn json(&self, out: &mut impl Write) -> io::Result<()> {
        for topic in &self.page.topics {
            Object::default()
                .with("topic", Some(hex::encode(topic.id.0)))
                .with("name", Some(topic.name.as_str()))
                .flag("read", topic.capabilities.read)
                .flag("search", topic.capabilities.search)
                .write(out)?;
        }
        if let (Some(command), Some(last)) = (&self.next_command, self.page.topics.last()) {
            Object::default()
                .with("next", Some(command.as_str()))
                .with("after", Some(hex::encode(last.id.0)))
                .write(out)?;
        }
        Ok(())
    }

    /// Returns `capabilities` comma-separated, as the admin CLI takes them.
    fn capabilities(capabilities: Capabilities) -> String {
        let names = [("read", capabilities.read), ("search", capabilities.search)];
        let held: Vec<&str> = names
            .into_iter()
            .filter_map(|(name, held)| held.then_some(name))
            .collect();
        held.join(",")
    }

    /// Returns `name` escaped as [`escape`] does, with tabs escaped too, so
    /// that each topic stays one line of three fields.
    fn name(name: &str) -> String {
        name.chars()
            .map(|c| {
                if c == '\t' || is_hidden(c, false) {
                    format!("\\u{{{:x}}}", u32::from(c))
                } else {
                    c.to_string()
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use proptest::prelude::*;
    use serde_json::json;
    use taipe_core::index::Kind;
    use taipe_core::log::Digest;
    use taipe_core::search::{Snippet, TextPosition};

    use super::*;
    use crate::TEST_TOPIC as TOPIC;
    use crate::args::Command;

    fn reference(lsn: u64) -> String {
        Printed::reference(&Digest::of(&lsn.to_le_bytes()), []).0
    }

    fn hit(text: &str) -> Hit {
        Hit {
            reference: Printed(reference(4)),
            len: 1000,
            truncated: false,
            ts: Some(Timestamp(1_762_689_600_000)),
            session: Some(Printed("0d54d8fc".to_owned())),
            subagent: None,
            kind: Kind::ToolOutput,
            tool: Some("Bash".to_owned()),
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
            reference: Printed(reference(lsn)),
            len: text.len() as u64,
            ts: None,
            session: None,
            kind: Kind::Prompt,
            tool: None,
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
        let args = [&["--topic", TOPIC], args].concat();
        match crate::args::parse("taipe", &args).unwrap().command {
            Command::Search(search) => Listing::Search(search),
            Command::Session(session) => Listing::Session(session),
            Command::Sessions(sessions) => Listing::Sessions(sessions),
            Command::Show(_) | Command::Topics(_) => panic!("not a listing"),
        }
    }

    fn text(hits: Vec<Hit>, args: &[&str], next_command: Option<&str>) -> String {
        let page = Page { hits, next: None };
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

    fn doc(text: &str, start: u64, len: u64) -> ShownDoc {
        ShownDoc {
            kind: Kind::Prompt,
            ts: None,
            session: None,
            subagent: None,
            tool: None,
            text: text.to_owned(),
            start,
            len,
            truncated: false,
        }
    }

    fn shown_entry(lsn: u64, docs: Vec<ShownDoc>, more: Option<TextPosition>) -> ShownEntry {
        ShownEntry {
            reference: Printed(reference(lsn)),
            named: false,
            redacted: false,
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
                    topic: Some(TOPIC.parse().unwrap()),
                },
            }
            .text(out)
        })
    }

    #[test]
    fn show_names_each_entry_once_marks_the_named_one_and_says_how_to_read_on() {
        let shown = Shown {
            entries: vec![
                ShownEntry {
                    redacted: true,
                    ..shown_entry(
                        3,
                        vec![
                            ShownDoc {
                                ts: Some(Timestamp(1_762_689_600_000)),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                truncated: true,
                                ..doc("before", 0, 6)
                            },
                            ShownDoc {
                                kind: Kind::ToolCall,
                                tool: Some("Bash".to_owned()),
                                truncated: true,
                                ..doc("ls", 0, 2)
                            },
                        ],
                        None,
                    )
                },
                ShownEntry {
                    named: true,
                    ..shown_entry(
                        4,
                        vec![doc("named", 3, 9000)],
                        Some(TextPosition { doc: 0, offset: 8 }),
                    )
                },
                shown_entry(5, vec![doc("after", 0, 5)], None),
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
                 \x20   -- continues: taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r4} --from 0:8\n\
                 \x20 {r5}\n\
                 \x20   prompt\n\
                 \x20       after\n\
                 -- earlier: taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r3} -B 10\n\
                 -- later: taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r5} -A 10\n",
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
            entries: vec![ShownEntry {
                reference: Printed("zy\x1bx".to_owned()),
                named: true,
                ..shown_entry(
                    4,
                    vec![ShownDoc {
                        tool: Some("Ba\x1bsh".to_owned()),
                        session: hidden("0d"),
                        subagent: hidden("e9"),
                        ..doc("x", 0, 1)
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
            entries: vec![ShownEntry {
                named: true,
                ..shown_entry(4, vec![doc("named", 0, 5)], None)
            }],
            more_before: false,
            more_after: false,
        };
        assert_eq!(
            shown_text(&shown),
            format!("> {}\n    prompt\n        named\n", reference(4))
        );
    }

    fn lines(text: &str) -> Vec<Value> {
        text.lines()
            .map(|line| {
                let value: Value = serde_json::from_str(line).unwrap();
                assert!(value.is_object(), "{line}");
                value
            })
            .collect()
    }

    fn json_page(hits: Vec<Hit>, args: &[&str], next: Option<&str>) -> Vec<Value> {
        let page = Page { hits, next: None };
        lines(&rendered(|out| {
            Results {
                page: &page,
                listing: &listing(args),
                next: next.map(|_| "TOKEN".to_owned()),
                next_command: next.map(str::to_owned),
            }
            .json(out)
        }))
    }

    #[test]
    fn json_prints_a_hit_as_a_record_of_the_fields_it_has() {
        let full = Hit {
            subagent: Some(Printed("e9adc223".to_owned())),
            truncated: true,
            ts: Some(Timestamp(1_762_689_600_123)),
            ..hit("the error")
        };
        assert_eq!(
            json_page(
                vec![full, bare(5, "alone")],
                &["search", "error", "--json"],
                None
            ),
            [
                json!({
                    "ref": reference(4),
                    "kind": "tool_output",
                    "tool": "Bash",
                    "session": "0d54d8fc",
                    "agent": "e9adc223",
                    "time": "2025-11-09T12:00:00.123Z",
                    "text": "the error",
                    "excerpt": true,
                    "cut": true,
                }),
                json!({"ref": reference(5), "kind": "prompt", "text": "alone"}),
            ]
        );
    }

    #[test]
    fn a_json_hit_is_an_excerpt_when_its_snippet_starts_late_or_ends_early() {
        let excerpt = |start: usize, len: u64| {
            let hit = Hit {
                len,
                snippet: Snippet {
                    start,
                    ..bare(4, "abc").snippet
                },
                ..bare(4, "abc")
            };
            json_page(vec![hit], &["search", "abc"], None)[0]["excerpt"].clone()
        };
        assert_eq!(excerpt(0, 3), Value::Null);
        assert_eq!(excerpt(1, 4), json!(true));
        assert_eq!(excerpt(0, 4), json!(true));
    }

    #[test]
    fn the_session_command_keeps_each_records_session_in_json() {
        assert_eq!(
            json_page(vec![hit("x")], &["session", "0d5", "--json"], None)[0]["session"],
            "0d54d8fc"
        );
    }

    #[test]
    fn sessions_prints_a_session_by_its_handle_or_a_lone_doc_by_its_reference_in_json() {
        let lone = Hit {
            ts: Some(Timestamp(1_762_689_600_000)),
            ..bare(5, "alone")
        };
        let newest = Hit {
            truncated: true,
            subagent: Some(Printed("e9adc223".to_owned())),
            ..hit("x")
        };
        assert_eq!(
            json_page(vec![newest, lone], &["sessions", "--json"], None),
            [
                json!({
                    "session": "0d54d8fc",
                    "kind": "tool_output",
                    "time": "2025-11-09T12:00:00.000Z",
                    "text": "x",
                    "excerpt": true,
                }),
                json!({
                    "ref": reference(5),
                    "kind": "prompt",
                    "time": "2025-11-09T12:00:00.000Z",
                    "text": "alone",
                }),
            ]
        );
    }

    #[test]
    fn a_json_page_ends_with_its_next_command_and_cursor_only_if_it_has_one() {
        let next = "taipe search -e error --json --cursor TOKEN";
        for args in [
            &["search", "error", "--json"][..],
            &["session", "0d5", "--json"],
            &["sessions", "--json"],
        ] {
            let paged = json_page(vec![hit("x")], args, Some(next));
            assert_eq!(paged.len(), 2, "{paged:?}");
            assert_eq!(paged[1], json!({"next": next, "cursor": "TOKEN"}));
            let records: Vec<&Value> = paged
                .iter()
                .filter(|line| line.get("next").is_none())
                .collect();
            assert_eq!(records, [&paged[0]]);
            assert!(paged[0].get("cursor").is_none());
            assert_eq!(json_page(vec![hit("x")], args, None).len(), 1);
        }
    }

    fn shown_json(shown: &Shown) -> Vec<Value> {
        lines(&rendered(|out| {
            Entries {
                shown,
                invocation: &Invocation {
                    program: "taipe".to_owned(),
                    config: Some("/etc/taipe/q.toml".to_owned()),
                    topic: Some(TOPIC.parse().unwrap()),
                },
            }
            .json(out)
        }))
    }

    #[test]
    fn json_show_prints_a_record_per_doc_and_the_commands_to_read_on_with_json() {
        let shown = Shown {
            entries: vec![
                ShownEntry {
                    redacted: true,
                    ..shown_entry(
                        3,
                        vec![
                            ShownDoc {
                                ts: Some(Timestamp(1_762_689_600_000)),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                subagent: Some(Printed("e9adc223".to_owned())),
                                truncated: true,
                                ..doc("before", 0, 6)
                            },
                            ShownDoc {
                                kind: Kind::ToolCall,
                                tool: Some("Bash".to_owned()),
                                truncated: true,
                                ..doc("ls", 0, 2)
                            },
                        ],
                        None,
                    )
                },
                ShownEntry {
                    named: true,
                    ..shown_entry(
                        4,
                        vec![doc("first", 0, 5), doc("named", 3, 9000)],
                        Some(TextPosition { doc: 1, offset: 8 }),
                    )
                },
            ],
            more_before: true,
            more_after: true,
        };
        let (r3, r4) = (reference(3), reference(4));
        assert_eq!(
            shown_json(&shown),
            [
                json!({
                    "ref": r3,
                    "kind": "prompt",
                    "session": "0d54d8fc",
                    "agent": "e9adc223",
                    "time": "2025-11-09T12:00:00.000Z",
                    "text": "before",
                    "cut": true,
                    "redacted": true,
                }),
                json!({
                    "ref": r3,
                    "kind": "tool_call",
                    "tool": "Bash",
                    "text": "ls",
                    "cut": true,
                    "redacted": true,
                }),
                json!({"ref": r4, "kind": "prompt", "text": "first", "named": true}),
                json!({
                    "ref": r4,
                    "kind": "prompt",
                    "text": "named",
                    "excerpt": true,
                    "named": true,
                    "continues": format!(
                        "taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r4} --from 1:8 --json"
                    ),
                }),
                json!({
                    "earlier": format!("taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r3} -B 10 --json"),
                    "later": format!("taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r4} -A 10 --json"),
                }),
            ]
        );
    }

    #[test]
    fn json_show_ends_with_only_the_side_that_has_more_or_with_no_footer() {
        let shown = |more_before, more_after| Shown {
            entries: vec![ShownEntry {
                named: true,
                ..shown_entry(4, vec![doc("named", 0, 5)], None)
            }],
            more_before,
            more_after,
        };
        let r4 = reference(4);
        assert_eq!(shown_json(&shown(false, false)).len(), 1);
        assert_eq!(
            shown_json(&shown(false, true))[1],
            json!({"later": format!("taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r4} -A 10 --json")})
        );
        assert_eq!(
            shown_json(&shown(true, false))[1],
            json!({"earlier": format!("taipe --config /etc/taipe/q.toml --topic {TOPIC} show {r4} -B 10 --json")})
        );
    }
}
