//! Corpora and drivers for taipe's benchmarks.
//!
//! Real transcripts hold private data, so the default corpus is synthetic:
//! Claude Code records in the proportions and sizes measured on real
//! sessions. `TAIPE_CORPUS`, directories separated by `:`, swaps in real
//! transcripts.

#![allow(
    clippy::missing_panics_doc,
    clippy::cast_possible_truncation,
    reason = "benchmark setup fails loudly"
)]

mod drive;
mod manifest;
mod queries;

use std::fs;
use std::io::{self, BufRead as _, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use taipe_core::index::{Batch, Bump, IndexRead, IndexWrite, Indexer, Parsers, Yielded};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{
    Digest, Entry, IdentityId, Kept, LogRead, Lsn, ReadLimit, Sampling, StreamId,
};
use taipe_sqlite::{SqliteIndex, SqliteLog, SqliteReader};

pub use drive::{Driver, Mode, Outcome, Planned, Record};
pub use manifest::{CorpusFile, Manifest, Origin};
pub use queries::{Cell, Measured, QuerySet, SetQuery, Survey};

/// The batch size the indexer starts with.
pub const BATCH: ReadLimit = ReadLimit {
    entries: 1000,
    bytes: 4 << 20,
};

/// Transcripts, one stream per file, each line ending in a newline.
pub struct Corpus {
    pub streams: Vec<(String, Vec<Vec<u8>>)>,
}

impl Corpus {
    /// Returns the transcripts `TAIPE_CORPUS` names, or else `lines` synthetic
    /// lines.
    #[must_use]
    pub fn from_env_or_synthetic(lines: usize) -> Self {
        std::env::var("TAIPE_CORPUS").map_or_else(
            |_| Self::synthetic(lines, NonZeroU64::MIN),
            |dirs| Self::from_dirs(&dirs),
        )
    }

    #[must_use]
    pub fn from_dirs(dirs: &str) -> Self {
        let mut files = Vec::new();
        for dir in dirs.split(':') {
            jsonl_files(Path::new(dir), &mut files);
        }
        let streams = files
            .into_iter()
            .map(|file| {
                let content = fs::read(&file).unwrap();
                let lines = content
                    .split_inclusive(|&b| b == b'\n')
                    .filter(|line| line.ends_with(b"\n"))
                    .map(<[u8]>::to_vec)
                    .collect();
                (file.to_string_lossy().into_owned(), lines)
            })
            .collect();
        Self { streams }
    }

    /// Returns `lines` lines of Claude Code sessions, the same for the same
    /// `seed`.
    #[must_use]
    pub fn synthetic(lines: usize, seed: NonZeroU64) -> Self {
        let mut generator = Generator::new(seed);
        let mut streams = Vec::new();
        let mut left = lines;
        while left > 0 {
            let session = generator.session();
            let count = left.min(session.lines);
            let records = Vec::from_fn(count, |_| generator.line(&session));
            streams.push((
                format!("/home/a/.claude/projects/{}", session.path()),
                records,
            ));
            left -= count;
        }
        Self { streams }
    }

    #[must_use]
    pub fn lines(&self) -> usize {
        self.streams.iter().map(|(_, lines)| lines.len()).sum()
    }

    #[must_use]
    pub fn bytes(&self) -> usize {
        self.streams
            .iter()
            .flat_map(|(_, lines)| lines)
            .map(Vec::len)
            .sum()
    }

    /// Returns every line as a log entry would hold it, without a log.
    #[must_use]
    pub fn entries(&self) -> Vec<Entry> {
        let mut entries = Vec::with_capacity(self.lines());
        for (path, lines) in &self.streams {
            for line in lines {
                entries.push(Entry {
                    lsn: Lsn(entries.len() as u64 + 1),
                    stream: StreamId::new(IdentityId([1; 16]), path.clone()),
                    harness: taipe_parsers::CLAUDE_CODE.into(),
                    generation: 0,
                    seq: 0,
                    offset: 0,
                    len: line.len() as u64,
                    digest: Digest::of(line),
                    kept: Kept::Whole(line.clone().into()),
                    redacted: false,
                    stored_digest: Digest::EMPTY_CHAIN,
                    topic_chain: Digest::EMPTY_CHAIN,
                    stored: taipe_core::index::Timestamp(0),
                });
            }
        }
        entries
    }

    /// Appends every line to `log`, as a collector would.
    pub fn load(&self, log: &mut SqliteLog) {
        for (path, lines) in &self.streams {
            for chunk in lines.chunks(500) {
                push(log, &stream(1, path), taipe_parsers::CLAUDE_CODE, chunk);
            }
        }
    }
}

fn jsonl_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            jsonl_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "jsonl") {
            out.push(path);
        }
    }
}

/// Parses every entry in batches of [`BATCH`] entries, each into its own
/// arena, and returns how many docs they made.
#[must_use]
pub fn parse_all(parsers: &Parsers, entries: &[Entry]) -> usize {
    let mut docs = 0;
    for batch in entries.chunks(BATCH.entries) {
        let arena = Bump::new();
        let mut parsed = Yielded::default();
        for entry in batch {
            parsers.parse(entry, &arena, &mut parsed);
        }
        docs += std::hint::black_box(parsed).docs.len();
    }
    docs
}

/// Empties `index` for `log`'s topic, as built by `parsers`.
pub fn reset(parsers: &Parsers, log: &SqliteReader, index: &mut SqliteIndex) {
    index.reset(parsers.header(log.topic())).unwrap();
}

/// Indexes all of `log` into `index` as the indexer does, batch by batch,
/// training it whenever it is due, and returns how many docs it applied.
pub fn index_all(parsers: &Parsers, log: &SqliteReader, index: &mut SqliteIndex) -> usize {
    let mut docs = 0;
    let mut failed_at = None;
    loop {
        let position = index.position().unwrap();
        let entries = log.read(position.lsn.next(), BATCH).unwrap();
        if entries.is_empty() {
            return docs;
        }
        let arena = Bump::new();
        let mut parsed = Yielded::default();
        let mut chains = Vec::with_capacity(entries.len());
        for entry in &entries {
            parsers.parse(entry, &arena, &mut parsed);
            chains.push(entry.topic_chain);
        }
        docs += parsed.docs.len();
        index
            .apply(Batch {
                docs: parsed.docs,
                links: parsed.links,
                chains,
            })
            .unwrap();
        if let Some(trainable) = Indexer::due(index, failed_at).unwrap()
            && index.train(Sampling::BUDGET).is_err()
        {
            failed_at = Some(trainable.bytes);
        }
    }
}

fn at(path: &Path) -> impl FnOnce(io::Error) -> io::Error {
    move |error| io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// Reads every line of the file at `path` as JSON.
fn json_lines<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<Vec<T>> {
    let file = fs::File::open(path).map_err(at(path))?;
    (1..)
        .zip(io::BufReader::new(file).lines())
        .map(|(number, line)| {
            let line = line.map_err(at(path))?;
            serde_json::from_str(&line).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: line {number}: {error}", path.display()),
                )
            })
        })
        .collect()
}

/// A xorshift generator: the same numbers for the same seed.
pub(crate) struct Xorshift {
    state: u64,
}

impl Xorshift {
    pub(crate) fn new(seed: NonZeroU64) -> Self {
        Self { state: seed.get() }
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state
    }

    /// Returns a number below `n`, which must not be zero.
    pub(crate) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A Claude Code session the [`Generator`] has started.
pub struct Session {
    id: String,
    pub lines: usize,
}

impl Session {
    /// Returns the path of the session's transcript under a Claude Code root.
    #[must_use]
    pub fn path(&self) -> String {
        format!("p/{}.jsonl", self.id)
    }
}

/// Makes Claude Code sessions from a seeded xorshift generator, the same for
/// the same seed: one session after another, each line timed after the one
/// before it.
pub struct Generator {
    random: Xorshift,
    words: Vec<String>,
    at: Timestamp,
}

impl Generator {
    /// Sessions have fewer lines than this.
    pub const SESSION_LINES: usize = 2000;

    #[must_use]
    pub fn new(seed: NonZeroU64) -> Self {
        let mut generator = Self {
            random: Xorshift::new(seed),
            words: Vec::new(),
            at: "2026-10-06T06:03:34.806Z".parse().unwrap(),
        };
        generator.words = Vec::from_fn(1500, |_| generator.word());
        generator.words.extend(
            [
                "fn",
                "let",
                "impl",
                "Result",
                "Option",
                "unwrap()",
                "&mut",
                "->",
                "::",
                "cargo",
                "test",
                "error:",
                "warning:",
                "src/",
                "--release",
                "jj",
                "diff",
                "SQLite",
                "panicked",
                "at",
                "the",
                "a",
                "of",
                "and",
                "to",
                "in",
                "is",
            ]
            .map(str::to_owned),
        );
        generator
    }

    /// Starts the next session, whose first line comes between 1.1 s and an
    /// hour and two minutes after the last line of the one before.
    pub fn session(&mut self) -> Session {
        self.advance(1_000, 3_600_000);
        Session {
            id: self.uuid(),
            lines: self.size(1, Self::SESSION_LINES as u64),
        }
    }

    /// Returns the next line of `session`, ending in a newline, timed between
    /// 0.1 s and two minutes after the line before it.
    pub fn line(&mut self, session: &Session) -> Vec<u8> {
        self.advance(100, 120_000);
        let mut line = serde_json::to_vec(&self.record(&session.id)).unwrap();
        line.push(b'\n');
        line
    }

    /// Writes sessions until `bytes` are written, or just past it, each line
    /// as it is made to the writer `create` returns for its session's path.
    /// The session written last ends where the bytes do.
    ///
    /// # Errors
    ///
    /// Returns the first error of `create` or of a writer.
    pub fn write<W: Write>(
        &mut self,
        bytes: u64,
        mut create: impl FnMut(&str) -> io::Result<W>,
    ) -> io::Result<()> {
        let mut written = 0;
        while written < bytes {
            let session = self.session();
            let mut file = create(&session.path())?;
            for _ in 0..session.lines {
                if written >= bytes {
                    break;
                }
                let line = self.line(&session);
                file.write_all(&line)?;
                written += line.len() as u64;
            }
            file.flush()?;
        }
        Ok(())
    }

    fn advance(&mut self, low: u64, high: u64) {
        let millis = i64::try_from(self.size(low, high)).unwrap();
        self.at += SignedDuration::from_millis(millis);
    }

    /// Returns a size between `low` and `high`, most of them near `low`.
    fn size(&mut self, low: u64, high: u64) -> usize {
        let spread = high.saturating_sub(low).max(1);
        let a = self.random.below(spread);
        let b = self.random.below(spread);
        (low + a.min(b) * a.min(b) / spread) as usize
    }

    /// Returns a word of common syllables, so that text has about the variety
    /// of trigrams real prose and code have, not that of random letters.
    fn word(&mut self) -> String {
        const SYLLABLES: &[&str] = &[
            "th", "er", "in", "an", "re", "on", "at", "en", "nd", "st", "es", "or", "te", "ed",
            "ti", "is", "it", "al", "ar", "ng", "le", "se", "co", "de", "ra", "ro", "li", "ri",
            "io", "ne", "me", "ve", "ma", "ce", "pa", "lo", "fi", "ex", "un", "ion", "ent", "ing",
            "con", "pro", "der", "ter", "per", "dex", "log", "str", "fn", "mut", "ptr", "buf",
        ];
        let len = 1 + self.random.below(4);
        (0..len)
            .map(|_| SYLLABLES[self.random.below(SYLLABLES.len() as u64) as usize])
            .collect()
    }

    /// Returns a word, the first ones of the vocabulary far more often than
    /// the last, as in natural text.
    fn pick(&mut self) -> &str {
        let len = self.words.len() as u64;
        let (a, b, c) = (
            self.random.below(len),
            self.random.below(len),
            self.random.below(len),
        );
        &self.words[(a * b / len * c / len) as usize]
    }

    fn prose(&mut self, words: usize) -> String {
        let mut text = String::new();
        for i in 0..words {
            if i > 0 {
                text.push(if self.random.below(14) == 0 {
                    '\n'
                } else {
                    ' '
                });
            }
            let word = self.pick().to_owned();
            text.push_str(&word);
            if self.random.below(10) == 0 {
                text.push_str(if self.random.below(2) == 0 { "." } else { "," });
            }
        }
        text
    }

    fn output(&mut self, lines: usize) -> String {
        Vec::from_fn(lines, |_| {
            let file = self.pick().to_owned();
            let line = self.random.below(900);
            let words = 3 + self.random.below(10) as usize;
            format!(
                "src/{file}.rs:{line}: {}",
                self.prose(words).replace('\n', " ")
            )
        })
        .join("\n")
    }

    fn uuid(&mut self) -> String {
        let a = self.random.next();
        let b = self.random.next();
        format!(
            "{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
            a >> 32,
            (a >> 16) & 0xffff,
            a & 0xfff,
            (b >> 48) | 0x8000,
            b & 0xffff_ffff_ffff
        )
    }

    fn base64(&mut self, len: usize) -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        (0..len)
            .map(|_| char::from(ALPHABET[self.random.below(64) as usize]))
            .collect()
    }

    fn message(&mut self, session: &str, kind: &str, message: Value) -> Value {
        let timestamp = self.at.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        let mut record = json!({
            "parentUuid": self.uuid(),
            "isSidechain": false,
            "userType": "external",
            "cwd": "/home/a/work",
            "sessionId": session,
            "version": "2.1.285",
            "gitBranch": "HEAD",
            "type": kind,
            "uuid": self.uuid(),
            "timestamp": timestamp,
        });
        record["message"] = message;
        record
    }

    /// Returns one record, drawn in about the proportions of real sessions.
    fn record(&mut self, session: &str) -> Value {
        match self.random.below(100) {
            0..18 => {
                let signature = self.base64(3600);
                self.message(
                    session,
                    "assistant",
                    json!({"role": "assistant", "type": "message", "content": [
                    {"type": "thinking", "thinking": "", "signature": signature}]}),
                )
            }
            18..25 => {
                let words = self.size(20, 400);
                let text = self.prose(words);
                self.message(
                    session,
                    "assistant",
                    json!({"role": "assistant", "content": [{"type": "text", "text": text}]}),
                )
            }
            25..45 => {
                let id = format!("toolu_{}", self.base64(24));
                let input = if self.random.below(3) == 0 {
                    let (old_lines, new_lines) = (self.size(1, 30), self.size(1, 30));
                    let old = self.output(old_lines);
                    let new = self.output(new_lines);
                    json!({"file_path": "/home/a/work/src/lib.rs", "old_string": old, "new_string": new})
                } else {
                    let package = self.pick().to_owned();
                    let filter = self.pick().to_owned();
                    let command = format!("cargo test -p {package} -- {filter}");
                    let description = self.prose(6);
                    json!({"command": command, "description": description})
                };
                self.message(session, "assistant", json!({"role": "assistant", "content": [
                    {"type": "tool_use", "id": id, "name": "Bash", "input": input, "caller": {"type": "direct"}}]}))
            }
            45..65 => {
                let id = format!("toolu_{}", self.base64(24));
                let lines = self.size(1, 200);
                let content = self.output(lines);
                let mut record = self.message(session, "user", json!({"role": "user", "content": [
                    {"tool_use_id": id, "type": "tool_result", "content": content, "is_error": false}]}));
                record["toolUseResult"] =
                    json!({"stdout": content, "stderr": "", "interrupted": false});
                record
            }
            65..68 => {
                let words = self.size(5, 150);
                let text = self.prose(words);
                self.message(session, "user", json!({"role": "user", "content": text}))
            }
            68..77 => {
                let words = self.size(30, 1500);
                let text = format!(
                    "<system-reminder>\n{}\n</system-reminder>",
                    self.prose(words)
                );
                json!({"type": "attachment", "uuid": self.uuid(), "sessionId": session,
                    "attachment": {"type": "hook_success", "content": "ok"},
                    "rendered": [{"content": text}], "renderedRole": "system"})
            }
            _ => json!({"type": "permission-mode", "permissionMode": "auto", "sessionId": session}),
        }
    }
}
