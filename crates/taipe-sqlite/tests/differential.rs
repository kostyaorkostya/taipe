//! Runs generated operations against the in-memory references and the SQLite
//! implementations side by side, and requires the same answers from both.

use std::collections::HashMap;

use bytes::Bytes;
use proptest::prelude::*;
use taipe_core::index::conformance::{Parsed, ParsedLink, letters};
use taipe_core::index::{
    Batch, Checkpoint, Doc, DocId, DocKey, EntryDocs, EntryResolution, HandlePrefix, Header,
    IndexRead, IndexWrite, Kind, Link, MemoryIndex, Printed, SessionHandle, SessionRow, Timestamp,
};
use taipe_core::log::conformance::{APPENDED, RedactSecret};
use taipe_core::log::section::{self, RestoreError};
use taipe_core::log::stub::Stub;
use taipe_core::log::{
    Added, Append, AppendError, Digest, End, Entry, Harness, Head, IdentityId, Kept, Line, LogRead,
    LogWrite, Lsn, MemoryLog, ReadLimit, Scrub, StreamId, TopicId,
};
use taipe_sqlite::{SqliteIndex, SqliteLog};

const STREAMS: [(u8, &str); 3] = [(1, "a"), (1, "b"), (2, "a")];
const HARNESSES: [&str; 2] = ["one", "two"];

#[derive(Clone, Debug)]
enum LogOp {
    /// Continues the stream's current generation.
    Continue {
        stream: usize,
        harness: usize,
        lines: Vec<Vec<u8>>,
    },
    /// Starts the stream's next generation.
    Restart { stream: usize, lines: Vec<Vec<u8>> },
    /// Sends stored lines of the current generation again, claiming they
    /// start `shift` bytes early, inside the line before them.
    Resend {
        stream: usize,
        from: u64,
        count: u64,
        shift: u64,
    },
    /// Continues the current generation with a stub of `line`, of more than
    /// two chunks, whose cuts `prefix` and `at` pick.
    Stub {
        stream: usize,
        line: Vec<u8>,
        prefix: u64,
        at: u64,
    },
    /// Continues the current generation but claims the wrong chain.
    Corrupt { stream: usize, lines: Vec<Vec<u8>> },
    /// An append at a made-up position.
    Arbitrary {
        stream: usize,
        generation: u32,
        start: u64,
        lines: Vec<Vec<u8>>,
    },
    /// Restores section entries after the log's end, or after `Lsn(0)` if
    /// `stale`.
    Restore {
        entries: Vec<SectionSpec>,
        stale: bool,
    },
}

/// A section entry of a stream, in its current generation or `skip`
/// generations past it, keeping what `kept` says of `line`.
#[derive(Clone, Debug)]
struct SectionSpec {
    stream: usize,
    skip: u32,
    line: Vec<u8>,
    kept: SpecKept,
}

/// What a [`SectionSpec`] keeps of its line.
#[derive(Clone, Debug)]
enum SpecKept {
    /// The line whole, marked redacted if `redacted`.
    Whole { redacted: bool },
    /// A redacted stub of `prefix` and `suffix` bytes, with no chaining
    /// values.
    Redacted { prefix: usize, suffix: usize },
    /// The stub [`cut`] makes of the line with `prefix` and `at`, with its
    /// chaining values.
    Proven { prefix: u64, at: u64 },
}

fn section_spec() -> impl Strategy<Value = SectionSpec> {
    let kept = prop_oneof![
        4 => (line(), prop::bool::weighted(0.2))
            .prop_map(|(line, redacted)| (line, SpecKept::Whole { redacted })),
        2 => (line(), 0..6usize, 0..6usize)
            .prop_map(|(line, prefix, suffix)| (line, SpecKept::Redacted { prefix, suffix })),
        2 => (long_line(), any::<u64>(), any::<u64>())
            .prop_map(|(line, prefix, at)| (line, SpecKept::Proven { prefix, at })),
    ];
    (
        0..STREAMS.len(),
        prop_oneof![6 => Just(0u32), 2 => Just(1u32), 1 => Just(2u32)],
        kept,
    )
        .prop_map(|(stream, skip, (line, kept))| SectionSpec {
            stream,
            skip,
            line,
            kept,
        })
}

fn line() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(prop::sample::select(b"abc".to_vec()), 0..4).prop_map(|mut line| {
        line.push(b'\n');
        line
    })
}

/// Returns lines of three to five chunks, long enough to stub.
fn long_line() -> impl Strategy<Value = Vec<u8>> {
    (2048..5 * 1024usize, any::<u8>()).prop_map(|(len, seed)| {
        let mut line: Vec<u8> = (0..len)
            .map(|at| b"abc"[(at + usize::from(seed)) % 3])
            .collect();
        line.push(b'\n');
        line
    })
}

fn lines() -> impl Strategy<Value = Vec<Vec<u8>>> {
    prop::collection::vec(line(), 0..4)
}

fn log_op() -> impl Strategy<Value = LogOp> {
    let stream = 0..STREAMS.len();
    prop_oneof![
        4 => (stream.clone(), 0..HARNESSES.len(), lines())
            .prop_map(|(stream, harness, lines)| LogOp::Continue { stream, harness, lines }),
        1 => (stream.clone(), lines()).prop_map(|(stream, lines)| LogOp::Restart { stream, lines }),
        2 => (stream.clone(), 0..6u64, 0..4u64, prop_oneof![3 => Just(0u64), 1 => 1..3u64])
            .prop_map(|(stream, from, count, shift)| LogOp::Resend {
                stream,
                from,
                count,
                shift,
            }),
        1 => (stream.clone(), long_line(), any::<u64>(), any::<u64>())
            .prop_map(|(stream, line, prefix, at)| LogOp::Stub { stream, line, prefix, at }),
        1 => (stream.clone(), lines()).prop_map(|(stream, lines)| LogOp::Corrupt { stream, lines }),
        1 => (stream, 0..3u32, 0..20u64, lines()).prop_map(|(stream, generation, start, lines)| {
            LogOp::Arbitrary { stream, generation, start, lines }
        }),
        2 => (prop::collection::vec(section_spec(), 0..5), prop::bool::weighted(0.1))
            .prop_map(|(entries, stale)| LogOp::Restore { entries, stale }),
    ]
}

fn stream(index: usize) -> StreamId {
    let (identity, path) = STREAMS[index];
    StreamId::new(IdentityId([identity; 16]), path)
}

fn whole(lines: &[Vec<u8>]) -> Vec<Line> {
    lines
        .iter()
        .map(|line| Line::Whole(Bytes::copy_from_slice(line)))
        .collect()
}

/// Returns the line `entry` stores, as it was sent: a stub's from
/// `originals`, by its digest.
fn stored_line(entry: &Entry, originals: &HashMap<Digest, Line>) -> Line {
    match &entry.kept {
        Kept::Stub { .. } | Kept::Lost { .. } => originals[&entry.digest].clone(),
        Kept::Whole(bytes) => Line::Whole(bytes.clone()),
    }
}

/// Returns the stub of `line`, of more than two chunks, whose cuts `prefix`
/// and `at` pick.
fn cut(line: &[u8], prefix: u64, at: u64) -> Stub {
    let len = line.len() as u64;
    let last = (len - 1) / 1024;
    let prefix = 1 + prefix % (last - 1);
    let at = prefix + 1 + at % (last - prefix);
    Stub::of(line, prefix * 1024, len - at * 1024).unwrap()
}

/// Turns `specs` into section entries, reading the generations they refer to
/// from `log`.
fn section_entries(log: &MemoryLog, specs: &[SectionSpec]) -> Vec<section::Entry> {
    specs
        .iter()
        .map(|spec| {
            let s = stream(spec.stream);
            let current = log.head(&s).unwrap().map_or(0, |head| head.generation);
            let (kept, redacted) = match spec.kept {
                SpecKept::Whole { redacted } => {
                    (Kept::Whole(Bytes::copy_from_slice(&spec.line)), redacted)
                }
                SpecKept::Redacted { prefix, suffix } => {
                    let prefix = prefix.min(spec.line.len());
                    let suffix = suffix.min(spec.line.len() - prefix);
                    let kept = Kept::Stub {
                        prefix: Bytes::copy_from_slice(&spec.line[..prefix]),
                        suffix: Bytes::copy_from_slice(&spec.line[spec.line.len() - suffix..]),
                        chaining_values: Bytes::new(),
                    };
                    (kept, true)
                }
                SpecKept::Proven { prefix, at } => (cut(&spec.line, prefix, at).into_kept(), false),
            };
            section::Entry {
                stream: s,
                harness: Harness::from(HARNESSES[0]),
                generation: current + spec.skip,
                len: spec.line.len() as u64,
                digest: Digest::of(&spec.line),
                kept,
                redacted,
                stored: Timestamp(0),
            }
        })
        .collect()
}

fn restored(result: Result<End, RestoreError>) -> String {
    match result {
        Ok(end) => format!("{end:?}"),
        Err(RestoreError::Storage(error)) => panic!("storage failed: {error}"),
        Err(error) => format!("{error:?}"),
    }
}

/// Turns `op` into an append, reading what it refers to from `log`, and
/// the lines its stubs stand for from `originals`.
fn resolve(log: &MemoryLog, op: &LogOp, originals: &HashMap<Digest, Line>) -> (StreamId, Append) {
    let harness = |index: usize| Harness::from(HARNESSES[index]);
    let current = |stream: &StreamId| log.head(stream).unwrap().unwrap_or(Head::empty(0));
    match op {
        LogOp::Continue {
            stream: s,
            harness: h,
            lines,
        } => {
            let s = stream(*s);
            let append = Append::continuing(current(&s), harness(*h), whole(lines));
            (s, append)
        }
        LogOp::Restart { stream: s, lines } => {
            let s = stream(*s);
            let generation = log.head(&s).unwrap().map_or(0, |head| head.generation + 1);
            let append = Append::continuing(Head::empty(generation), harness(0), whole(lines));
            (s, append)
        }
        LogOp::Resend {
            stream: s,
            from,
            count,
            shift,
        } => {
            let s = stream(*s);
            let head = current(&s);
            let earlier = log.read_stream(&s, head.generation, 0..*from).unwrap();
            let mut base = Head::empty(head.generation);
            for entry in &earlier {
                base.push(entry.len, entry.digest);
            }
            let resent = log
                .read_stream(&s, head.generation, *from..from + count)
                .unwrap();
            let lines = resent
                .iter()
                .map(|meta| {
                    let entry = &log.read(meta.lsn, ReadLimit::entries(1)).unwrap()[0];
                    stored_line(entry, originals)
                })
                .collect();
            let mut append = Append::continuing(base, harness(1), lines);
            append.start = append.start.saturating_sub(*shift);
            (s, append)
        }
        LogOp::Stub {
            stream: s,
            line,
            prefix,
            at,
        } => {
            let s = stream(*s);
            let stub = cut(line, *prefix, *at);
            let append = Append::continuing(current(&s), harness(0), vec![Line::Stub(stub)]);
            (s, append)
        }
        LogOp::Corrupt { stream: s, lines } => {
            let s = stream(*s);
            let mut append = Append::continuing(current(&s), harness(0), whole(lines));
            append.after = Digest::of(b"not the chain");
            (s, append)
        }
        LogOp::Arbitrary {
            stream: s,
            generation,
            start,
            lines,
        } => {
            let s = stream(*s);
            let lines = whole(lines);
            let before = if *start == 0 {
                Digest::EMPTY_CHAIN
            } else {
                Digest::of(&start.to_le_bytes())
            };
            let append = Append {
                harness: harness(0),
                generation: *generation,
                start: *start,
                before,
                after: before.link_lines(lines.iter().map(Line::digest)),
                lines,
            };
            (s, append)
        }
        LogOp::Restore { .. } => unreachable!("a restore is no append"),
    }
}

fn outcome(result: Result<(taipe_core::log::Appended, Added), AppendError>) -> String {
    match result {
        Ok((appended, added)) => format!("{appended:?} {} {}", added.entries, added.line_bytes),
        Err(AppendError::Storage(error)) => panic!("storage failed: {error}"),
        Err(error) => format!("{error:?}"),
    }
}

/// The entries without their topic chains, which start from each topic's own
/// seed.
fn unchained(log: &dyn LogRead) -> Vec<Entry> {
    log.read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
        .into_iter()
        .map(|entry| Entry {
            topic_chain: Digest::EMPTY_CHAIN,
            ..entry
        })
        .collect()
}

#[derive(Clone, Debug)]
struct DocSpec {
    key: u8,
    kind: u8,
    call: Option<u8>,
    tool: Option<u8>,
    text: Vec<u8>,
    harness: usize,
    session: Option<u8>,
    main: Option<u8>,
}

/// A parent link from session `child` to session `parent` under harness
/// `harness`.
#[derive(Clone, Debug)]
struct LinkSpec {
    harness: usize,
    child: u8,
    parent: u8,
}

#[derive(Clone, Debug)]
enum IndexOp {
    /// Applies one batch: per entry after the position, its docs and links.
    Apply(Vec<(Vec<DocSpec>, Vec<LinkSpec>)>),
    /// Rewinds to the checkpoint at or before `back` LSNs behind the position.
    Rewind(u64),
    Reset(u32),
}

fn doc_spec() -> impl Strategy<Value = DocSpec> {
    (
        0..40u8,
        prop_oneof![3 => Just(2u8), 3 => Just(3u8), 2 => 0..5u8],
        prop::option::of(0..2u8),
        prop::option::of(0..2u8),
        prop::collection::vec(prop::sample::select(b"xyz".to_vec()), 0..4),
        (
            0..HARNESSES.len(),
            prop::option::of(0..4u8),
            prop::option::of(0..4u8),
        ),
    )
        .prop_map(
            |(key, kind, call, tool, text, (harness, session, main))| DocSpec {
                key,
                kind,
                call,
                tool,
                text,
                harness,
                session,
                main,
            },
        )
}

fn link_spec() -> impl Strategy<Value = LinkSpec> {
    (0..HARNESSES.len(), 0..4u8, 0..4u8).prop_map(|(harness, child, parent)| LinkSpec {
        harness,
        child,
        parent,
    })
}

fn index_op() -> impl Strategy<Value = IndexOp> {
    let entry = (
        prop::collection::vec(doc_spec(), 0..4),
        prop::collection::vec(link_spec(), 0..3),
    );
    prop_oneof![
        6 => prop::collection::vec(entry, 0..6).prop_map(IndexOp::Apply),
        2 => (0..5u64).prop_map(IndexOp::Rewind),
        1 => (1..3u32).prop_map(IndexOp::Reset),
    ]
}

fn doc(lsn: Lsn, n: u32, spec: &DocSpec) -> Parsed {
    let key = if spec.key < 36 {
        DocKey::Record(format!("k{}", spec.key))
    } else {
        DocKey::Line {
            stream: stream(usize::from(spec.key - 36) % STREAMS.len()),
            digest: Digest::of(&[spec.key]),
        }
    };
    Parsed {
        id: DocId { lsn, n },
        key,
        ts: Some(taipe_core::index::Timestamp(i64::from(spec.key))),
        harness: Harness::from(HARNESSES[spec.harness]),
        session: spec.session.map(|session| format!("s{session}")),
        main: spec.main.map(|main| format!("s{main}")),
        kind: [
            Kind::Prompt,
            Kind::Response,
            Kind::ToolCall,
            Kind::ToolOutput,
            Kind::Other,
        ][usize::from(spec.kind)],
        tool: spec.tool.map(|tool| format!("tool{tool}")),
        call: spec.call.map(|call| format!("call{call}")),
        text: String::from_utf8(spec.text.clone()).unwrap(),
        truncated: false,
    }
}

/// Returns a checkpoint at `lsn` whose topic chain shares its first 4 bytes
/// with those of every third LSN, and its first 5 with those of every sixth,
/// so that references print longer than 8 letters.
fn checkpoint(lsn: u64) -> Checkpoint {
    let mut chain = *Digest::of(&lsn.to_le_bytes()).as_bytes();
    chain[..4].copy_from_slice(&[0, 0, 0, (lsn % 3) as u8]);
    chain[4] = (lsn % 6) as u8;
    Checkpoint {
        lsn: Lsn(lsn),
        topic_chain: Digest::from_bytes(chain),
    }
}

fn header(parsers: u32) -> Header {
    Header {
        topic: TopicId([5; 16]),
        parsers,
        line_ceiling: 1 << 20,
    }
}

fn link(lsn: Lsn, spec: &LinkSpec) -> ParsedLink {
    ParsedLink {
        lsn,
        harness: Harness::from(HARNESSES[spec.harness]),
        child: format!("s{}", spec.child),
        parent: format!("s{}", spec.parent),
    }
}

/// Applies `docs` and `links` to `index` up to `upto`.
fn apply(index: &mut dyn IndexWrite, upto: u64, docs: &[Parsed], links: &[ParsedLink]) {
    let position = index.position().unwrap().lsn;
    index
        .apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            links: links.iter().map(ParsedLink::view).collect(),
            chains: (position.0 + 1..=upto)
                .map(|lsn| checkpoint(lsn).topic_chain)
                .collect(),
        })
        .unwrap();
}

/// The docs and links applied since the last reset that the index has not
/// rewound past.
type Applied = (Vec<Parsed>, Vec<ParsedLink>);

/// Runs `op` on `index`, and on `applied`.
fn run_index(index: &mut dyn IndexWrite, op: &IndexOp, applied: &mut Applied) {
    match op {
        IndexOp::Apply(entries) => {
            let position = index.position().unwrap().lsn;
            let mut docs = Vec::new();
            let mut links = Vec::new();
            for (i, (specs, link_specs)) in (1..).zip(entries) {
                let lsn = Lsn(position.0 + i);
                docs.extend((0..).zip(specs).map(|(n, spec)| doc(lsn, n, spec)));
                links.extend(link_specs.iter().map(|spec| link(lsn, spec)));
            }
            apply(
                index,
                position.0 + entries.len().max(1) as u64,
                &docs,
                &links,
            );
            applied.0.extend(docs);
            applied.1.extend(links);
        }
        IndexOp::Rewind(back) => {
            let position = index.position().unwrap().lsn;
            let to = index
                .checkpoint_at_or_before(Lsn(position.0.saturating_sub(*back)))
                .unwrap()
                .lsn;
            index.rewind(to).unwrap();
            applied.0.retain(|doc| doc.id.lsn <= to);
            applied.1.retain(|link| link.lsn <= to);
        }
        IndexOp::Reset(parsers) => {
            index.reset(header(*parsers)).unwrap();
            applied.0.clear();
            applied.1.clear();
        }
    }
}

/// What an index answers about each of the sessions its docs and links could
/// name: its row, printed form and newest doc, if it has a row, and its
/// parent link; and the links each entry stated.
type Handles = (
    Vec<(
        SessionHandle,
        Option<SessionRow>,
        Option<Printed>,
        Option<Doc>,
        Option<Link>,
    )>,
    Vec<Vec<Link>>,
);

/// What an index answers about the entries up to its position: each one's
/// printed reference, and what prefixes of their references resolve to.
type References = (Vec<Printed>, Vec<EntryResolution>);

#[allow(clippy::type_complexity, reason = "a tuple of what to compare")]
fn index_state(
    index: &dyn IndexWrite,
) -> (
    Option<Header>,
    Checkpoint,
    Vec<Doc>,
    Handles,
    Vec<SessionHandle>,
    Vec<Vec<SessionHandle>>,
    Vec<Option<EntryDocs>>,
    References,
) {
    let header = index.header().unwrap();
    let docs = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
    let topic = header.map_or(TopicId([0; 16]), |header| header.topic);
    let mut sessions = Vec::new();
    for harness in HARNESSES.map(Harness::from) {
        for session in (0..4).map(|session| format!("s{session}")) {
            let handle = SessionHandle::derive(topic, &harness, &session);
            let row = index.session(handle).unwrap();
            let printed = row
                .is_some()
                .then(|| index.printed_session(handle).unwrap());
            let newest = row.is_some().then(|| index.newest_of(handle).unwrap());
            let link = index.link(handle).unwrap();
            sessions.push((handle, row, printed, newest, link));
        }
    }
    let starting = "0123456789abcdef"
        .chars()
        .map(|digit| {
            let prefix: HandlePrefix = digit.to_string().parse().unwrap();
            index.sessions_starting(&prefix, 6).unwrap()
        })
        .collect();
    let position = index.position().unwrap();
    let links_at = (0..=position.lsn.0 + 1)
        .map(|lsn| index.links_at(Lsn(lsn)).unwrap())
        .collect();
    let entries: Vec<Checkpoint> = (1..=position.lsn.0).map(checkpoint).collect();
    let printed = entries
        .iter()
        .map(|&entry| index.printed_entry(entry).unwrap())
        .collect();
    let mut prefixes: Vec<String> = "zyxwvutsrqponmlk".chars().map(String::from).collect();
    prefixes.push("zzzzzzz".to_owned());
    for entry in &entries {
        let spelled = letters(&entry.topic_chain);
        prefixes.extend([8, 9, 10, 64].map(|len| spelled[..len].to_owned()));
    }
    let resolved = prefixes
        .iter()
        .map(|prefix| index.resolve_entry(&prefix.parse().unwrap()).unwrap())
        .collect();
    (
        header,
        position,
        docs,
        (sessions, links_at),
        index.unnamed().unwrap(),
        starting,
        index.docs_of(&entries).unwrap(),
        (printed, resolved),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn sqlite_log_matches_memory_log(ops in prop::collection::vec(log_op(), 0..40)) {
        let mut memory = MemoryLog::new(TopicId([9; 16]));
        let mut sqlite = SqliteLog::create_in_memory(TopicId([9; 16])).unwrap();
        let mut originals = HashMap::new();
        for (op, n) in ops.iter().zip(0..) {
            let at = Timestamp(APPENDED.0 - n);
            if let LogOp::Restore { entries, stale } = op {
                for spec in entries.iter().filter(|spec| !matches!(spec.kept, SpecKept::Whole { .. })) {
                    let line = Line::Whole(Bytes::copy_from_slice(&spec.line));
                    originals.insert(Digest::of(&spec.line), line);
                }
                let entries = section_entries(&memory, entries);
                let after = if *stale {
                    End { lsn: Lsn(0), topic_chain: TopicId([9; 16]).seed() }
                } else {
                    LogWrite::end(&memory).unwrap()
                };
                let expected = restored(memory.restore(after, entries.clone(), at));
                prop_assert_eq!(expected, restored(sqlite.restore(after, entries, at)), "{:?}", op);
                continue;
            }
            let (stream, append) = resolve(&memory, op, &originals);
            for line in &append.lines {
                if let Line::Stub(_) = line {
                    originals.insert(line.digest(), line.clone());
                }
            }
            let expected = outcome(memory.append(&stream, append.clone(), &RedactSecret, at));
            prop_assert_eq!(
                expected,
                outcome(sqlite.append(&stream, append, &RedactSecret, at)),
                "{:?}",
                op
            );
        }

        prop_assert_eq!(unchained(&memory), unchained(&sqlite));
        prop_assert_eq!(
            memory.streams(None, usize::MAX).unwrap(),
            sqlite.streams(None, usize::MAX).unwrap()
        );
        prop_assert_eq!(memory.identities().unwrap(), sqlite.identities().unwrap());
        for index in 0..STREAMS.len() {
            let s = stream(index);
            let head = memory.head(&s).unwrap();
            prop_assert_eq!(head, sqlite.head(&s).unwrap());
            for generation in 0..=head.map_or(0, |head| head.generation) {
                prop_assert_eq!(
                    memory.read_stream(&s, generation, 1..u64::MAX).unwrap().len(),
                    sqlite.read_stream(&s, generation, 1..u64::MAX).unwrap().len()
                );
            }
        }
        let report = memory.scrub().unwrap();
        prop_assert!(report.problems.is_empty() && report.topic_problems.is_empty());
        prop_assert_eq!(report, sqlite.scrub().unwrap());
    }

    #[test]
    fn sqlite_index_matches_memory_index(ops in prop::collection::vec(index_op(), 0..30)) {
        let mut memory = MemoryIndex::new();
        let mut sqlite = SqliteIndex::open_in_memory(1 << 20).unwrap();
        let mut applied = Applied::default();
        run_index(&mut memory, &IndexOp::Reset(1), &mut Applied::default());
        run_index(&mut sqlite, &IndexOp::Reset(1), &mut applied);
        for op in &ops {
            run_index(&mut memory, op, &mut Applied::default());
            run_index(&mut sqlite, op, &mut applied);
            let state = index_state(&sqlite);
            prop_assert_eq!(&state.4, &Vec::<SessionHandle>::new(), "{:?}", op);
            prop_assert_eq!(index_state(&memory), state, "{:?}", op);
        }
        let mut rebuilt = SqliteIndex::open_in_memory(1 << 20).unwrap();
        rebuilt.reset(sqlite.header().unwrap().unwrap()).unwrap();
        let position = sqlite.position().unwrap().lsn.0;
        if position > 0 {
            apply(&mut rebuilt, position, &applied.0, &applied.1);
        }
        prop_assert_eq!(index_state(&rebuilt), index_state(&sqlite));
    }
}
