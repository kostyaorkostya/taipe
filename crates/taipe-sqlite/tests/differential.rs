//! Runs generated operations against the in-memory references and the SQLite
//! implementations side by side, and requires the same answers from both.

use bytes::Bytes;
use proptest::prelude::*;
use taipe_core::index::{
    Batch, Checkpoint, Doc, DocId, DocKey, Header, IndexWrite, Kind, MemoryIndex,
};
use taipe_core::log::conformance::RedactSecret;
use taipe_core::log::{
    Append, AppendError, Digest, Entry, Harness, Head, IdentityId, Kept, Line, LogRead, LogWrite,
    Lsn, MemoryLog, ReadLimit, Scrub, StreamId, TopicId,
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
    /// Continues the current generation with a stub of `line`, keeping up
    /// to `prefix` bytes from its start and `suffix` from its end.
    Stub {
        stream: usize,
        line: Vec<u8>,
        prefix: usize,
        suffix: usize,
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
}

fn line() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(prop::sample::select(b"abc".to_vec()), 0..4).prop_map(|mut line| {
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
        1 => (stream.clone(), line(), 0..6usize, 0..6usize).prop_map(|(stream, line, prefix, suffix)| {
            LogOp::Stub { stream, line, prefix, suffix }
        }),
        1 => (stream.clone(), lines()).prop_map(|(stream, lines)| LogOp::Corrupt { stream, lines }),
        1 => (stream, 0..3u32, 0..20u64, lines()).prop_map(|(stream, generation, start, lines)| {
            LogOp::Arbitrary { stream, generation, start, lines }
        }),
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

fn stored_line(entry: &Entry) -> Line {
    match &entry.kept {
        Kept::Stub { prefix, suffix } => Line::Stub {
            prefix: prefix.clone(),
            suffix: suffix.clone(),
            len: entry.len,
            digest: entry.digest,
        },
        Kept::Whole(bytes) => Line::Whole(bytes.clone()),
    }
}

/// Turns `op` into an append, reading what it refers to from `log`.
fn resolve(log: &MemoryLog, op: &LogOp) -> (StreamId, Append) {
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
                .map(|meta| stored_line(&log.read(meta.lsn, ReadLimit::entries(1)).unwrap()[0]))
                .collect();
            let mut append = Append::continuing(base, harness(1), lines);
            append.start = append.start.saturating_sub(*shift);
            (s, append)
        }
        LogOp::Stub {
            stream: s,
            line,
            prefix,
            suffix,
        } => {
            let s = stream(*s);
            let prefix = (*prefix).min(line.len());
            let suffix = (*suffix).min(line.len() - prefix);
            let stub = Line::Stub {
                prefix: Bytes::copy_from_slice(&line[..prefix]),
                suffix: Bytes::copy_from_slice(&line[line.len() - suffix..]),
                len: line.len() as u64,
                digest: Digest::of(line),
            };
            let append = Append::continuing(current(&s), harness(0), vec![stub]);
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
    }
}

fn outcome(result: Result<taipe_core::log::Appended, AppendError>) -> String {
    match result {
        Ok(appended) => format!("{appended:?}"),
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
}

#[derive(Clone, Debug)]
enum IndexOp {
    /// Applies one batch: per entry after the position, its docs.
    Apply(Vec<Vec<DocSpec>>),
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
    )
        .prop_map(|(key, kind, call, tool, text)| DocSpec {
            key,
            kind,
            call,
            tool,
            text,
        })
}

fn index_op() -> impl Strategy<Value = IndexOp> {
    prop_oneof![
        6 => prop::collection::vec(prop::collection::vec(doc_spec(), 0..4), 0..6)
            .prop_map(IndexOp::Apply),
        2 => (0..5u64).prop_map(IndexOp::Rewind),
        1 => (1..3u32).prop_map(IndexOp::Reset),
    ]
}

fn doc(lsn: Lsn, n: u32, spec: &DocSpec) -> Doc {
    let key = if spec.key < 36 {
        DocKey::Record(format!("k{}", spec.key))
    } else {
        DocKey::Line {
            stream: stream(usize::from(spec.key - 36) % STREAMS.len()),
            digest: Digest::of(&[spec.key]),
        }
    };
    Doc {
        id: DocId { lsn, n },
        key,
        ts: Some(taipe_core::index::Timestamp(i64::from(spec.key))),
        session: None,
        agent: None,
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

fn checkpoint(lsn: u64) -> Checkpoint {
    Checkpoint {
        lsn: Lsn(lsn),
        topic_chain: Digest::of(&lsn.to_le_bytes()),
    }
}

fn header(parsers: u32) -> Header {
    Header {
        seed: Digest::of(b"seed"),
        parsers,
    }
}

fn run_index(index: &mut dyn IndexWrite, op: &IndexOp) {
    match op {
        IndexOp::Apply(entries) => {
            let position = index.position().unwrap().lsn;
            let mut docs = Vec::new();
            for (i, specs) in (1..).zip(entries) {
                let lsn = Lsn(position.0 + i);
                docs.extend((0..).zip(specs).map(|(n, spec)| doc(lsn, n, spec)));
            }
            let upto = position.0 + entries.len().max(1) as u64;
            index
                .apply(Batch {
                    docs: docs.iter().map(Doc::view).collect(),
                    chains: (position.0 + 1..=upto)
                        .map(|lsn| checkpoint(lsn).topic_chain)
                        .collect(),
                })
                .unwrap();
        }
        IndexOp::Rewind(back) => {
            let position = index.position().unwrap().lsn;
            let to = index
                .checkpoint_at_or_before(Lsn(position.0.saturating_sub(*back)))
                .unwrap()
                .lsn;
            index.rewind(to).unwrap();
        }
        IndexOp::Reset(parsers) => index.reset(header(*parsers)).unwrap(),
    }
}

fn index_state(index: &dyn IndexWrite) -> (Option<Header>, Checkpoint, Vec<Doc>) {
    (
        index.header().unwrap(),
        index.position().unwrap(),
        index.scan(None, Lsn::MAX, usize::MAX).unwrap(),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn sqlite_log_matches_memory_log(ops in prop::collection::vec(log_op(), 0..40)) {
        let mut memory = MemoryLog::new(TopicId([9; 16]));
        let mut sqlite = SqliteLog::create_in_memory(TopicId([9; 16])).unwrap();
        for op in &ops {
            let (stream, append) = resolve(&memory, op);
            let expected = outcome(memory.append(&stream, append.clone(), &RedactSecret));
            prop_assert_eq!(
                expected,
                outcome(sqlite.append(&stream, append, &RedactSecret)),
                "{:?}",
                op
            );
        }

        prop_assert_eq!(unchained(&memory), unchained(&sqlite));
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
        let mut sqlite = SqliteIndex::open_in_memory().unwrap();
        run_index(&mut memory, &IndexOp::Reset(1));
        run_index(&mut sqlite, &IndexOp::Reset(1));
        for op in &ops {
            run_index(&mut memory, op);
            run_index(&mut sqlite, op);
            prop_assert_eq!(index_state(&memory), index_state(&sqlite), "{:?}", op);
        }
    }
}
