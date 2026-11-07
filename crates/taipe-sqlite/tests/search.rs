//! Runs generated searches against [`GrepSearch`] over the in-memory index
//! and against the SQLite index, and requires the same pages from both.

use proptest::prelude::*;
use taipe_core::index::conformance::{HEADER, apply, checkpoint};
use taipe_core::index::{Doc, DocId, DocKey, IndexWrite, Kind, MemoryIndex, SessionId, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::search::{
    Collapse, EntryRef, Filter, GrepSearch, Interrupt, Order, Page, Query, Search, SearchError,
};
use taipe_sqlite::SqliteIndex;

const WORDS: [&str; 12] = [
    "abc", "ABC", "bcd", "x", "y", "\"q\"", "ẞ", "ß", "\u{212A}", "k", "é", "İ",
];
const TERMS: [&str; 10] = [
    "abc",
    "BCD",
    "c x",
    "x y",
    "\"q\"",
    "ẞab",
    "\u{212A}k",
    "ab",
    "é",
    "kk",
];
const SESSIONS: [&str; 3] = ["s0", "s1", "s2"];
const TOOLS: [&str; 2] = ["Bash", "Read"];
const KINDS: [Kind; 6] = [
    Kind::Prompt,
    Kind::Response,
    Kind::ToolCall,
    Kind::ToolOutput,
    Kind::Thinking,
    Kind::Other,
];

#[derive(Clone, Debug)]
struct DocSpec {
    words: Vec<usize>,
    ts: Option<i64>,
    session: Option<usize>,
    kind: usize,
    tool: Option<usize>,
    key: u8,
}

#[derive(Clone, Debug)]
enum Op {
    /// Applies one batch: per entry after the position, its docs.
    Apply(Vec<Vec<DocSpec>>),
    /// Rewinds `back` LSNs behind the position.
    Rewind(u64),
}

fn text(words: &[usize]) -> String {
    words
        .iter()
        .map(|&word| WORDS[word])
        .collect::<Vec<_>>()
        .join(" ")
}

fn doc_spec() -> impl Strategy<Value = DocSpec> {
    (
        prop::collection::vec(0..WORDS.len(), 1..8),
        prop::option::weighted(0.8, -2..6i64),
        prop::option::of(0..SESSIONS.len()),
        0..KINDS.len(),
        prop::option::of(0..TOOLS.len()),
        0..30u8,
    )
        .prop_map(|(words, ts, session, kind, tool, key)| DocSpec {
            words,
            ts,
            session,
            kind,
            tool,
            key,
        })
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        5 => prop::collection::vec(prop::collection::vec(doc_spec(), 0..3), 1..6).prop_map(Op::Apply),
        1 => (0..4u64).prop_map(Op::Rewind),
    ]
}

fn subset<T: Clone + std::fmt::Debug>(
    items: &'static [T],
    max: usize,
) -> impl Strategy<Value = Vec<T>> {
    prop::sample::subsequence(items, 0..=max.min(items.len()))
}

/// Usually nothing, so that the parts of a query rarely narrow it all at once.
fn sometimes<T: Clone + std::fmt::Debug>(
    items: &'static [T],
    max: usize,
) -> impl Strategy<Value = Vec<T>> {
    prop_oneof![3 => Just(Vec::new()), 1 => subset(items, max)]
}

fn query() -> impl Strategy<Value = Query> {
    let filter = (
        prop::option::weighted(0.2, (-2..6i64, 0..5i64)),
        sometimes(&SESSIONS, 2),
        sometimes(&SESSIONS, 1),
        sometimes(&KINDS, 3),
        sometimes(&TOOLS, 1),
    )
        .prop_map(|(time, sessions, exclude_sessions, kinds, tools)| Filter {
            time: time.map(|(start, len)| Timestamp(start)..Timestamp(start + len)),
            sessions: sessions.into_iter().map(SessionId::from).collect(),
            exclude_sessions: exclude_sessions.into_iter().map(SessionId::from).collect(),
            kinds,
            tools: tools.into_iter().map(str::to_owned).collect(),
        });
    let exclude_entries = prop::collection::vec((0..14u64, any::<bool>()), 0..3).prop_map(|refs| {
        refs.into_iter()
            .map(|(lsn, held)| EntryRef {
                lsn: Lsn(lsn),
                topic_chain: if held {
                    checkpoint(lsn).topic_chain
                } else {
                    Digest::of(b"stale")
                },
            })
            .collect()
    });
    let exclude_texts = prop::collection::vec(prop::collection::vec(0..WORDS.len(), 0..3), 0..2)
        .prop_map(|texts| {
            texts
                .iter()
                .map(|words| Digest::of(text(words).as_bytes()))
                .collect()
        });
    (
        subset(&TERMS, 2),
        sometimes(&TERMS, 1),
        filter,
        prop::sample::select(vec![
            Order::Relevance,
            Order::Relevance,
            Order::Newest,
            Order::Oldest,
        ]),
        prop::option::of(Just(Collapse::Session)),
        1..5u16,
        exclude_entries,
        exclude_texts,
    )
        .prop_map(
            |(terms, exclude, filter, order, collapse, limit, exclude_entries, exclude_texts)| {
                Query {
                    terms: terms.into_iter().map(str::to_owned).collect(),
                    exclude: exclude.into_iter().map(str::to_owned).collect(),
                    filter,
                    order,
                    collapse,
                    limit,
                    after: None,
                    exclude_entries,
                    exclude_texts,
                }
            },
        )
}

fn doc(lsn: Lsn, n: u32, spec: &DocSpec) -> Doc {
    Doc {
        id: DocId { lsn, n },
        key: DocKey::Record(format!("k{}", spec.key)),
        ts: spec.ts.map(Timestamp),
        session: spec
            .session
            .map(|session| SessionId::from(SESSIONS[session])),
        agent: None,
        kind: KINDS[spec.kind],
        tool: spec.tool.map(|tool| TOOLS[tool].to_owned()),
        call: None,
        text: text(&spec.words),
        truncated: false,
    }
}

fn run(index: &mut dyn IndexWrite, op: &Op) {
    let position = index.position().unwrap().lsn;
    match op {
        Op::Apply(entries) => {
            let mut docs = Vec::new();
            for (i, specs) in (1..).zip(entries) {
                let lsn = Lsn(position.0 + i);
                docs.extend((0..).zip(specs).map(|(n, spec)| doc(lsn, n, spec)));
            }
            apply(index, position.0 + entries.len() as u64, docs);
        }
        Op::Rewind(back) => index.rewind(Lsn(position.0.saturating_sub(*back))).unwrap(),
    }
}

/// Follows `query` page by page, returning every page, or the error.
fn pages(index: &dyn Search, query: &Query) -> Result<Vec<Page>, String> {
    let mut query = query.clone();
    let mut pages = Vec::new();
    loop {
        match index.search(&query, &Interrupt::NEVER) {
            Ok(page) => {
                let next = page.next;
                pages.push(page);
                match next {
                    Some(next) => query.after = Some(next),
                    None => return Ok(pages),
                }
            }
            Err(SearchError::Storage(error)) => panic!("storage failed: {error}"),
            Err(error) => return Err(format!("{error:?}")),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    #[test]
    fn sqlite_search_matches_grep_search(
        ops in prop::collection::vec(op(), 1..8),
        queries in prop::collection::vec(query(), 1..6),
    ) {
        let mut grep = GrepSearch::new(MemoryIndex::new());
        let mut sqlite = SqliteIndex::open_in_memory().unwrap();
        grep.reset(HEADER).unwrap();
        sqlite.reset(HEADER).unwrap();
        for op in &ops {
            run(&mut grep, op);
            run(&mut sqlite, op);
        }
        for query in &queries {
            prop_assert_eq!(pages(&grep, query), pages(&sqlite, query), "{:?}", query);
        }
    }
}
