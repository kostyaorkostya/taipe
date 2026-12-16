//! Runs generated searches against [`GrepSearch`] over the in-memory index
//! and against the SQLite index, and requires the same pages from both.

use proptest::prelude::*;
use taipe_core::index::conformance::{CROWDED, HEADER, Parsed, ParsedLink, apply_links, harness};
use taipe_core::index::{
    DocId, DocKey, HandlePrefix, IndexWrite, Kind, MemoryIndex, SessionHandle, Timestamp,
    VariantArray,
};
use taipe_core::log::Lsn;
use taipe_core::search::{
    Collapse, Counts, Filter, GrepSearch, Interrupt, Order, Page, PlainSeal, Query, Search,
    SearchError,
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
/// The first two share the first 8 digits of their handles
/// ([`CROWDED`]), so that a prefix can name both.
const SESSIONS: [&str; 3] = [CROWDED[0], CROWDED[1], "s2"];
/// Sessions a search names: each of [`SESSIONS`] and one no doc has, by
/// their place, with how many digits of their handle the search gives.
const PREFIXES: [(usize, usize); 16] = [
    (0, 32),
    (0, 8),
    (0, 2),
    (0, 1),
    (1, 32),
    (1, 8),
    (1, 2),
    (1, 1),
    (2, 32),
    (2, 8),
    (2, 2),
    (2, 1),
    (3, 32),
    (3, 8),
    (3, 2),
    (3, 1),
];
const TOOLS: [&str; 2] = ["Bash", "Read"];
const KINDS: &[Kind] = Kind::VARIANTS;

#[derive(Clone, Debug)]
struct DocSpec {
    words: Vec<usize>,
    ts: Option<i64>,
    session: Option<usize>,
    kind: usize,
    tool: Option<usize>,
    key: u8,
}

/// A parent link an entry states, from one of [`LINKED`] to another, by
/// their places.
#[derive(Clone, Debug)]
struct LinkSpec {
    child: usize,
    parent: usize,
}

/// The sessions links join: each of [`SESSIONS`], and one no doc has.
const LINKED: [&str; 4] = [SESSIONS[0], SESSIONS[1], SESSIONS[2], "no doc's"];

#[derive(Clone, Debug)]
enum Op {
    /// Applies one batch: per entry after the position, its docs and the
    /// links it states.
    Apply(Vec<(Vec<DocSpec>, Vec<LinkSpec>)>),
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

fn link_spec() -> impl Strategy<Value = LinkSpec> {
    (0..LINKED.len(), 0..LINKED.len()).prop_map(|(child, parent)| LinkSpec { child, parent })
}

fn entry() -> impl Strategy<Value = (Vec<DocSpec>, Vec<LinkSpec>)> {
    (
        prop::collection::vec(doc_spec(), 0..3),
        prop::collection::vec(link_spec(), 0..2),
    )
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        5 => prop::collection::vec(entry(), 1..6).prop_map(Op::Apply),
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
        sometimes(&PREFIXES, 2),
        sometimes(&PREFIXES, 1),
        sometimes(KINDS, 3),
        sometimes(&TOOLS, 1),
    )
        .prop_map(|(time, sessions, exclude_sessions, kinds, tools)| Filter {
            time: time.map(|(start, len)| Timestamp(start)..Timestamp(start + len)),
            sessions: sessions.into_iter().map(prefix).collect(),
            exclude_sessions: exclude_sessions.into_iter().map(prefix).collect(),
            kinds,
            tools: tools.into_iter().map(str::to_owned).collect(),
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
    )
        .prop_map(|(terms, exclude, filter, order, collapse, limit)| Query {
            terms: terms.into_iter().map(str::to_owned).collect(),
            exclude: exclude.into_iter().map(str::to_owned).collect(),
            filter,
            order,
            collapse,
            limit,
            after: None,
        })
}

fn prefix((session, digits): (usize, usize)) -> HandlePrefix {
    let name = SESSIONS.get(session).copied().unwrap_or("no doc's");
    let handle = SessionHandle::derive(HEADER.topic, &harness(), name);
    hex::encode(handle.0)[..digits].parse().unwrap()
}

fn doc(lsn: Lsn, n: u32, spec: &DocSpec) -> Parsed {
    Parsed {
        id: DocId { lsn, n },
        key: DocKey::Record(format!("k{}", spec.key)),
        ts: spec.ts.map(Timestamp),
        harness: harness(),
        session: spec.session.map(|session| SESSIONS[session].to_owned()),
        main: spec
            .session
            .filter(|_| spec.key.is_multiple_of(3))
            .map(|session| SESSIONS[(session + 1) % SESSIONS.len()].to_owned()),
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
            let mut links = Vec::new();
            for (i, (specs, link_specs)) in (1..).zip(entries) {
                let lsn = Lsn(position.0 + i);
                docs.extend((0..).zip(specs).map(|(n, spec)| doc(lsn, n, spec)));
                links.extend(link_specs.iter().map(|spec| ParsedLink {
                    lsn,
                    harness: harness(),
                    child: LINKED[spec.child].to_owned(),
                    parent: LINKED[spec.parent].to_owned(),
                }));
            }
            apply_links(index, position.0 + entries.len() as u64, docs, links);
        }
        Op::Rewind(back) => index.rewind(Lsn(position.0.saturating_sub(*back))).unwrap(),
    }
}

/// Follows `query` page by page, returning every page, or the error.
fn pages(index: &dyn Search, query: &Query) -> Result<Vec<Page>, String> {
    let mut query = query.clone();
    let mut pages = Vec::new();
    loop {
        match index.search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default()) {
            Ok(page) => {
                let next = page.next.clone();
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
        let mut sqlite = SqliteIndex::open_in_memory(1 << 20).unwrap();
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
