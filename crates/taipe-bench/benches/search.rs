//! Search latency over an indexed corpus, on the read-only connection the
//! query server uses, with `GrepSearch` over the same index as the baseline.
//! Runs on mimalloc with divan counting Rust allocations; SQLite's own
//! memory is not counted.
//!
//! Terms are picked from the corpus by how many docs hold them, so that the
//! same benchmark means the same thing on any corpus.
//!
//! `cargo bench -p taipe-bench --bench search`; set `TAIPE_CORPUS` to use
//! real transcripts, or `TAIPE_SYNTHETIC_LINES` to scale the synthetic ones.

#![allow(
    clippy::unwrap_used,
    clippy::cast_precision_loss,
    reason = "benchmark setup fails loudly; sizes are printed approximately"
)]

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::LazyLock;

use divan::{AllocProfiler, Bencher};
use taipe_bench::Corpus;
use taipe_core::index::{HandlePrefix, IndexRead, Kind, SessionHandle};
use taipe_core::log::{Lsn, TopicId};
use taipe_core::search::{
    Collapse, Counts, Filter, GrepSearch, Interrupt, Order, PlainSeal, Query, SealedCursor, Search,
};
use taipe_sqlite::{SqliteIndex, SqliteIndexReader, SqliteLog, SqliteReader};
use tempfile::TempDir;

#[global_allocator]
static ALLOC: AllocProfiler<mimalloc::MiMalloc> = AllocProfiler::new(mimalloc::MiMalloc);

const SYNTHETIC_LINES: usize = 6000;
/// How many pages the deep-page benchmarks skip.
const DEPTH: usize = 20;

/// The corpus, logged and indexed once into files the benchmarks read.
struct Indexed {
    _dir: TempDir,
    index: PathBuf,
    terms: Terms,
    session: SessionHandle,
}

/// Words of four characters or more, by how many docs hold them.
struct Terms {
    common: (String, usize),
    medium: (String, usize),
    rare: (String, usize),
}

static INDEXED: LazyLock<Indexed> = LazyLock::new(|| {
    let corpus = std::env::var("TAIPE_SYNTHETIC_LINES").map_or_else(
        |_| Corpus::from_env_or_synthetic(SYNTHETIC_LINES),
        |lines| Corpus::synthetic(lines.parse().unwrap(), NonZeroU64::MIN),
    );
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("topic.sqlite");
    let index = dir.path().join("topic.index.sqlite");
    corpus.load(&mut SqliteLog::create(&log, TopicId([1; 16])).unwrap());
    let reader = SqliteReader::open(&log).unwrap();
    let mut writer = SqliteIndex::open(&index, 1 << 20).unwrap();
    let parsers = taipe_parsers::parsers(1 << 20);
    taipe_bench::reset(&parsers, &reader, &mut writer);
    let docs = taipe_bench::index_all(&parsers, &reader, &mut writer);
    let (terms, session) = survey(&writer);
    eprintln!(
        "corpus: {} lines, {:.1} MB, {docs} docs; index {:.1} MB",
        corpus.lines(),
        corpus.bytes() as f64 / 1e6,
        std::fs::metadata(&index).unwrap().len() as f64 / 1e6,
    );
    for (name, (term, df)) in [
        ("common", &terms.common),
        ("medium", &terms.medium),
        ("rare", &terms.rare),
    ] {
        eprintln!("{name} term: {term:?} in {df} docs");
    }
    eprintln!("session: {}", digits(session));
    Indexed {
        _dir: dir,
        index,

        terms,
        session,
    }
});

/// Picks the terms and the session with the most docs.
fn survey(index: &dyn IndexRead) -> (Terms, SessionHandle) {
    let mut df: HashMap<String, usize> = HashMap::new();
    let mut sessions: HashMap<SessionHandle, usize> = HashMap::new();
    let mut docs = 0;
    let mut after = None;
    loop {
        let batch = index.scan(after, Lsn::MAX, 4096).unwrap();
        let Some(last) = batch.last() else { break };
        after = Some(last.id);
        for doc in &batch {
            docs += 1;
            if let Some(session) = doc.session {
                *sessions.entry(session).or_default() += 1;
            }
            let words: HashSet<String> = doc
                .text
                .split(|c: char| !c.is_alphanumeric())
                .filter(|word| word.chars().count() >= 4)
                .map(str::to_lowercase)
                .collect();
            for word in words {
                *df.entry(word).or_default() += 1;
            }
        }
    }
    let mut words: Vec<(String, usize)> = df.into_iter().collect();
    words.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let near = |target: usize| {
        words
            .iter()
            .min_by_key(|(_, df)| df.abs_diff(target))
            .unwrap()
            .clone()
    };
    let terms = Terms {
        common: words[0].clone(),
        medium: near(docs / 100),
        rare: near(3),
    };
    let session = sessions.into_iter().max_by_key(|&(_, n)| n).unwrap().0;
    (terms, session)
}

fn main() {
    LazyLock::force(&INDEXED);
    divan::main();
}

fn reader() -> SqliteIndexReader {
    SqliteIndexReader::open(&INDEXED.index, 1 << 20).unwrap()
}

fn terms(name: &str) -> Vec<String> {
    let terms = &INDEXED.terms;
    match name {
        "common" => vec![terms.common.0.clone()],
        "medium" => vec![terms.medium.0.clone()],
        "rare" => vec![terms.rare.0.clone()],
        "common+medium" => vec![terms.common.0.clone(), terms.medium.0.clone()],
        _ => unreachable!("{name}"),
    }
}

const TERMS: [&str; 4] = ["common", "medium", "rare", "common+medium"];

fn bench(bencher: Bencher, search: &dyn Search, query: &Query) {
    bencher.bench_local(|| {
        search
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap()
    });
}

/// Returns `query` with the cursor of its page [`DEPTH`] pages in.
fn deep(search: &dyn Search, mut query: Query) -> Query {
    for _ in 0..DEPTH {
        let next: Option<SealedCursor> = search
            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap()
            .next;
        let Some(next) = next else { break };
        query.after = Some(next);
    }
    query
}

#[divan::bench(args = TERMS)]
fn relevance(bencher: Bencher, name: &str) {
    let query = Query {
        terms: terms(name),
        ..Query::default()
    };
    bench(bencher, &reader(), &query);
}

#[divan::bench(args = TERMS)]
fn newest_with_terms(bencher: Bencher, name: &str) {
    let query = Query {
        terms: terms(name),
        order: Order::Newest,
        ..Query::default()
    };
    bench(bencher, &reader(), &query);
}

#[divan::bench(args = ["common", "rare"])]
fn relevance_deep_page(bencher: Bencher, name: &str) {
    let reader = reader();
    let query = deep(
        &reader,
        Query {
            terms: terms(name),
            ..Query::default()
        },
    );
    bench(bencher, &reader, &query);
}

#[divan::bench(args = ["first", "deep"])]
fn newest(bencher: Bencher, page: &str) {
    let reader = reader();
    let mut query = Query {
        order: Order::Newest,
        ..Query::default()
    };
    if page == "deep" {
        query = deep(&reader, query);
    }
    bench(bencher, &reader, &query);
}

#[divan::bench(args = ["first", "deep"])]
fn sessions(bencher: Bencher, page: &str) {
    let reader = reader();
    let mut query = Query {
        order: Order::Newest,
        collapse: Some(Collapse::Session),
        ..Query::default()
    };
    if page == "deep" {
        query = deep(&reader, query);
    }
    bench(bencher, &reader, &query);
}

fn digits(session: SessionHandle) -> String {
    session.0.iter().fold(String::new(), |mut digits, byte| {
        let _ = write!(digits, "{byte:02x}");
        digits
    })
}

/// Returns the whole of `session`'s handle, as a search names it.
fn whole(session: SessionHandle) -> HandlePrefix {
    digits(session).parse().unwrap()
}

#[divan::bench]
fn session(bencher: Bencher) {
    let query = Query {
        order: Order::Oldest,
        filter: Filter {
            sessions: vec![whole(INDEXED.session)],
            ..Filter::default()
        },
        ..Query::default()
    };
    bench(bencher, &reader(), &query);
}

#[divan::bench(args = ["common", "rare"])]
fn tool_outputs(bencher: Bencher, name: &str) {
    let query = Query {
        terms: terms(name),
        filter: Filter {
            kinds: vec![Kind::ToolOutput],
            ..Filter::default()
        },
        ..Query::default()
    };
    bench(bencher, &reader(), &query);
}

#[divan::bench(args = ["common", "rare"], sample_count = 10)]
fn grep_relevance(bencher: Bencher, name: &str) {
    let query = Query {
        terms: terms(name),
        ..Query::default()
    };
    bench(bencher, &GrepSearch::new(reader()), &query);
}
