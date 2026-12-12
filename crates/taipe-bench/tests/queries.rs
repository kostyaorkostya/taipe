#![allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "a test")]

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::num::NonZeroU64;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde_json::Value;
use taipe_bench::{Corpus, QuerySet, SetQuery, Survey};
use taipe_core::index::conformance::Lines;
use taipe_core::index::{IndexRead, Parsers};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{Harness, Lsn, TopicId};
use taipe_core::search::{
    Counts, GrepSearch, Interrupt, Order, PlainSeal, Query, RELEVANCE_CAP, Search, fold,
};
use taipe_sqlite::{SqliteIndex, SqliteIndexReader, SqliteLog, SqliteReader};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-bench");
const TOPIC: TopicId = TopicId([1; 16]);
const LINE_CEILING: u64 = 1 << 20;

fn seed(seed: u64) -> NonZeroU64 {
    NonZeroU64::new(seed).unwrap()
}

/// Logs and indexes `lines` lines of the synthetic corpus of seed 1 under
/// `dir`, and returns the index's path.
fn synthetic(dir: &Path, lines: usize) -> PathBuf {
    indexed(dir, &Corpus::synthetic(lines, seed(1)))
}

/// Logs and indexes `corpus` under `dir`, and returns the index's path.
fn indexed(dir: &Path, corpus: &Corpus) -> PathBuf {
    let log = dir.join("topic.sqlite");
    let index = dir.join("topic.index.sqlite");
    corpus.load(&mut SqliteLog::create(&log, TOPIC).unwrap());
    let reader = SqliteReader::open(&log).unwrap();
    let mut writer = SqliteIndex::open(&index, LINE_CEILING).unwrap();
    let parsers = taipe_parsers::parsers(LINE_CEILING);
    taipe_bench::reset(&parsers, &reader, &mut writer);
    taipe_bench::index_all(&parsers, &reader, &mut writer);
    index
}

/// Logs and indexes `lines`, each a doc of the `lines` test harness, under
/// `dir`, and returns the index's path.
fn lines(dir: &Path, lines: &[String]) -> PathBuf {
    let log = dir.join("topic.sqlite");
    let index = dir.join("topic.index.sqlite");
    let mut writer = SqliteLog::create(&log, TOPIC).unwrap();
    for chunk in lines.chunks(100) {
        let chunk: Vec<String> = chunk.iter().map(|line| format!("{line}\n")).collect();
        push(&mut writer, &stream(1, "a"), "lines", &chunk);
    }
    let reader = SqliteReader::open(&log).unwrap();
    let mut writer = SqliteIndex::open(&index, LINE_CEILING).unwrap();
    let parsers = Parsers::new(1, LINE_CEILING).with(Harness::from("lines"), Box::new(Lines));
    taipe_bench::reset(&parsers, &reader, &mut writer);
    taipe_bench::index_all(&parsers, &reader, &mut writer);
    index
}

fn reader(index: &Path) -> SqliteIndexReader {
    SqliteIndexReader::open(index, LINE_CEILING).unwrap()
}

fn draw(index: &Path, seed: NonZeroU64, per_cell: usize) -> QuerySet {
    QuerySet::draw(&Survey::of(&reader(index)).unwrap(), seed, per_cell)
}

/// Returns the candidates `search` takes for `query`'s first page and the
/// hits on it.
fn first_page(search: &dyn Search, query: &Query) -> (u64, usize) {
    let counts = Counts::default();
    let page = search
        .search(query, &PlainSeal, &Interrupt::NEVER, &counts)
        .unwrap();
    (counts.candidates(), page.hits.len())
}

/// Returns the hits of every page of `query`, following its cursor.
fn every_hit(search: &dyn Search, query: &Query) -> u64 {
    let mut query = Query {
        limit: 40,
        ..query.clone()
    };
    let mut hits = 0;
    loop {
        let page = search
            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap();
        hits += page.hits.len() as u64;
        let Some(next) = page.next else { return hits };
        query.after = Some(next);
    }
}

fn tagged(set: &QuerySet, tag: &str) -> usize {
    set.queries
        .iter()
        .filter(|query| query.tags.contains(&tag))
        .count()
}

#[test]
fn each_query_gets_the_candidates_and_first_page_a_search_finds() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    let set = draw(&index, seed(1), 3);
    for tag in [
        "span",
        "word-start",
        "mid-word",
        "near-miss",
        "absent",
        "order:newest",
        "order:oldest",
        "two-terms",
        "exclude",
    ] {
        assert!(tagged(&set, tag) > 0, "{tag}");
    }
    assert!(
        set.queries
            .iter()
            .any(|query| query.tags.contains(&"near-miss") && query.candidates > 0),
        "a near-miss whose trigrams occur"
    );

    let reader = reader(&index);
    for query in &set.queries {
        let limit = usize::from(query.limit);
        let found = first_page(&reader, &query.query());
        assert_eq!(
            found,
            (
                query.candidates,
                usize::try_from(query.hits).unwrap().min(limit)
            ),
            "{query:?}"
        );
    }
}

#[test]
fn each_query_records_the_hits_of_the_reference_search() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    let set = draw(&index, seed(2), 3);
    let grep = GrepSearch::new(reader(&index));
    let sqlite = reader(&index);
    for query in &set.queries {
        assert_eq!(every_hit(&grep, &query.query()), query.hits, "{query:?}");
        assert_eq!(every_hit(&sqlite, &query.query()), query.hits, "{query:?}");
    }
}

#[test]
fn each_span_is_text_of_a_doc_and_starts_where_its_tag_says() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    let set = draw(&index, seed(3), 3);
    let texts: Vec<String> = reader(&index)
        .scan(None, Lsn::MAX, 1 << 20)
        .unwrap()
        .into_iter()
        .map(|doc| doc.text.chars().map(fold).collect())
        .collect();
    let starts = |term: &str, word_start: bool| {
        texts.iter().any(|text| {
            text.match_indices(term).any(|(at, _)| {
                let after_word = text[..at]
                    .chars()
                    .next_back()
                    .is_some_and(char::is_alphanumeric);
                after_word != word_start
            })
        })
    };
    for query in set.queries.iter().filter(|query| query.tags[0] == "span") {
        let term = &query.terms[0];
        assert!(term.chars().next().unwrap().is_alphanumeric(), "{query:?}");
        assert!(!term.chars().any(char::is_control), "{query:?}");
        let word_start = query.tags[1] == "word-start";
        assert!(starts(term, word_start), "{query:?}");
        assert!(query.hits > 0, "{query:?}");
    }
    for query in set
        .queries
        .iter()
        .filter(|query| ["near-miss", "absent"].contains(&query.tags[0]))
    {
        assert_eq!(query.hits, 0, "{query:?}");
    }
}

#[test]
fn a_query_of_the_grid_carries_its_cell_and_a_variant_its_variant_alone() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    let set = draw(&index, seed(1), 3);
    let variants = ["order:newest", "order:oldest", "two-terms", "exclude"];
    for query in &set.queries {
        if variants.contains(&query.tags[0]) {
            assert_eq!(query.tags.len(), 1, "{query:?}");
            continue;
        }
        let [.., len, hits] = query.tags[..] else {
            panic!("{query:?}");
        };
        let chars = query.terms[0].chars().count();
        let (_, lengths) = QuerySet::LENGTHS
            .iter()
            .find(|(tag, _)| *tag == len)
            .unwrap();
        assert!(lengths.contains(&chars), "{query:?}");
        let (_, range) = QuerySet::HITS.iter().find(|(tag, _)| *tag == hits).unwrap();
        assert!(range.contains(&query.hits), "{query:?}");
        assert_eq!(
            query
                .tags
                .iter()
                .filter(|tag| tag.starts_with("hits:"))
                .count(),
            1,
            "{query:?}"
        );
    }
}

#[test]
fn no_two_queries_search_the_same_and_no_variant_repeats_its_term() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    for n in 1..=4 {
        let set = draw(&index, seed(n), 3);
        let mut seen = HashSet::new();
        for query in &set.queries {
            let sorted = |terms: &[String]| {
                let mut terms: Vec<String> = terms
                    .iter()
                    .map(|term| term.chars().map(fold).collect())
                    .collect();
                terms.sort_unstable();
                terms
            };
            let key = (sorted(&query.terms), sorted(&query.exclude), query.order);
            assert!(seen.insert(key), "{query:?}");
            if let [first, second] = &query.terms[..] {
                assert_ne!(first, second, "{query:?}");
            }
            if let [excluded] = &query.exclude[..] {
                assert_ne!(excluded, &query.terms[0], "{query:?}");
            }
        }
    }
}

#[test]
fn a_near_miss_some_doc_holds_or_with_a_control_character_is_refused() {
    let dir = TempDir::new().unwrap();
    let mut texts: Vec<String> = (10..40).map(|n| "a".repeat(n)).collect();
    texts.extend((10..40).map(|n| "b\t".repeat(n)));
    let index = lines(dir.path(), &texts);
    let set = draw(&index, seed(1), 3);
    assert_ne!(tagged(&set, "absent"), 0);
    assert_eq!(tagged(&set, "near-miss"), 0);
    for query in &set.queries {
        for term in query.terms.iter().chain(&query.exclude) {
            assert!(!term.chars().any(char::is_control), "{query:?}");
        }
    }
}

#[test]
fn a_variants_added_term_starts_a_word_of_a_doc_its_base_matches() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 400);
    let set = draw(&index, seed(1), 3);
    let texts: Vec<String> = reader(&index)
        .scan(None, Lsn::MAX, 1 << 20)
        .unwrap()
        .into_iter()
        .map(|doc| doc.text.chars().map(fold).collect())
        .collect();
    let mut added = 0;
    for query in &set.queries {
        let other = match query.tags[0] {
            "two-terms" => &query.terms[1],
            "exclude" => &query.exclude[0],
            _ => continue,
        };
        added += 1;
        let base = &query.terms[0];
        let starts = texts
            .iter()
            .filter(|text| text.contains(base.as_str()))
            .any(|text| {
                text.match_indices(other.as_str()).any(|(at, _)| {
                    !text[..at]
                        .chars()
                        .next_back()
                        .is_some_and(char::is_alphanumeric)
                })
            });
        assert!(starts, "{query:?}");
        assert!(other.chars().next().unwrap().is_alphanumeric(), "{query:?}");
    }
    assert_ne!(added, 0);
}

#[test]
fn one_seed_and_index_give_the_same_set() {
    let (a, b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (a, b) = (synthetic(a.path(), 200), synthetic(b.path(), 200));

    let set = draw(&a, seed(4), 2);
    assert_ne!(set.queries.len(), 0);
    assert_eq!(draw(&b, seed(4), 2), set);
    let other = draw(&a, seed(5), 2);
    assert_ne!(other.queries, set.queries);
}

#[test]
fn the_cells_left_short_are_reported() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 200);
    let per_cell = 50;
    let set = draw(&index, seed(6), per_cell);

    let mut held: HashMap<(&str, &str), usize> = HashMap::new();
    for query in &set.queries {
        let tagged = |prefix: &str| -> Vec<&str> {
            (query.tags.iter().copied())
                .filter(|tag| tag.starts_with(prefix))
                .collect()
        };
        if let [len] = tagged("len:")[..] {
            *held.entry((tagged("hits:")[0], len)).or_default() += 1;
        }
    }
    assert_eq!(
        set.cells.len(),
        QuerySet::HITS.len() * QuerySet::LENGTHS.len()
    );
    for cell in &set.cells {
        let queries = held.get(&(cell.hits, cell.len)).copied().unwrap_or(0);
        assert_eq!(cell.queries, queries, "{cell:?}");
        assert!(queries <= per_cell, "{cell:?}");
    }
    let unfilled: Vec<_> = set.unfilled().collect();
    assert_ne!(unfilled.len(), 0);
    assert!(unfilled.len() < set.cells.len());
    assert_eq!(
        unfilled,
        set.cells
            .iter()
            .filter(|cell| cell.queries < per_cell)
            .collect::<Vec<_>>()
    );
}

/// Each seed fills every cell to 8 only after more draws than the 2060 that
/// an attempt budget cut to `(64 * 8 + 3) * 4` allows: 50 docs hold the
/// spans of every cell, and the 1000 two-character docs hold no span.
#[test]
fn every_cell_fills_where_most_docs_are_too_short_for_a_span() {
    let dir = TempDir::new().unwrap();
    let symbol = |n: u32| char::from_digit(n % 36, 36).unwrap();
    let texts: Vec<String> = (1..=50u64)
        .map(|n| {
            let (a, b) = (
                n.wrapping_mul(0x9e37_79b9_7f4a_7c15),
                n.wrapping_mul(0xc2b2_ae3d_27d4_eb4f),
            );
            format!("the shared phrase that every doc of this index holds {a:016x}{b:016x}")
        })
        .chain((0..1000).map(|n| [symbol(n / 36), symbol(n)].iter().collect()))
        .collect();
    let index = lines(dir.path(), &texts);
    for n in 1..=4 {
        let set = draw(&index, seed(n), 8);
        assert_eq!(set.unfilled().count(), 0, "{:?}", set.cells);
        assert!(
            set.cells.iter().all(|cell| cell.queries == 8),
            "{:?}",
            set.cells
        );
        assert_eq!(
            set.queries
                .iter()
                .filter(|query| query.tags.len() > 1)
                .count(),
            96
        );
    }
}

#[test]
fn an_index_with_no_doc_leaves_every_cell_empty() {
    let dir = TempDir::new().unwrap();
    let index = lines(dir.path(), &[]);
    let set = draw(&index, seed(1), 2);
    assert_eq!(set.queries, []);
    assert_eq!(set.unfilled().count(), set.cells.len());
}

#[test]
fn candidates_stop_where_the_search_stops_taking_them() {
    let dir = TempDir::new().unwrap();
    let texts: Vec<String> = (0..2600)
        .map(|n| {
            if n % 7 == 0 {
                format!("eedle need {n}")
            } else {
                format!("Needle {n}")
            }
        })
        .collect();
    let index = lines(dir.path(), &texts);
    let survey = Survey::of(&reader(&index)).unwrap();
    let sqlite = reader(&index);
    for (order, limit) in [
        (Order::Relevance, 20),
        (Order::Newest, 20),
        (Order::Oldest, 5),
        (Order::Oldest, 40),
    ] {
        for exclude in [vec![], vec!["9".to_owned()]] {
            let query = Query {
                terms: vec!["needle".to_owned()],
                exclude,
                order,
                limit,
                ..Query::default()
            };
            let measured = survey.measure(&query);
            let (candidates, _) = first_page(&sqlite, &query);
            assert_eq!(measured.candidates, candidates, "{query:?}");
            assert_eq!(measured.hits, every_hit(&sqlite, &query), "{query:?}");
        }
    }
    let relevance = survey.measure(&Query {
        terms: vec!["needle".to_owned()],
        ..Query::default()
    });
    assert_eq!(relevance.hits, RELEVANCE_CAP as u64);
    assert!(relevance.candidates < 2600, "{relevance:?}");
    let newest = survey.measure(&Query {
        terms: vec!["needle".to_owned()],
        order: Order::Newest,
        ..Query::default()
    });
    assert_eq!(newest.hits, 2600 - 372);
    let absent = survey.measure(&Query {
        terms: vec!["needlex".to_owned()],
        ..Query::default()
    });
    assert_eq!((absent.hits, absent.candidates), (0, 0));
}

#[test]
fn time_orders_take_candidates_by_time_where_it_runs_against_the_doc_ids() {
    let dir = TempDir::new().unwrap();
    let mut corpus = Corpus::synthetic(400, seed(1));
    corpus.streams.reverse();
    let index = indexed(dir.path(), &corpus);
    let sqlite = reader(&index);
    let docs = sqlite.scan(None, Lsn::MAX, 1 << 20).unwrap();
    assert!(
        docs.windows(2).any(|pair| pair[0]
            .ts
            .is_some_and(|ts| pair[1].ts.is_some_and(|next| next < ts))),
        "times run against the doc ids"
    );
    let survey = Survey::of(&sqlite).unwrap();
    for term in ["cargo", "src/", "test", "the"] {
        for order in [Order::Newest, Order::Oldest] {
            let query = Query {
                terms: vec![term.to_owned()],
                order,
                limit: 5,
                ..Query::default()
            };
            let measured = survey.measure(&query);
            assert!(measured.hits > 5, "{query:?}");
            let (candidates, _) = first_page(&sqlite, &query);
            assert_eq!(measured.candidates, candidates, "{query:?}");
            assert_eq!(measured.hits, every_hit(&sqlite, &query), "{query:?}");
        }
    }
}

/// Runs the binary with `args` and returns its exit status and the start
/// of its standard error.
fn run(args: &[&OsStr]) -> (ExitStatus, String) {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.take(64 << 10).read_to_string(&mut text);
        let _ = send.send(text);
    });
    let Ok(stderr) = receive.recv_timeout(Duration::from_mins(1)) else {
        child.kill().unwrap();
        child.wait().unwrap();
        panic!("taipe-bench did not exit within a minute");
    };
    (child.wait().unwrap(), stderr)
}

#[test]
fn the_binary_writes_a_query_set_and_names_the_cells_left_short() {
    let dir = TempDir::new().unwrap();
    let index = synthetic(dir.path(), 200);
    let file = dir.path().join("queries.jsonl");
    let args: [&OsStr; 7] = [
        "queries".as_ref(),
        index.as_ref(),
        file.as_ref(),
        "--seed".as_ref(),
        "7".as_ref(),
        "--per-cell".as_ref(),
        "2".as_ref(),
    ];

    let (status, stderr) = run(&args);
    assert!(status.success(), "{status}: {stderr}");
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let set = draw(&index, seed(7), 2);
    let lines: Vec<Value> = fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), set.queries.len());
    for (line, query) in lines.iter().zip(&set.queries) {
        assert_eq!(line, &serde_json::to_value(query).unwrap());
        assert_eq!(line["id"], query.id);
        assert_eq!(line["order"], query.order.name());
    }
    assert_eq!(lines[0]["id"], 1);
    let short: Vec<String> = set
        .unfilled()
        .map(|cell| format!("{} {}: {} of 2", cell.hits, cell.len, cell.queries))
        .collect();
    assert_eq!(stderr.lines().collect::<Vec<_>>(), short);

    let (status, stderr) = run(&args);
    assert_eq!(status.code(), Some(1));
    assert!(stderr.starts_with(&file.display().to_string()), "{stderr}");
}

#[test]
fn the_binary_names_an_index_it_cannot_open() {
    let dir = TempDir::new().unwrap();
    let index = dir.path().join("missing.sqlite");
    let (status, stderr) = run(&[
        "queries".as_ref(),
        index.as_ref(),
        dir.path().join("queries.jsonl").as_ref(),
        "--seed".as_ref(),
        "1".as_ref(),
        "--per-cell".as_ref(),
        "1".as_ref(),
    ]);
    assert_eq!(status.code(), Some(1));
    assert!(stderr.starts_with(&index.display().to_string()), "{stderr}");
    assert!(!dir.path().join("queries.jsonl").exists());
}

fn damaging(index: &Path) -> rusqlite::Connection {
    let damaging = rusqlite::Connection::open(index).unwrap();
    // Connections in one process share the WAL index the first one mapped,
    // and a reader maps it read-only: reading first maps it writable.
    damaging.execute_batch("SELECT count(*) FROM docs").unwrap();
    damaging
}

#[test]
fn a_survey_fails_with_a_read_that_fails_after_the_index_opened() {
    let texts: Vec<String> = (0..10).map(|n| format!("line {n}")).collect();
    for (sql, position, error) in [
        (
            "DROP TABLE checkpoints",
            false,
            "no such table: checkpoints",
        ),
        ("UPDATE docs SET codec = 7", true, "out of range"),
    ] {
        let dir = TempDir::new().unwrap();
        let index = lines(dir.path(), &texts);
        let damaging = damaging(&index);
        let reader = reader(&index);
        assert!(reader.position().is_ok());
        damaging.execute_batch(sql).unwrap();
        assert_eq!(reader.position().is_ok(), position, "{sql}");
        let failed = Survey::of(&reader).err().unwrap();
        assert!(failed.to_string().contains(error), "{sql}: {failed}");
    }
}

#[test]
fn a_build_names_an_index_whose_docs_cannot_be_read() {
    let dir = TempDir::new().unwrap();
    let index = lines(dir.path(), &["line".to_owned()]);
    let damaging = damaging(&index);
    damaging.execute_batch("UPDATE docs SET codec = 7").unwrap();
    let file = dir.path().join("queries.jsonl");
    let failed = QuerySet::build(&index, &file, seed(1), 1, LINE_CEILING).unwrap_err();
    drop(damaging);
    let failed = failed.to_string();
    assert!(
        failed.starts_with(&format!("{}: ", index.display())),
        "{failed}"
    );
    assert!(failed.contains("out of range"), "{failed}");
    assert!(!file.exists());
}

#[test]
fn a_set_query_searches_with_its_limit() {
    let query = SetQuery {
        id: 1,
        terms: vec!["abc".to_owned()],
        exclude: vec!["def".to_owned()],
        order: Order::Oldest,
        limit: 7,
        tags: vec!["order:oldest"],
        hits: 9,
        candidates: 12,
    };
    assert_eq!(
        query.query(),
        Query {
            terms: vec!["abc".to_owned()],
            exclude: vec!["def".to_owned()],
            order: Order::Oldest,
            limit: 7,
            ..Query::default()
        }
    );
}

#[test]
fn reading_a_query_set_names_the_file_and_what_is_wrong_with_it() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("missing.jsonl");
    let failed = QuerySet::searches(&missing).unwrap_err();
    assert_eq!(failed.kind(), std::io::ErrorKind::NotFound, "{failed}");
    assert!(
        failed
            .to_string()
            .starts_with(&format!("{}: ", missing.display())),
        "{failed}"
    );

    let line = |order: &str| {
        format!(
            r#"{{"id":1,"terms":["abc"],"exclude":[],"order":{order},"limit":20,"tags":[],"hits":0,"candidates":0}}"#
        )
        .into_bytes()
    };
    let file = dir.path().join("queries.jsonl");
    fs::write(&file, [line(r#""newest""#), b"\n".to_vec()].concat()).unwrap();
    assert_eq!(QuerySet::searches(&file).unwrap().len(), 1);
    for (second, said) in [
        (
            line("1"),
            "line 2: invalid type: integer `1`, expected a string",
        ),
        (vec![0xff], "stream did not contain valid UTF-8"),
    ] {
        fs::write(
            &file,
            [line(r#""newest""#), b"\n".to_vec(), second, b"\n".to_vec()].concat(),
        )
        .unwrap();
        let failed = QuerySet::searches(&file).unwrap_err();
        assert_eq!(failed.kind(), std::io::ErrorKind::InvalidData, "{failed}");
        let failed = failed.to_string();
        assert!(
            failed.starts_with(&format!("{}: ", file.display())),
            "{failed}"
        );
        assert!(failed.contains(said), "{said}: {failed}");
    }
}
