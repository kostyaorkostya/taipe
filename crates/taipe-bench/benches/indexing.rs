//! Indexing throughput: parsing alone, loading a log, and indexing a log
//! into a fresh index the way the indexer does. Runs on mimalloc, as the
//! server does, with divan counting allocations.
//!
//! `cargo bench -p taipe-bench`; set `TAIPE_CORPUS` to use real transcripts.

#![allow(
    clippy::unwrap_used,
    clippy::cast_precision_loss,
    reason = "benchmark setup fails loudly; sizes are printed approximately"
)]

use std::path::PathBuf;
use std::sync::LazyLock;

use divan::counter::BytesCount;
use divan::{AllocProfiler, Bencher};
use taipe_bench::Corpus;
use taipe_core::log::TopicId;
use taipe_sqlite::{SqliteIndex, SqliteLog, SqliteReader};
use tempfile::TempDir;

#[global_allocator]
static ALLOC: AllocProfiler<mimalloc::MiMalloc> = AllocProfiler::new(mimalloc::MiMalloc);

/// Lines in the synthetic corpus: about 20 MB, a few busy days of sessions.
const SYNTHETIC_LINES: usize = 6000;

static CORPUS: LazyLock<Corpus> = LazyLock::new(|| Corpus::from_env_or_synthetic(SYNTHETIC_LINES));

/// A log holding the corpus, made once for the benchmarks that read it.
static LOG: LazyLock<(TempDir, PathBuf)> = LazyLock::new(|| {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("topic.sqlite");
    CORPUS.load(&mut SqliteLog::create(&path, TopicId([1; 16])).unwrap());
    (dir, path)
});

fn main() {
    eprintln!(
        "corpus: {} lines, {:.1} MB",
        CORPUS.lines(),
        CORPUS.bytes() as f64 / 1e6
    );
    divan::main();
}

#[divan::bench]
fn parse(bencher: Bencher) {
    let parsers = taipe_parsers::parsers(1 << 20);
    let entries = CORPUS.entries();
    bencher
        .counter(BytesCount::new(CORPUS.bytes()))
        .bench_local(|| taipe_bench::parse_all(&parsers, &entries));
}

#[divan::bench(sample_count = 10)]
fn load(bencher: Bencher) {
    bencher
        .counter(BytesCount::new(CORPUS.bytes()))
        .with_inputs(|| TempDir::new().unwrap())
        .bench_local_values(|dir| {
            CORPUS.load(
                &mut SqliteLog::create(dir.path().join("topic.sqlite"), TopicId([1; 16])).unwrap(),
            );
            dir
        });
}

#[divan::bench(sample_count = 10)]
fn index(bencher: Bencher) {
    let parsers = taipe_parsers::parsers(1 << 20);
    let log = SqliteReader::open(&LOG.1).unwrap();
    bencher
        .counter(BytesCount::new(CORPUS.bytes()))
        .with_inputs(|| {
            let dir = TempDir::new().unwrap();
            let mut index = SqliteIndex::open(dir.path().join("index.sqlite"), 1 << 20).unwrap();
            taipe_bench::reset(&parsers, &log, &mut index);
            (dir, index)
        })
        .bench_local_values(|(dir, mut index)| {
            taipe_bench::index_all(&parsers, &log, &mut index);
            (dir, index)
        });
}
