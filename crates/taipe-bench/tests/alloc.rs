//! Counts the heap allocations appending makes once the redaction rules are
//! warm: the chain check and redaction alone, then whole appends to an
//! in-memory log. Runs on the synthetic corpus, or on the transcripts
//! `TAIPE_CORPUS` names: `cargo test -p taipe-bench --release --test alloc --
//! --nocapture`. Set `TAIPE_DHAT_FILE` to write a profile for `dh_view`. dhat
//! allows one profiler per process, so this file holds one test, and it sees
//! only Rust's allocator: SQLite and zstd allocate through libc.

#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::cast_precision_loss,
    reason = "a report, not a check"
)]

use std::hint::black_box;

use bytes::Bytes;
use serde::Deserialize;
use taipe_bench::Corpus;
use taipe_core::log::conformance::APPENDED;
use taipe_core::log::stub::Prover;
use taipe_core::log::{
    Append, Digest, Harness, IdentityId, Line, LogWrite, Redact, StreamId, TopicId, Unredacted,
};
use taipe_redact::{RedactionRules, Rule};
use taipe_sqlite::SqliteLog;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const SYNTHETIC_LINES: usize = 6000;

const CEILING: usize = 1 << 20;

/// Lines per append, as a collector might batch them.
const BATCH: usize = 16;

#[derive(Deserialize)]
struct Config {
    rules: Vec<Rule>,
}

fn line(bytes: &[u8]) -> Line {
    if bytes.len() <= CEILING {
        return Line::Whole(Bytes::copy_from_slice(bytes));
    }
    let mut prover = Prover::new(CEILING as u64);
    prover.update(bytes);
    Line::Stub(prover.finish().unwrap())
}

/// Returns each stream and the appends that send it.
fn streams(corpus: &Corpus) -> Vec<(StreamId, Vec<Append>)> {
    corpus
        .streams
        .iter()
        .map(|(path, lines)| {
            let mut start = 0;
            let mut before = Digest::EMPTY_CHAIN;
            let appends = lines
                .chunks(BATCH)
                .map(|chunk| {
                    let lines: Vec<Line> = chunk.iter().map(|bytes| line(bytes)).collect();
                    let after = before.link_lines(lines.iter().map(Line::digest));
                    let append = Append {
                        harness: Harness::from(taipe_parsers::CLAUDE_CODE),
                        generation: 0,
                        start,
                        before,
                        after,
                        lines,
                    };
                    start += chunk.iter().map(|bytes| bytes.len() as u64).sum::<u64>();
                    before = after;
                    append
                })
                .collect();
            (StreamId::new(IdentityId([1; 16]), path.clone()), appends)
        })
        .collect()
}

fn measure(name: &str, lines: usize, bytes: usize, run: impl FnOnce()) {
    let before = dhat::HeapStats::get();
    run();
    let after = dhat::HeapStats::get();
    let blocks = after.total_blocks - before.total_blocks;
    let allocated = after.total_bytes - before.total_bytes;
    eprintln!(
        "{name}: {blocks} allocations ({:.2} per line), {allocated} bytes ({:.3} per byte of line)",
        blocks as f64 / lines as f64,
        allocated as f64 / bytes as f64,
    );
}

#[test]
fn allocations_per_line() {
    let _profiler = match std::env::var_os("TAIPE_DHAT_FILE") {
        Some(file) => dhat::Profiler::builder().file_name(file).build(),
        None => dhat::Profiler::builder().testing().build(),
    };
    let corpus = Corpus::from_env_or_synthetic(SYNTHETIC_LINES);
    let (lines, bytes) = (corpus.lines(), corpus.bytes());
    let streams = streams(&corpus);
    drop(corpus);
    let appends = || streams.iter().flat_map(|(_, appends)| appends);
    let toml = include_str!("../../taipe-redact/rules.toml");
    let rules = RedactionRules::new(toml::from_str::<Config>(toml).unwrap().rules).unwrap();
    eprintln!("{lines} lines, {bytes} bytes");

    let redacts: [(&str, &dyn Redact); 2] = [("unredacted", &Unredacted), ("rules", &rules)];
    for (_, redact) in redacts {
        for append in appends() {
            black_box(append.clone().verify(redact).unwrap());
        }
    }
    let warm = appends().next().unwrap();
    for (name, redact) in redacts {
        let cloned: Vec<Append> = appends().cloned().collect();
        measure(&format!("verify, {name}"), lines, bytes, || {
            for append in cloned {
                black_box(append.verify(redact).unwrap());
            }
        });
    }
    for (name, redact) in redacts {
        let mut log = SqliteLog::create_in_memory(TopicId([1; 16])).unwrap();
        let warm_stream = StreamId::new(IdentityId([2; 16]), "warm");
        black_box(
            log.append(&warm_stream, warm.clone(), redact, APPENDED)
                .unwrap(),
        );
        let cloned: Vec<(StreamId, Append)> = streams
            .iter()
            .flat_map(|(stream, appends)| appends.iter().map(|a| (stream.clone(), a.clone())))
            .collect();
        measure(&format!("append, {name}"), lines, bytes, || {
            for (stream, append) in cloned {
                black_box(log.append(&stream, append, redact, APPENDED).unwrap());
            }
        });
    }
}
