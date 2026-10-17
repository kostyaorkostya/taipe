//! Times indexing real transcripts end to end: reading batches from a SQLite
//! log, parsing them, and applying them to a SQLite index, each separately.
//! The transcripts live outside the repository, so the test runs only when
//! `TAIPE_CORPUS` names directories, separated by `:`. Run it in release.

#![allow(clippy::unwrap_used, clippy::cast_precision_loss)]

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use taipe_core::index::{Batch, Bump, Checkpoint, Header, IndexRead, IndexWrite};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{LogRead, Lsn, ReadLimit};
use taipe_sqlite::{SqliteIndex, SqliteLog, SqliteReader};
use tempfile::TempDir;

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

/// Appends every line of the corpus to a log, one stream per file.
fn load(dirs: &str, log: &mut SqliteLog) -> (u64, u64) {
    let mut files = Vec::new();
    for dir in dirs.split(':') {
        jsonl_files(Path::new(dir), &mut files);
    }
    let (mut lines, mut bytes) = (0, 0);
    for file in &files {
        let content = fs::read(file).unwrap();
        let file_lines: Vec<Vec<u8>> = content
            .split_inclusive(|&b| b == b'\n')
            .filter(|line| line.ends_with(b"\n"))
            .map(<[u8]>::to_vec)
            .collect();
        for chunk in file_lines.chunks(500) {
            push(
                log,
                &stream(1, &file.to_string_lossy()),
                taipe_parsers::CLAUDE_CODE,
                chunk,
            );
        }
        lines += file_lines.len() as u64;
        bytes += file_lines.iter().map(|line| line.len() as u64).sum::<u64>();
    }
    (lines, bytes)
}

#[derive(Default)]
struct Times {
    read: Duration,
    parse: Duration,
    apply: Duration,
    batches: u64,
    docs: u64,
}

fn index_all(log: &SqliteReader, index: &mut SqliteIndex, limit: ReadLimit) -> Times {
    let parsers = taipe_parsers::parsers();
    let mut times = Times::default();
    loop {
        let position = index.position().unwrap();
        let start = Instant::now();
        let entries = log.read(position.lsn.next(), limit).unwrap();
        times.read += start.elapsed();
        let Some(last) = entries.last() else {
            return times;
        };
        let start = Instant::now();
        let arena = Bump::new();
        let mut docs = Vec::new();
        for entry in &entries {
            parsers.parse(entry, &arena, &mut docs);
        }
        times.parse += start.elapsed();
        times.docs += docs.len() as u64;
        times.batches += 1;
        let upto = Checkpoint {
            lsn: last.lsn,
            topic_chain: last.topic_chain,
        };
        let start = Instant::now();
        index.apply(Batch { docs, upto }).unwrap();
        times.apply += start.elapsed();
    }
}

#[test]
fn time_indexing_a_corpus() {
    let Ok(dirs) = std::env::var("TAIPE_CORPUS") else {
        eprintln!("TAIPE_CORPUS not set; skipping");
        return;
    };
    let dir = TempDir::new().unwrap();
    let mut log = SqliteLog::open(dir.path().join("topic.sqlite")).unwrap();
    let start = Instant::now();
    let (lines, bytes) = load(&dirs, &mut log);
    eprintln!(
        "loaded {lines} lines, {:.1} MB, into the log in {:.2?}",
        bytes as f64 / 1e6,
        start.elapsed()
    );
    let reader = SqliteReader::open(dir.path().join("topic.sqlite")).unwrap();
    let seed = reader.topic_chain(Lsn(0)).unwrap().unwrap();

    for (name, limit) in [
        (
            "100 entries / 1 MiB",
            ReadLimit {
                entries: 100,
                bytes: 1 << 20,
            },
        ),
        (
            "1000 entries / 4 MiB",
            ReadLimit {
                entries: 1000,
                bytes: 4 << 20,
            },
        ),
        (
            "10000 entries / 32 MiB",
            ReadLimit {
                entries: 10_000,
                bytes: 32 << 20,
            },
        ),
    ] {
        let path = dir.path().join(format!("index-{}.sqlite", limit.entries));
        let mut index = SqliteIndex::open(&path).unwrap();
        index
            .reset(Header {
                seed,
                parsers: taipe_parsers::VERSION,
            })
            .unwrap();
        let times = index_all(&reader, &mut index, limit);
        let total = times.read + times.parse + times.apply;
        let share = |part: Duration| part.as_secs_f64() / total.as_secs_f64() * 100.0;
        eprintln!(
            "{name}: {} batches, {} docs in {total:.2?} ({:.0} docs/s): \
             read {:.2?} ({:.0}%), parse {:.2?} ({:.0}%), apply {:.2?} ({:.0}%); index {:.1} MB",
            times.batches,
            times.docs,
            times.docs as f64 / total.as_secs_f64(),
            times.read,
            share(times.read),
            times.parse,
            share(times.parse),
            times.apply,
            share(times.apply),
            fs::metadata(&path).unwrap().len() as f64 / 1e6,
        );
    }
}
