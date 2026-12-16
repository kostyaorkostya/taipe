//! Counts the heap allocations parsing makes over real transcripts. Like the
//! corpus sweep, it runs only when `TAIPE_CORPUS` names directories,
//! separated by `:`. dhat allows one profiler per process, so this file holds
//! one test.

#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_core::index::{Bump, Timestamp, Yielded};
use taipe_core::log::{Digest, Entry, IdentityId, Kept, Lsn, StreamId};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const CEILING: usize = 1 << 20;

/// Entries per batch, parsed into one arena as the indexer does.
const BATCH: usize = 1000;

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

fn entries(dirs: &str) -> Vec<Entry> {
    let mut files = Vec::new();
    for dir in dirs.split(':') {
        jsonl_files(Path::new(dir), &mut files);
    }
    let mut entries = Vec::new();
    for file in &files {
        let content = fs::read(file).unwrap();
        for line in content.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let kept = if line.len() <= CEILING {
                Kept::Whole(Bytes::copy_from_slice(line))
            } else {
                let half = CEILING / 2;
                Kept::Stub {
                    prefix: Bytes::copy_from_slice(&line[..half]),
                    suffix: Bytes::copy_from_slice(&line[line.len() - half..]),
                    chaining_values: Bytes::new(),
                }
            };
            entries.push(Entry {
                lsn: Lsn(entries.len() as u64 + 1),
                stream: StreamId::new(IdentityId([1; 16]), file.to_string_lossy().into_owned()),
                harness: taipe_parsers::CLAUDE_CODE.into(),
                generation: 0,
                seq: 0,
                offset: 0,
                len: line.len() as u64,
                digest: Digest::of(line),
                kept,
                redacted: false,
                stored_digest: Digest::EMPTY_CHAIN,
                topic_chain: Digest::EMPTY_CHAIN,
                stored: Timestamp(0),
            });
        }
    }
    entries
}

#[test]
#[allow(clippy::cast_precision_loss)]
fn allocations_per_doc() {
    let Ok(dirs) = std::env::var("TAIPE_CORPUS") else {
        eprintln!("TAIPE_CORPUS not set; skipping");
        return;
    };
    let _profiler = match std::env::var_os("TAIPE_DHAT_FILE") {
        Some(file) => dhat::Profiler::builder().file_name(file).build(),
        None => dhat::Profiler::builder().testing().build(),
    };
    let entries = entries(&dirs);
    let parsers = taipe_parsers::parsers(1 << 20);

    let before = dhat::HeapStats::get();
    let mut docs = 0u64;
    let mut text = 0u64;
    for batch in entries.chunks(BATCH) {
        let arena = Bump::new();
        let mut parsed = Yielded::default();
        for entry in batch {
            parsers.parse(entry, &arena, &mut parsed);
        }
        let parsed = black_box(parsed);
        docs += parsed.docs.len() as u64;
        text += parsed
            .docs
            .iter()
            .map(|doc| doc.text.len() as u64)
            .sum::<u64>();
    }
    let after = dhat::HeapStats::get();

    let blocks = after.total_blocks - before.total_blocks;
    let bytes = after.total_bytes - before.total_bytes;
    let lines = entries.len() as f64;
    let per_doc = |n: u64| n as f64 / docs as f64;
    eprintln!(
        "{} lines, {docs} docs, {text} bytes of doc text: {blocks} allocations \
         ({:.2} per line, {:.2} per doc), {bytes} bytes allocated ({:.2} per byte of doc text)",
        entries.len(),
        blocks as f64 / lines,
        per_doc(blocks),
        bytes as f64 / text as f64,
    );
}
