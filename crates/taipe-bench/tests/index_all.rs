#![allow(clippy::unwrap_used, reason = "a test")]

use std::num::NonZeroU64;
use std::path::Path;

use taipe_bench::Corpus;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{IndexWrite, Indexer, Parsers};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{Harness, TopicId, Trainable};
use taipe_sqlite::{SqliteIndex, SqliteLog, SqliteReader};
use tempfile::TempDir;

const TOPIC: TopicId = TopicId([1; 16]);

#[test]
fn an_index_built_as_the_indexer_builds_it_trains_whenever_due() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("topic.sqlite");
    let index = dir.path().join("topic.index.sqlite");
    Corpus::synthetic(3000, NonZeroU64::MIN).load(&mut SqliteLog::create(&log, TOPIC).unwrap());
    let reader = SqliteReader::open(&log).unwrap();
    let mut writer = SqliteIndex::open(&index, 1 << 20).unwrap();
    let parsers = taipe_parsers::parsers(1 << 20);
    taipe_bench::reset(&parsers, &reader, &mut writer);

    taipe_bench::index_all(&parsers, &reader, &mut writer);
    let trainable = writer.trainable().unwrap();
    assert!(trainable.trained > 0, "{trainable:?}");
    assert_eq!(Indexer::due(&writer, None).unwrap(), None);
}

/// Returns the text of the `n`th line, `len` bytes of words.
fn text(n: usize, len: usize) -> String {
    const WORDS: [&str; 8] = [
        "index", "batch", "train", "topic", "entry", "sample", "digest", "parser",
    ];
    let mut state = n as u64 + 1;
    let mut text = format!("{n}");
    while text.len() < len {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        text.push(' ');
        text.push_str(WORDS[(state >> 61) as usize]);
    }
    text.truncate(len - 1);
    text.push('.');
    text
}

/// Indexes a log of `lines`, each a line of the `lines` test harness, with
/// [`taipe_bench::index_all`], and returns the index's trainable bytes.
fn index_lines(dir: &Path, lines: &[String]) -> Trainable {
    let log = dir.join("topic.sqlite");
    let mut writer = SqliteLog::create(&log, TOPIC).unwrap();
    for chunk in lines.chunks(100) {
        let chunk: Vec<String> = chunk.iter().map(|line| format!("{line}\n")).collect();
        push(&mut writer, &stream(1, "a"), "lines", &chunk);
    }
    let reader = SqliteReader::open(&log).unwrap();
    let mut index = SqliteIndex::open(dir.join("topic.index.sqlite"), 1 << 20).unwrap();
    let parsers = Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines));
    taipe_bench::reset(&parsers, &reader, &mut index);
    taipe_bench::index_all(&parsers, &reader, &mut index);
    index.trainable().unwrap()
}

#[test]
fn an_index_trains_after_each_batch_that_makes_it_due() {
    let dir = TempDir::new().unwrap();
    let lines: Vec<String> = (0..5000).map(|n| text(n, 200)).collect();
    assert_eq!(
        index_lines(dir.path(), &lines),
        Trainable {
            bytes: 1_000_000,
            trained: 800_000
        },
        "batches of 1000 docs of 200 bytes train at 200,000 and 800,000"
    );
}

#[test]
fn a_failed_training_backs_off() {
    let dir = TempDir::new().unwrap();
    let mut lines: Vec<String> = (0..6).map(|n| text(n, 700 << 10)).collect();
    lines.extend((6..306).map(|n| text(n, 200)));
    assert_eq!(
        index_lines(dir.path(), &lines),
        Trainable {
            bytes: 6 * (16 << 10) + 300 * 200,
            trained: 0
        },
        "six docs make a sample too small, and the next is due at 384 KiB"
    );
}
