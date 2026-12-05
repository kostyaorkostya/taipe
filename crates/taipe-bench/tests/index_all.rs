#![allow(clippy::unwrap_used, reason = "a test")]

use taipe_bench::Corpus;
use taipe_core::index::{IndexWrite, Indexer};
use taipe_core::log::TopicId;
use taipe_sqlite::{SqliteIndex, SqliteLog, SqliteReader};
use tempfile::TempDir;

#[test]
fn an_index_built_as_the_indexer_builds_it_trains_whenever_due() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join("topic.sqlite");
    let index = dir.path().join("topic.index.sqlite");
    Corpus::synthetic(3000, 1).load(&mut SqliteLog::create(&log, TopicId([1; 16])).unwrap());
    let reader = SqliteReader::open(&log).unwrap();
    let mut writer = SqliteIndex::open(&index, 1 << 20).unwrap();
    let parsers = taipe_parsers::parsers(1 << 20);
    taipe_bench::reset(&parsers, &reader, &mut writer);

    taipe_bench::index_all(&parsers, &reader, &mut writer);
    let trainable = writer.trainable().unwrap();
    assert!(trainable.trained > 0, "{trainable:?}");
    assert_eq!(Indexer::due(&writer, None).unwrap(), None);
}
