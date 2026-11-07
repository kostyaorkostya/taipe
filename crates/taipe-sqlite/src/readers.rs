use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::PathBuf;

use taipe_core::log::{LogRead, StorageError, TopicId};
use taipe_core::search::{Readers, Search, started};

use crate::layout::is_file;
use crate::{SqliteIndexReader, SqliteReader, index_path, log_path};

/// Every topic's log and index under a data directory, opened read-only and
/// kept open while their files are there. Never creates either.
///
/// Each lookup checks that the file is still in place and closes it once it
/// is gone, so a topic's removed log or index does not stay open and keep
/// its disk space.
pub struct SqliteReaders {
    data: PathBuf,
    logs: HashMap<TopicId, SqliteReader>,
    indexes: HashMap<TopicId, SqliteIndexReader>,
}

impl SqliteReaders {
    pub fn new(data: impl Into<PathBuf>) -> Self {
        Self {
            data: data.into(),
            logs: HashMap::new(),
            indexes: HashMap::new(),
        }
    }
}

impl Readers for SqliteReaders {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        let path = log_path(&self.data, topic);
        if !is_file(&path)? {
            self.logs.remove(&topic);
            return Ok(None);
        }
        let log = match self.logs.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let log = SqliteReader::open(&path)?;
                if log.topic() != topic {
                    return Err(StorageError::new(format!(
                        "{} holds the log of another topic",
                        path.display()
                    )));
                }
                entry.insert(log)
            }
        };
        Ok(Some(log))
    }

    fn search(&mut self, topic: TopicId) -> Result<Option<&dyn Search>, StorageError> {
        let path = index_path(&self.data, topic);
        if !is_file(&path)? {
            self.indexes.remove(&topic);
            return Ok(None);
        }
        let index = match self.indexes.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(SqliteIndexReader::open(&path)?),
        };
        Ok(started(&*index, topic)?.map(|index| index as &dyn Search))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::index::conformance::Lines;
    use taipe_core::index::{Header, IndexWrite, Indexer, Parsers, Step, Watch};
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Harness, Logs, Lsn, ReadLimit, TopicId};
    use taipe_core::search::{Query, Readers};
    use tempfile::TempDir;

    use super::SqliteReaders;
    use crate::{
        SqliteIndex, SqliteLog, SqliteLogs, SqliteReader, create_index, index_path, log_path,
    };

    const TOPIC: TopicId = TopicId([1; 16]);

    fn log_with(data: &TempDir, lines: &[&str]) {
        let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
        push(
            SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &lines,
        );
    }

    fn index(data: &TempDir) {
        let indexer = Indexer::new(
            Parsers::new(1).with(Harness::from("lines"), Box::new(Lines)),
            ReadLimit::entries(16),
        );
        let log = SqliteReader::open(log_path(data.path(), TOPIC)).unwrap();
        let mut index = match SqliteIndex::open(index_path(data.path(), TOPIC)) {
            Ok(index) => index,
            Err(_) => create_index(data.path(), TOPIC).unwrap(),
        };
        indexer.recover(&log, &mut index).unwrap();
        while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    }

    fn files(data: &TempDir) -> usize {
        fs::read_dir(data.path()).unwrap().count()
    }

    fn reads(readers: &mut SqliteReaders) -> usize {
        readers
            .log(TOPIC)
            .unwrap()
            .unwrap()
            .read(Lsn(0), ReadLimit::UNLIMITED)
            .unwrap()
            .len()
    }

    #[test]
    fn a_topic_without_a_log_has_none_and_gets_no_files() {
        let data = TempDir::new().unwrap();
        let mut readers = SqliteReaders::new(data.path());
        assert!(readers.log(TOPIC).unwrap().is_none());
        assert!(readers.search(TOPIC).unwrap().is_none());
        assert_eq!(files(&data), 0);
    }

    #[test]
    fn a_removed_log_and_index_are_closed_and_read_as_none() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        index(&data);
        let mut readers = SqliteReaders::new(data.path());
        assert_eq!(reads(&mut readers), 1);
        assert!(readers.search(TOPIC).unwrap().is_some());

        Logs::remove(&mut SqliteLogs::new(data.path()), TOPIC).unwrap();
        assert!(readers.log(TOPIC).unwrap().is_none());
        assert!(!readers.logs.contains_key(&TOPIC));
        fs::remove_dir_all(index_path(data.path(), TOPIC).parent().unwrap()).unwrap();
        assert!(readers.search(TOPIC).unwrap().is_none());
        assert!(!readers.indexes.contains_key(&TOPIC));
    }

    #[test]
    fn a_log_reads_before_its_index_exists_and_searches_once_indexed() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one", "two"]);
        let mut readers = SqliteReaders::new(data.path());

        assert_eq!(reads(&mut readers), 2);
        assert!(readers.search(TOPIC).unwrap().is_none());
        assert!(!index_path(data.path(), TOPIC).exists());

        index(&data);
        let page = readers
            .search(TOPIC)
            .unwrap()
            .unwrap()
            .search(&Query {
                terms: vec!["two".to_owned()],
                ..Query::default()
            })
            .unwrap();
        assert_eq!(page.hits.len(), 1);
        assert_eq!(page.at, Lsn(2));
    }

    #[test]
    fn an_index_without_a_header_is_not_searched_yet() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        drop(create_index(data.path(), TOPIC).unwrap());

        assert!(
            SqliteReaders::new(data.path())
                .search(TOPIC)
                .unwrap()
                .is_none()
        );
        index(&data);
        assert!(
            SqliteReaders::new(data.path())
                .search(TOPIC)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_log_holding_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        let path = log_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(SqliteLog::create(&path, TopicId([2; 16])).unwrap());

        let refused = SqliteReaders::new(data.path()).log(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }

    #[test]
    fn an_index_of_another_topic_is_refused_and_the_log_still_reads() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        create_index(data.path(), TOPIC)
            .unwrap()
            .reset(Header {
                seed: TopicId([2; 16]).seed(),
                parsers: 1,
            })
            .unwrap();

        let mut readers = SqliteReaders::new(data.path());
        let refused = readers.search(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
        assert_eq!(reads(&mut readers), 1);
    }

    #[test]
    fn an_index_that_is_not_a_database_leaves_the_log_readable() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        let path = index_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"").unwrap();

        let mut readers = SqliteReaders::new(data.path());
        assert!(readers.search(TOPIC).is_err());
        assert_eq!(reads(&mut readers), 1);
    }
}
