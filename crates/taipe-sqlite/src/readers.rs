use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::{Path, PathBuf};

use taipe_core::index::IndexRead;
use taipe_core::log::{StorageError, TopicId};
use taipe_core::search::{Reader, Readers, Search};

use crate::{SqliteIndexReader, SqliteReader, index_path, log_path};

/// Every topic's log and index under a data directory, opened read-only and
/// kept open. Never creates either.
pub struct SqliteReaders {
    data: PathBuf,
    topics: HashMap<TopicId, Topic>,
}

struct Topic {
    log: SqliteReader,
    index: Option<SqliteIndexReader>,
}

impl SqliteReaders {
    pub fn new(data: impl Into<PathBuf>) -> Self {
        Self {
            data: data.into(),
            topics: HashMap::new(),
        }
    }
}

impl Readers for SqliteReaders {
    fn reader(&mut self, topic: TopicId) -> Result<Option<Reader<'_>>, StorageError> {
        let found = match self.topics.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = log_path(&self.data, topic);
                if !path.is_file() {
                    return Ok(None);
                }
                let log = SqliteReader::open(&path)?;
                if log.topic() != topic {
                    return Err(StorageError::new(format!(
                        "{} holds the log of another topic",
                        path.display()
                    )));
                }
                entry.insert(Topic { log, index: None })
            }
        };
        if found.index.is_none() {
            found.index = open_index(&index_path(&self.data, topic), topic)?;
        }
        Ok(Some(Reader {
            log: &found.log,
            search: found.index.as_ref().map(|index| index as &dyn Search),
        }))
    }
}

fn open_index(path: &Path, topic: TopicId) -> Result<Option<SqliteIndexReader>, StorageError> {
    if !path.is_file() {
        return Ok(None);
    }
    let index = SqliteIndexReader::open(path)?;
    if index
        .header()?
        .is_some_and(|header| header.seed != topic.seed())
    {
        return Err(StorageError::new(format!(
            "{} holds the index of another topic",
            path.display()
        )));
    }
    Ok(Some(index))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::index::conformance::Lines;
    use taipe_core::index::{Header, IndexWrite, Indexer, Parsers, Step, Watch};
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Harness, Lsn, ReadLimit, TopicId};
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

    #[test]
    fn a_topic_without_a_log_has_no_readers_and_gets_no_files() {
        let data = TempDir::new().unwrap();
        assert!(
            SqliteReaders::new(data.path())
                .reader(TOPIC)
                .unwrap()
                .is_none()
        );
        assert_eq!(files(&data), 0);
    }

    #[test]
    fn a_log_without_an_index_reads_but_does_not_search_until_indexed() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one", "two"]);
        let mut readers = SqliteReaders::new(data.path());

        let reader = readers.reader(TOPIC).unwrap().unwrap();
        assert_eq!(
            reader.log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap().len(),
            2
        );
        assert!(reader.search.is_none());
        assert!(!index_path(data.path(), TOPIC).exists());

        index(&data);
        let reader = readers.reader(TOPIC).unwrap().unwrap();
        let page = reader
            .search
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
    fn a_log_holding_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        let path = log_path(data.path(), TOPIC);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        drop(SqliteLog::create(&path, TopicId([2; 16])).unwrap());

        let refused = SqliteReaders::new(data.path()).reader(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }

    #[test]
    fn an_index_of_another_topic_is_refused() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        create_index(data.path(), TOPIC)
            .unwrap()
            .reset(Header {
                seed: TopicId([2; 16]).seed(),
                parsers: 1,
            })
            .unwrap();

        let refused = SqliteReaders::new(data.path()).reader(TOPIC).err().unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }
}
