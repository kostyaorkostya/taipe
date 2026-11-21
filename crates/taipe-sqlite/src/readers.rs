use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::PathBuf;

use taipe_core::index::{IndexRead, Opened, ScrubbedLog, Verifiable};
use taipe_core::log::{LogRead, StorageError, TopicId};
use taipe_core::search::{Readers, SearchIndex, started};

use crate::layout::{is_file, log_topics};
use crate::{SqliteIndexReader, SqliteReader, index_path, log_path};

/// Every topic's log and index under a data directory, opened read-only and
/// kept open while their files are there. Never creates either.
///
/// Each lookup first closes every log and index it holds whose file is
/// gone, whichever topic it is for: a deleted topic is never asked for
/// again, since the ACL server refuses it, so its files would otherwise stay
/// open and keep their disk space until a restart.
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

    /// Closes the logs and indexes whose files are gone. One that cannot be
    /// checked stays open, to be checked on the next lookup.
    fn close_removed(&mut self) {
        let data = &self.data;
        self.logs
            .retain(|&topic, _| is_file(&log_path(data, topic)).unwrap_or(true));
        self.indexes
            .retain(|&topic, _| is_file(&index_path(data, topic)).unwrap_or(true));
    }
}

impl Readers for SqliteReaders {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        self.close_removed();
        let path = log_path(&self.data, topic);
        if !is_file(&path)? {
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

    fn index(&mut self, topic: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        self.close_removed();
        let path = index_path(&self.data, topic);
        if !is_file(&path)? {
            return Ok(None);
        }
        let index = match self.indexes.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(SqliteIndexReader::open(&path)?),
        };
        Ok(started(&*index, topic)?.map(|index| index as &dyn SearchIndex))
    }
}

impl Verifiable for SqliteReaders {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
        log_topics(&self.data)
    }

    /// Keeps only `topic`'s log and index open, so that a pass over every
    /// topic holds the memory of one.
    fn open(&mut self, topic: TopicId) -> Result<Option<Opened<'_>>, StorageError> {
        self.logs.retain(|&open, _| open == topic);
        self.indexes.retain(|&open, _| open == topic);
        let logged = self.log(topic)?.is_some();
        let indexed = logged && self.index(topic)?.is_some();
        let index = self
            .indexes
            .get(&topic)
            .filter(|_| indexed)
            .map(|index| index as &dyn IndexRead);
        Ok(self
            .logs
            .get(&topic)
            .filter(|_| logged)
            .map(|log| (log as &dyn ScrubbedLog, index)))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::index::conformance::{Lines, Words};
    use taipe_core::index::{
        DocId, Header, IndexRead, IndexWrite, Indexer, KeyRef, Parsers, Step, Verifiable, Verifier,
        Watch,
    };
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Harness, Logs, Lsn, ReadLimit, TopicId};
    use taipe_core::search::{Interrupt, Query, Readers};
    use tempfile::TempDir;

    use super::SqliteReaders;
    use crate::{
        SqliteIndex, SqliteIndexReader, SqliteLog, SqliteLogs, SqliteReader, create_index,
        index_path, log_path,
    };

    const TOPIC: TopicId = TopicId([1; 16]);
    const OTHER: TopicId = TopicId([2; 16]);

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
    fn a_read_only_index_checks_out_against_its_log() {
        let data = TempDir::new().unwrap();
        let words = || Parsers::new(1).with(Harness::from("words"), Box::new(Words));
        let lines: Vec<String> = [
            "k1 call x Bash run",
            "k2 output x - ran",
            "k1 other - - copy",
            "k3 output y - early",
            "k4 call y Read read",
        ]
        .iter()
        .map(|line| format!("{line}\n"))
        .collect();
        push(
            SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
            &stream(1, "a"),
            "words",
            &lines,
        );
        let log = SqliteReader::open(log_path(data.path(), TOPIC)).unwrap();
        let mut index = create_index(data.path(), TOPIC).unwrap();
        let indexer = Indexer::new(words(), ReadLimit::entries(2));
        indexer.recover(&log, &mut index).unwrap();
        while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}

        let reader = SqliteIndexReader::open(index_path(data.path(), TOPIC)).unwrap();
        let checked = Verifier::new(words(), ReadLimit::UNLIMITED)
            .check(&log, &reader, Lsn(0), Lsn(5), &())
            .unwrap();
        assert_eq!((checked.upto, checked.findings), (Lsn(5), Vec::new()));
        let first = DocId { lsn: Lsn(1), n: 0 };
        assert_eq!(
            reader.copy_of(KeyRef::Record("k1"), 0).unwrap(),
            Some(first)
        );
        assert_eq!(
            reader.first_call("x").unwrap(),
            Some((first, Some("Bash".to_owned())))
        );
    }

    #[test]
    fn a_topic_is_verifiable_once_it_has_a_log_and_an_index_with_a_header() {
        let data = TempDir::new().unwrap();
        let mut readers = SqliteReaders::new(data.path());
        assert_eq!(Verifiable::topics(&mut readers).unwrap(), []);
        assert!(readers.open(TOPIC).unwrap().is_none());
        log_with(&data, &["one"]);
        assert_eq!(Verifiable::topics(&mut readers).unwrap(), [TOPIC]);
        let (log, unindexed) = readers.open(TOPIC).unwrap().unwrap();
        assert_eq!(log.scrub().unwrap().entries, 1);
        assert!(unindexed.is_none());
        index(&data);
        let (_, indexed) = readers.open(TOPIC).unwrap().unwrap();
        assert_eq!(indexed.unwrap().position().unwrap().lsn, Lsn(1));
        let third = TopicId([3; 16]);
        SqliteLogs::new(data.path()).create(third).unwrap();
        assert!(readers.open(third).unwrap().is_some());
        assert!(!readers.logs.contains_key(&TOPIC));
        assert!(!readers.indexes.contains_key(&TOPIC));

        let other = log_path(data.path(), OTHER);
        fs::create_dir_all(other.parent().unwrap()).unwrap();
        fs::write(&other, b"not a database").unwrap();
        assert!(readers.open(OTHER).is_err());
        let garbled = index_path(data.path(), TOPIC);
        drop(readers);
        fs::write(&garbled, b"not a database").unwrap();
        assert!(SqliteReaders::new(data.path()).open(TOPIC).is_err());
    }

    #[test]
    fn a_topic_without_a_log_has_none_and_gets_no_files() {
        let data = TempDir::new().unwrap();
        let mut readers = SqliteReaders::new(data.path());
        assert!(readers.log(TOPIC).unwrap().is_none());
        assert!(readers.index(TOPIC).unwrap().is_none());
        assert_eq!(files(&data), 0);
    }

    #[test]
    fn a_removed_topics_files_are_closed_when_another_topic_is_looked_up() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        index(&data);
        SqliteLogs::new(data.path()).create(OTHER).unwrap();
        let mut readers = SqliteReaders::new(data.path());
        assert_eq!(reads(&mut readers), 1);
        assert!(readers.index(TOPIC).unwrap().is_some());

        Logs::remove(&mut SqliteLogs::new(data.path()), TOPIC).unwrap();
        fs::remove_dir_all(index_path(data.path(), TOPIC).parent().unwrap()).unwrap();
        assert!(readers.log(OTHER).unwrap().is_some());
        assert!(!readers.logs.contains_key(&TOPIC));
        assert!(!readers.indexes.contains_key(&TOPIC));
        assert!(readers.log(TOPIC).unwrap().is_none());
        assert!(readers.index(TOPIC).unwrap().is_none());
    }

    #[test]
    fn a_log_reads_before_its_index_exists_and_searches_once_indexed() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one", "two"]);
        let mut readers = SqliteReaders::new(data.path());

        assert_eq!(reads(&mut readers), 2);
        assert!(readers.index(TOPIC).unwrap().is_none());
        assert!(!index_path(data.path(), TOPIC).exists());

        index(&data);
        let page = readers
            .index(TOPIC)
            .unwrap()
            .unwrap()
            .search(
                &Query {
                    terms: vec!["two".to_owned()],
                    ..Query::default()
                },
                &Interrupt::NEVER,
            )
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
                .index(TOPIC)
                .unwrap()
                .is_none()
        );
        index(&data);
        assert!(
            SqliteReaders::new(data.path())
                .index(TOPIC)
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
        let refused = readers.index(TOPIC).err().unwrap();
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
        assert!(readers.index(TOPIC).is_err());
        assert_eq!(reads(&mut readers), 1);
    }
}
