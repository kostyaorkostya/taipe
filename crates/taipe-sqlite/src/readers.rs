use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::PathBuf;
use std::sync::Arc;

use taipe_core::Beat;
use taipe_core::index::{IndexRead, Opened, ScrubbedLog, Verifiable};
use taipe_core::log::{LogRead, StorageError, TopicId};
use taipe_core::search::{Readers, SearchIndex, started};

use crate::layout::{file_id, is_file, log_topics};
use crate::progress;
use crate::{SqliteIndexReader, SqliteReader, index_path, log_path};

/// Every topic's log and index under a data directory, opened read-only and
/// kept open while their files are there. Never creates either.
///
/// Each lookup first closes every log and index it holds whose file is
/// gone, or is another file by device and inode, whichever topic it is for:
/// a deleted topic is never asked for again, since the ACL server refuses
/// it, so its files would otherwise stay open and keep their disk space
/// until a restart, and a log removed by archiving and moved back by an
/// unarchiving is another file.
pub struct SqliteReaders {
    data: PathBuf,
    line_ceiling: u64,
    logs: HashMap<TopicId, Held<SqliteReader>>,
    indexes: HashMap<TopicId, Held<SqliteIndexReader>>,
    one_log: bool,
    /// What every log and index they open beats.
    beat: Arc<dyn Beat + Send + Sync>,
}

/// A database held open, with the file it was opened on.
struct Held<T> {
    database: T,
    file: (u64, u64),
}

impl SqliteReaders {
    /// Reads no doc's text longer than `line_ceiling` from the indexes it
    /// opens.
    pub fn new(data: impl Into<PathBuf>, line_ceiling: u64) -> Self {
        Self {
            data: data.into(),
            line_ceiling,
            logs: HashMap::new(),
            indexes: HashMap::new(),
            one_log: false,
            beat: progress::unheard(),
        }
    }

    /// Has every log and index they open beat `beat` from within its
    /// statements, and every log at each row it scrubs.
    #[must_use]
    pub fn beating(self, beat: Arc<dyn Beat + Send + Sync>) -> Self {
        Self { beat, ..self }
    }

    /// Returns readers that hold one log open at a time, the one last asked
    /// for, and read no doc's text longer than `line_ceiling` from the
    /// indexes they open.
    pub fn one_log_at_a_time(data: impl Into<PathBuf>, line_ceiling: u64) -> Self {
        Self {
            one_log: true,
            ..Self::new(data, line_ceiling)
        }
    }

    /// Closes the logs and indexes whose files are gone or replaced. One
    /// that cannot be checked stays open, to be checked on the next lookup.
    fn close_removed(&mut self) {
        let data = &self.data;
        let same =
            |path: &std::path::Path, file| file_id(path).map_or(true, |found| found == Some(file));
        self.logs
            .retain(|&topic, held| same(&log_path(data, topic), held.file));
        self.indexes
            .retain(|&topic, held| same(&index_path(data, topic), held.file));
    }

    /// Returns the file at `path`, refusing a missing one, so that the
    /// database opened is known to be this file or a newer one.
    fn file_at(path: &std::path::Path) -> Result<(u64, u64), StorageError> {
        file_id(path)?.ok_or_else(|| StorageError::new(format!("{} vanished", path.display())))
    }
}

impl Readers for SqliteReaders {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        self.close_removed();
        let path = log_path(&self.data, topic);
        if !is_file(&path)? {
            return Ok(None);
        }
        if self.one_log {
            self.logs.retain(|&open, _| open == topic);
        }
        let log = match self.logs.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let file = Self::file_at(&path)?;
                let mut log = SqliteReader::open_for(&path, topic)?;
                log.beat_with(Arc::clone(&self.beat))?;
                entry.insert(Held {
                    database: log,
                    file,
                })
            }
        };
        Ok(Some(&log.database))
    }

    fn index(&mut self, topic: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        self.close_removed();
        let path = index_path(&self.data, topic);
        if !is_file(&path)? {
            return Ok(None);
        }
        let index = match self.indexes.entry(topic) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let file = Self::file_at(&path)?;
                let database = SqliteIndexReader::open(&path, self.line_ceiling)?;
                database.beat_with(Arc::clone(&self.beat));
                entry.insert(Held { database, file })
            }
        };
        Ok(started(&index.database, topic)?.map(|index| index as &dyn SearchIndex))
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
            .map(|index| &index.database as &dyn IndexRead);
        Ok(self
            .logs
            .get(&topic)
            .filter(|_| logged)
            .map(|log| (&log.database as &dyn ScrubbedLog, index)))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use taipe_core::index::conformance::{Lines, Words};
    use taipe_core::index::{
        DocId, Finding, HandlePrefix, Header, IndexRead, IndexWrite, Indexer, KeyRef, Parsers,
        SessionHandle, SessionRow, Step, Verifiable, Verifier, Watch,
    };
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Harness, Logs, Lsn, ReadLimit, TopicId};
    use taipe_core::search::{Counts, Interrupt, PlainSeal, Query, Readers};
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
            Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
            ReadLimit::entries(16),
        );
        let log = SqliteReader::open(log_path(data.path(), TOPIC)).unwrap();
        let mut index = match SqliteIndex::open(index_path(data.path(), TOPIC), 1 << 20) {
            Ok(index) => index,
            Err(_) => create_index(data.path(), TOPIC, 1 << 20).unwrap(),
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
        let words = || Parsers::new(1, 1 << 20).with(Harness::from("words"), Box::new(Words));
        let lines: Vec<String> = [
            "k1@s/a call x Bash run",
            "k2@s output x - ran",
            "k1@t other - - copy",
            "k3@t output y - early",
            "k4@t/b call y Read read",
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
        let mut index = create_index(data.path(), TOPIC, 1 << 20).unwrap();
        let indexer = Indexer::new(words(), ReadLimit::entries(2));
        indexer.recover(&log, &mut index).unwrap();
        while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}

        let reader = SqliteIndexReader::open(index_path(data.path(), TOPIC), 1 << 20).unwrap();
        let checked = Verifier::new(words(), ReadLimit::UNLIMITED)
            .check(&log, &reader, Lsn(0), Lsn(5), &())
            .unwrap();
        assert_eq!((checked.upto, checked.findings), (Lsn(5), Vec::new()));
        let first = DocId { lsn: Lsn(1), n: 0 };
        assert_eq!(
            reader.copy_of(KeyRef::Record("k1"), 0).unwrap(),
            Some(first)
        );
        let harness = Harness::from("words");
        let s = SessionHandle::derive(TOPIC, &harness, "s");
        let a = SessionHandle::derive(TOPIC, &harness, "s/a");
        assert_eq!(
            reader.first_call(a, "x", Lsn::MAX).unwrap(),
            Some((first, Some("Bash".to_owned())))
        );
        let verifier = Verifier::new(words(), ReadLimit::UNLIMITED);
        assert_eq!(verifier.rows(&reader).unwrap(), []);
        let b = SessionHandle::derive(TOPIC, &harness, "t/b");
        assert_eq!(
            reader.session(s).unwrap(),
            Some(SessionRow {
                harness: harness.clone(),
                session: "s".to_owned()
            })
        );
        assert_eq!(reader.link(b).unwrap(), index.link(b).unwrap());
        assert_eq!(reader.link(b).unwrap().unwrap().lsn, Lsn(5));
        assert_eq!(
            reader.links_at(Lsn(1)).unwrap(),
            index.links_at(Lsn(1)).unwrap()
        );
        assert_eq!(reader.links_at(Lsn(1)).unwrap().len(), 1);
        for digit in "0123456789abcdef".chars() {
            let prefix: HandlePrefix = digit.to_string().parse().unwrap();
            assert_eq!(
                reader.sessions_starting(&prefix, 6).unwrap(),
                index.sessions_starting(&prefix, 6).unwrap()
            );
        }
        assert_eq!(
            reader.printed_session(s).unwrap(),
            index.printed_session(s).unwrap()
        );
        assert_eq!(
            reader.printed_session(b).unwrap(),
            index.printed_session(b).unwrap()
        );
        assert_eq!(reader.newest_of(s).unwrap(), index.newest_of(s).unwrap());
        assert_eq!(reader.newest_of(s).unwrap().id, DocId { lsn: Lsn(2), n: 0 });
    }

    #[test]
    fn the_verifier_finds_rows_no_doc_names_through_the_reader() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        index(&data);
        let writer = SqliteIndex::open(index_path(data.path(), TOPIC), 1 << 20).unwrap();
        let reader = SqliteIndexReader::open(index_path(data.path(), TOPIC), 1 << 20).unwrap();
        let verifier = Verifier::new(
            Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
            ReadLimit::UNLIMITED,
        );
        assert_eq!(verifier.rows(&reader).unwrap(), []);
        writer
            .db
            .conn
            .execute_batch(
                "INSERT INTO sessions (handle, harness, harness_id)
                 VALUES (x'00000000000000000000000000000001', 'lines', 'lost');",
            )
            .unwrap();
        let mut lost = [0; 16];
        lost[15] = 1;
        assert_eq!(
            verifier.rows(&reader).unwrap(),
            [Finding::UnnamedSession(SessionHandle(lost))]
        );
    }

    #[test]
    fn a_topic_is_verifiable_once_it_has_a_log_and_an_index_with_a_header() {
        let data = TempDir::new().unwrap();
        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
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
        assert!(
            SqliteReaders::new(data.path(), 1 << 20)
                .open(TOPIC)
                .is_err()
        );
    }

    #[test]
    fn a_topic_without_a_log_has_none_and_gets_no_files() {
        let data = TempDir::new().unwrap();
        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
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
        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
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
        let mut readers = SqliteReaders::new(data.path(), 1 << 20);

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
                &PlainSeal,
                &Interrupt::NEVER,
                &Counts::default(),
            )
            .unwrap();
        assert_eq!(page.hits.len(), 1);
    }

    #[test]
    fn an_index_without_a_header_is_not_searched_yet() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        drop(create_index(data.path(), TOPIC, 1 << 20).unwrap());

        assert!(
            SqliteReaders::new(data.path(), 1 << 20)
                .index(TOPIC)
                .unwrap()
                .is_none()
        );
        index(&data);
        assert!(
            SqliteReaders::new(data.path(), 1 << 20)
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

        let refused = SqliteReaders::new(data.path(), 1 << 20)
            .log(TOPIC)
            .err()
            .unwrap();
        assert!(refused.to_string().contains("another topic"), "{refused}");
    }

    #[test]
    fn an_index_of_another_topic_is_refused_and_the_log_still_reads() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        create_index(data.path(), TOPIC, 1 << 20)
            .unwrap()
            .reset(Header {
                topic: TopicId([2; 16]),
                parsers: 1,
                line_ceiling: 1 << 20,
            })
            .unwrap();

        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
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

        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
        assert!(readers.index(TOPIC).is_err());
        assert_eq!(reads(&mut readers), 1);
    }

    #[test]
    fn a_log_replaced_by_another_file_is_read_anew() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        let mut readers = SqliteReaders::new(data.path(), 1 << 20);
        assert_eq!(reads(&mut readers), 1);

        let mut logs = SqliteLogs::new(data.path());
        let lines = ["one\n", "two\n"];
        push(
            logs.staged(TOPIC).unwrap(),
            &stream(1, "a"),
            "lines",
            &lines,
        );
        logs.move_staged(TOPIC).unwrap();
        assert_eq!(reads(&mut readers), 2);
    }

    #[test]
    fn readers_of_one_log_at_a_time_close_the_others() {
        let data = TempDir::new().unwrap();
        log_with(&data, &["one"]);
        SqliteLogs::new(data.path()).create(OTHER).unwrap();
        let mut readers = SqliteReaders::one_log_at_a_time(data.path(), 1 << 20);
        assert_eq!(reads(&mut readers), 1);
        assert!(readers.log(OTHER).unwrap().is_some());
        assert_eq!(readers.logs.keys().copied().collect::<Vec<_>>(), [OTHER]);
    }

    /// Counts its beats.
    #[derive(Default)]
    struct Counting(std::sync::atomic::AtomicU64);

    impl taipe_core::Beat for Counting {
        fn beat(&self) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl Counting {
        fn beats(&self) -> u64 {
            self.0.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[test]
    fn a_scrub_through_the_readers_beats_at_each_entry_of_a_generation_and_of_the_chain() {
        let data = TempDir::new().unwrap();
        let lines: Vec<String> = (0..50).map(|n| format!("line {n}")).collect();
        log_with(&data, &lines.iter().map(String::as_str).collect::<Vec<_>>());
        let counting = std::sync::Arc::new(Counting::default());
        let mut readers = SqliteReaders::new(data.path(), 1 << 20).beating(counting.clone());
        let (log, _) = readers.open(TOPIC).unwrap().unwrap();
        let before = counting.beats();
        assert_eq!(log.scrub().unwrap().entries, 50);
        assert!(counting.beats() - before >= 2 * 50);
    }

    #[test]
    fn a_log_opened_through_the_logs_beats_at_each_entry_a_training_samples() {
        use taipe_core::log::LogWrite as _;
        let data = TempDir::new().unwrap();
        let counting = std::sync::Arc::new(Counting::default());
        let mut logs = SqliteLogs::new(data.path()).beating(counting.clone());
        let log = logs.create(TOPIC).unwrap();
        let lines: Vec<String> = (0..50).map(|n| format!("line {n}\n")).collect();
        push(log, &stream(1, "a"), "lines", &lines);
        let before = counting.beats();
        let _ = log.train(0, 1 << 20);
        assert!(counting.beats() - before >= 50);
    }

    #[test]
    fn a_search_through_the_readers_beats_from_within_its_statements() {
        let data = TempDir::new().unwrap();
        let lines: Vec<String> = (0..300).map(|n| format!("needle {n}")).collect();
        log_with(&data, &lines.iter().map(String::as_str).collect::<Vec<_>>());
        index(&data);
        let counting = std::sync::Arc::new(Counting::default());
        let mut readers = SqliteReaders::new(data.path(), 1 << 20).beating(counting.clone());
        let page = readers
            .index(TOPIC)
            .unwrap()
            .unwrap()
            .search(
                &Query {
                    terms: vec!["needle".to_owned()],
                    ..Query::default()
                },
                &PlainSeal,
                &Interrupt::NEVER,
                &Counts::default(),
            )
            .unwrap();
        assert_ne!(page.hits.len(), 0);
        assert!(counting.beats() > 0);
    }
}
