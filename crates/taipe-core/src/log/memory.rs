use std::collections::{BTreeMap, HashMap, hash_map};
use std::ops::Range;

use super::backend::{Commit, GenerationCheck, TopicCheck};

use crate::index::Timestamp;
use crate::registry::OperationId;

use super::{
    Digest, End, Entry, EntryMeta, Head, IdentityId, IdentityStreams, LogRead, LogWrite, Logs, Lsn,
    ReadLimit, Report, Sampling, Scrub, Stopped, StorageError, Stored, StreamId, TopicId,
    TrainError, Trainable, Trained,
};

/// Reference implementation of [`Logs`]: the logs of the topics created in
/// it.
#[derive(Debug, Default)]
pub struct MemoryLogs {
    logs: HashMap<TopicId, MemoryLog>,
    staged: HashMap<TopicId, MemoryLog>,
}

impl MemoryLogs {
    /// Creates the log of `topic`, or returns the one it already has.
    pub fn create(&mut self, topic: TopicId) -> &mut MemoryLog {
        self.logs
            .entry(topic)
            .or_insert_with(|| MemoryLog::new(topic))
    }

    #[must_use]
    pub fn get(&self, topic: TopicId) -> Option<&MemoryLog> {
        self.logs.get(&topic)
    }
}

impl Logs for MemoryLogs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError> {
        Ok(self
            .logs
            .get_mut(&topic)
            .map(|log| log as &mut dyn LogWrite))
    }

    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        match self.logs.entry(topic) {
            hash_map::Entry::Occupied(_) => Err(StorageError::new("the topic already has a log")),
            hash_map::Entry::Vacant(entry) => Ok(entry.insert(MemoryLog::new(topic))),
        }
    }

    fn close(&mut self, _: TopicId) {}

    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.logs.remove(&topic);
        Ok(())
    }

    fn topics(&self) -> Result<Vec<TopicId>, StorageError> {
        let mut topics: Vec<_> = self.logs.keys().copied().collect();
        topics.sort_unstable();
        Ok(topics)
    }

    fn staged(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError> {
        Ok(self
            .staged
            .entry(topic)
            .or_insert_with(|| MemoryLog::new(topic)))
    }

    fn move_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        let staged = self
            .staged
            .remove(&topic)
            .ok_or_else(|| StorageError::new("the topic has no staged log"))?;
        self.logs.insert(topic, staged);
        Ok(())
    }

    fn remove_staged(&mut self, topic: TopicId) -> Result<(), StorageError> {
        self.staged.remove(&topic);
        Ok(())
    }

    fn staged_topics(&self) -> Result<Vec<TopicId>, StorageError> {
        let mut topics: Vec<_> = self.staged.keys().copied().collect();
        topics.sort_unstable();
        Ok(topics)
    }
}

/// Reference implementation of [`LogWrite`] and [`LogRead`].
#[derive(Debug)]
pub struct MemoryLog {
    topic: TopicId,
    seed: Digest,
    entries: Entries,
    streams: HashMap<StreamId, Vec<Generation>>,
    trainable: Trainable,
    stopped: Option<Stopped>,
    /// How many times the log was synced.
    syncs: u64,
}

#[derive(Debug)]
struct Generation {
    head: Head,
    lsns: Vec<Lsn>,
    appended: Timestamp,
}

impl MemoryLog {
    #[must_use]
    pub fn new(topic: TopicId) -> Self {
        Self {
            topic,
            seed: topic.seed(),
            entries: Entries::default(),
            streams: HashMap::new(),
            trainable: Trainable::default(),
            stopped: None,
            syncs: 0,
        }
    }

    fn generations(&self, stream: &StreamId) -> &[Generation] {
        self.streams.get(stream).map_or(&[], Vec::as_slice)
    }

    fn current_head(&self, stream: &StreamId) -> Option<Head> {
        self.generations(stream).last().map(|current| current.head)
    }

    fn current_end(&self) -> End {
        self.entries.last().map_or(
            End {
                lsn: Lsn(0),
                topic_chain: self.seed,
            },
            |last| End {
                lsn: last.lsn,
                topic_chain: last.topic_chain,
            },
        )
    }

    fn generation(&self, stream: &StreamId, generation: u32) -> Option<&Generation> {
        usize::try_from(generation)
            .ok()
            .and_then(|generation| self.generations(stream).get(generation))
    }

    fn stored_digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Option<Vec<Digest>> {
        let lsns = &self.generation(stream, generation)?.lsns;
        let first = lsns.partition_point(|&lsn| self.entries.get(lsn).offset < offset);
        let lsns = lsns.get(first..first.checked_add(count)?)?;
        if self.entries.get(*lsns.first()?).offset != offset {
            return None;
        }
        Some(
            lsns.iter()
                .map(|&lsn| self.entries.get(lsn).digest)
                .collect(),
        )
    }
}

impl MemoryLog {
    /// Returns the append time of a stream: its newest generation's.
    fn appended(generations: &[Generation]) -> Timestamp {
        generations
            .last()
            .expect("a stream exists only with entries")
            .appended
    }

    /// Returns how many times the log was synced.
    #[must_use]
    pub fn syncs(&self) -> u64 {
        self.syncs
    }
}

impl LogWrite for MemoryLog {
    fn sync(&mut self) -> Result<(), StorageError> {
        self.syncs += 1;
        Ok(())
    }

    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
        Ok(self.current_head(stream))
    }

    fn end(&self) -> Result<End, StorageError> {
        Ok(self.current_end())
    }

    fn digests(
        &self,
        stream: &StreamId,
        generation: u32,
        offset: u64,
        count: usize,
    ) -> Result<Option<Vec<Digest>>, StorageError> {
        Ok(self.stored_digests(stream, generation, offset, count))
    }

    fn store(&mut self, commit: &Commit, at: Timestamp) -> Result<Stored, StorageError> {
        if let Some(stopped) = self.stopped {
            return Ok(Stored::Stopped(stopped));
        }
        let end = self.current_end();
        if end != commit.after() {
            return Ok(Stored::Moved(end));
        }
        if commit
            .streams()
            .any(|(stream, at)| self.current_head(stream) != at)
        {
            return Ok(Stored::HeadMoved);
        }
        let mut stored_bytes = 0;
        for entry in commit.entries() {
            stored_bytes += entry.kept.len();
            let leaf = entry.leaf;
            let generations = self.streams.entry(leaf.stream.clone()).or_default();
            if generations
                .last()
                .is_none_or(|current| current.head.generation != leaf.generation)
            {
                generations.push(Generation {
                    head: Head::empty(leaf.generation),
                    lsns: Vec::new(),
                    appended: at,
                });
            } else {
                generations
                    .last_mut()
                    .expect("a current generation")
                    .appended = at;
            }
            let generation = generations.last_mut().expect("generation pushed above");
            generation.lsns.push(entry.lsn);
            generation.head.push(leaf.len, leaf.digest);
            self.trainable.bytes += entry.kept.trainable();
            self.entries.0.push(entry.to_entry());
        }
        Ok(Stored::Committed {
            end: self.current_end(),
            stored_bytes,
        })
    }

    fn stop(&mut self, operation: OperationId) -> Result<Stopped, StorageError> {
        let stopped = Stopped {
            end: self.current_end(),
            operation,
        };
        self.stopped = Some(stopped);
        Ok(stopped)
    }

    fn resume(&mut self) -> Result<(), StorageError> {
        self.stopped = None;
        Ok(())
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        Ok(self.stopped)
    }

    fn trainable(&self) -> Result<Trainable, StorageError> {
        Ok(self.trainable)
    }

    /// Makes no dictionary, but samples and keeps the numbers as a store does.
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
        if self.stopped.is_some() || !self.trainable.trains_at(trained) {
            return Ok(None);
        }
        let mut sampling = Sampling::new(sample);
        for entry in self.entries.0.iter().rev() {
            if sampling.is_full() {
                break;
            }
            sampling.take(entry.kept.trainable());
        }
        let trained = sampling.check()?.trained(self.trainable, 0);
        self.trainable.trained = self.trainable.bytes;
        Ok(Some(trained))
    }
}

impl LogRead for MemoryLog {
    fn topic(&self) -> TopicId {
        self.topic
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        limit.take(self.entries.from(from).iter().cloned().map(Ok))
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        let Some(generation) = self.generation(stream, generation) else {
            return Ok(Vec::new());
        };
        Ok(generation
            .lsns
            .iter()
            .map(|&lsn| self.entries.get(lsn))
            .filter(|entry| seqs.contains(&entry.seq))
            .map(Entry::meta)
            .collect())
    }

    fn end(&self) -> Result<End, StorageError> {
        Ok(self.current_end())
    }

    fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
        Ok(self.stopped)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        Ok(match lsn {
            Lsn(0) => Some(self.seed),
            lsn => self.entries.find(lsn).map(|entry| entry.topic_chain),
        })
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        let mut streams: Vec<(StreamId, Timestamp)> = self
            .streams
            .iter()
            .filter(|(stream, _)| after.is_none_or(|after| *stream > after))
            .map(|(stream, generations)| (stream.clone(), Self::appended(generations)))
            .collect();
        streams.sort_unstable();
        streams.truncate(limit);
        Ok(streams)
    }

    fn identities(&self) -> Result<Vec<IdentityStreams>, StorageError> {
        let mut identities: BTreeMap<IdentityId, IdentityStreams> = BTreeMap::new();
        for (stream, generations) in &self.streams {
            let appended = Self::appended(generations);
            identities
                .entry(stream.identity)
                .and_modify(|known| {
                    known.streams += 1;
                    known.last_append = known.last_append.max(appended);
                })
                .or_insert(IdentityStreams {
                    identity: stream.identity,
                    streams: 1,
                    last_append: appended,
                });
        }
        Ok(identities.into_values().collect())
    }
}

impl Scrub for MemoryLog {
    fn scrub(&self) -> Result<Report, StorageError> {
        let mut streams: Vec<(&StreamId, &Vec<Generation>)> = self.streams.iter().collect();
        streams.sort_by_key(|(stream, _)| *stream);
        let mut report = Report::default();
        for (stream, generations) in streams {
            report.streams += 1;
            for generation in generations {
                let mut check = GenerationCheck::new(stream.clone(), generation.head.generation);
                for &lsn in &generation.lsns {
                    check.entry(self.entries.get(lsn));
                }
                let (entries, problems) = check.finish(Some(generation.head));
                report.generations += 1;
                report.entries += entries;
                report.problems.extend(problems);
            }
        }
        let mut topic = TopicCheck::new(self.seed);
        for entry in &self.entries.0 {
            topic.entry(entry.lsn, entry.leaf().digest(), entry.topic_chain);
        }
        report.topic_problems = topic.finish();
        Ok(report)
    }
}

/// Every entry in LSN order, so `Lsn(n)` is at index `n - 1`.
#[derive(Debug, Default)]
struct Entries(Vec<Entry>);

impl Entries {
    fn last(&self) -> Option<&Entry> {
        self.0.last()
    }

    fn find(&self, lsn: Lsn) -> Option<&Entry> {
        let index = usize::try_from(lsn.0.checked_sub(1)?).ok()?;
        self.0.get(index)
    }

    fn get(&self, lsn: Lsn) -> &Entry {
        self.find(lsn).expect("LSN indexes the entries")
    }

    /// Returns the entries from `lsn` on.
    fn from(&self, lsn: Lsn) -> &[Entry] {
        let start = usize::try_from(lsn.0.saturating_sub(1)).unwrap_or(usize::MAX);
        &self.0[start.min(self.0.len())..]
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::MemoryLog;
    use crate::index::Timestamp;
    use crate::log::backend::Commit;
    use crate::log::conformance::{APPENDED, RedactSecret, section_of, source, stream};
    use crate::log::section::RestoreError;
    use crate::log::{
        Added, Append, AppendError, Digest, End, Harness, Head, Line, LogRead, LogWrite, Lsn,
        ReadLimit, Stopped, StorageError, Stored, StreamId, TopicId, TrainError, Trainable,
        Trained, Unredacted,
    };
    use crate::registry::OperationId;

    fn memory_log() -> MemoryLog {
        MemoryLog::new(TopicId([7; 16]))
    }

    crate::log_conformance!(memory_log);

    #[test]
    fn an_append_stores_the_bytes_each_line_keeps_after_redaction() {
        let mut log = memory_log();
        let lines = ["a s3cr3t here\n", "plain\n"]
            .map(|line| Line::Whole(Bytes::from_static(line.as_bytes())))
            .to_vec();
        let append = Append::continuing(Head::empty(0), Harness::from("test"), lines);
        let (_, added) = log
            .append(&stream(1, "a"), append, &RedactSecret, APPENDED)
            .unwrap();
        assert_eq!(
            added,
            Added {
                entries: 2,
                line_bytes: 14 + 6,
                stored_bytes: 15 + 6,
            }
        );
    }

    mod logs {
        crate::logs_conformance!(crate::log::MemoryLogs::default);
    }

    /// A log that another append reaches between the decision of the next
    /// append and its store.
    struct Raced {
        log: MemoryLog,
        first: Option<BeforeStore>,
    }

    impl LogWrite for Raced {
        fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
            self.log.head(stream)
        }

        fn end(&self) -> Result<End, StorageError> {
            LogWrite::end(&self.log)
        }

        fn digests(
            &self,
            stream: &StreamId,
            generation: u32,
            offset: u64,
            count: usize,
        ) -> Result<Option<Vec<Digest>>, StorageError> {
            self.log.digests(stream, generation, offset, count)
        }

        fn store(&mut self, commit: &Commit, at: Timestamp) -> Result<Stored, StorageError> {
            if let Some(first) = self.first.take() {
                first(&mut self.log);
            }
            self.log.store(commit, at)
        }

        fn stop(
            &mut self,
            operation: crate::registry::OperationId,
        ) -> Result<Stopped, StorageError> {
            self.log.stop(operation)
        }

        fn resume(&mut self) -> Result<(), StorageError> {
            self.log.resume()
        }

        fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
            LogWrite::stopped(&self.log)
        }

        fn trainable(&self) -> Result<Trainable, StorageError> {
            self.log.trainable()
        }

        fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
            self.log.train(trained, sample)
        }
    }

    type BeforeStore = Box<dyn FnOnce(&mut MemoryLog)>;

    fn appending(stream: StreamId, append: Append) -> BeforeStore {
        Box::new(move |log| {
            log.append(&stream, append, &Unredacted, APPENDED).unwrap();
        })
    }

    fn one(text: &str) -> Append {
        let line = Line::Whole(Bytes::copy_from_slice(text.as_bytes()));
        Append::continuing(Head::empty(0), Harness::from("test"), vec![line])
    }

    #[test]
    fn an_append_fails_and_stores_nothing_when_another_writer_moved_the_log() {
        let (mine, theirs) = (stream(1, "a"), stream(2, "a"));
        for (other, theirs) in [(theirs.clone(), theirs), (mine.clone(), mine.clone())] {
            let mut log = Raced {
                log: memory_log(),
                first: Some(appending(other, one("first\n"))),
            };
            let failed = log.append(&mine, one("first\n"), &Unredacted, APPENDED);
            assert!(
                matches!(&failed, Err(AppendError::Storage(error))
                    if error.to_string().contains("only writer")),
                "{failed:?}"
            );
            let streams: Vec<(Lsn, StreamId)> = log
                .log
                .read(Lsn(0), ReadLimit::UNLIMITED)
                .unwrap()
                .into_iter()
                .map(|entry| (entry.lsn, entry.stream))
                .collect();
            assert_eq!(streams, [(Lsn(1), theirs)]);
        }
        let mut log = Raced {
            log: memory_log(),
            first: Some(stopping()),
        };
        let failed = log.append(&mine, one("first\n"), &Unredacted, APPENDED);
        assert!(
            matches!(&failed, Err(AppendError::Storage(error))
                if error.to_string().contains("only writer")),
            "{failed:?}"
        );
        assert_eq!(log.log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(), []);
    }

    /// A log that fails every call to `failing` and answers the others.
    struct Failing {
        log: MemoryLog,
        failing: &'static str,
    }

    impl Failing {
        fn check(&self, call: &str) -> Result<(), StorageError> {
            if call == self.failing {
                return Err(StorageError::new(call.to_owned()));
            }
            Ok(())
        }
    }

    impl LogWrite for Failing {
        fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError> {
            self.check("head")?;
            self.log.head(stream)
        }

        fn end(&self) -> Result<End, StorageError> {
            self.check("end")?;
            LogWrite::end(&self.log)
        }

        fn digests(
            &self,
            stream: &StreamId,
            generation: u32,
            offset: u64,
            count: usize,
        ) -> Result<Option<Vec<Digest>>, StorageError> {
            self.check("digests")?;
            self.log.digests(stream, generation, offset, count)
        }

        fn store(&mut self, commit: &Commit, at: Timestamp) -> Result<Stored, StorageError> {
            self.check("store")?;
            self.log.store(commit, at)
        }

        fn stop(
            &mut self,
            operation: crate::registry::OperationId,
        ) -> Result<Stopped, StorageError> {
            self.log.stop(operation)
        }

        fn resume(&mut self) -> Result<(), StorageError> {
            self.log.resume()
        }

        fn stopped(&self) -> Result<Option<Stopped>, StorageError> {
            self.check("stopped")?;
            LogWrite::stopped(&self.log)
        }

        fn trainable(&self) -> Result<Trainable, StorageError> {
            self.log.trainable()
        }

        fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError> {
            self.log.train(trained, sample)
        }
    }

    #[test]
    fn an_append_fails_with_the_log_and_stores_nothing() {
        let s = stream(1, "a");
        for failing in ["stopped", "end", "head", "digests", "store"] {
            let mut log = Failing {
                log: memory_log(),
                failing: "",
            };
            log.append(&s, one("first\n"), &Unredacted, APPENDED)
                .unwrap();
            log.failing = failing;
            let append = if failing == "digests" {
                one("first\n")
            } else {
                let head = log.log.head(&s).unwrap().unwrap();
                let line = Line::Whole(Bytes::from_static(b"second\n"));
                Append::continuing(head, Harness::from("test"), vec![line])
            };

            let failed = log.append(&s, append, &Unredacted, APPENDED).unwrap_err();
            assert_eq!(failed.to_string(), failing);
            assert_eq!(log.log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap().len(), 1);
        }
    }

    #[test]
    fn a_restore_fails_with_each_call_its_log_fails() {
        let section = section_of(&source());
        for failing in ["stopped", "end", "head", "store"] {
            let mut log = Failing {
                log: memory_log(),
                failing,
            };
            let after = LogWrite::end(&log.log).unwrap();
            let failed = log.restore(after, section.clone(), APPENDED).unwrap_err();
            assert!(
                matches!(&failed, RestoreError::Storage(error) if error.to_string() == failing),
                "{failed}"
            );
            assert_eq!(log.log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap(), []);
        }
    }

    fn stopping() -> BeforeStore {
        Box::new(|log: &mut MemoryLog| {
            log.stop(OperationId([1; 16])).unwrap();
        })
    }

    #[test]
    fn a_restore_fails_and_stores_nothing_when_another_writer_moved_or_stopped_the_log() {
        let section = section_of(&source());
        for (first, kept) in [(appending(stream(9, "x"), one("x\n")), 1), (stopping(), 0)] {
            let mut log = Raced {
                log: memory_log(),
                first: Some(first),
            };
            let after = LogWrite::end(&log.log).unwrap();
            let failed = log.restore(after, section.clone(), APPENDED);
            assert!(
                matches!(&failed, Err(RestoreError::Storage(error))
                    if error.to_string().contains("only writer")),
                "{failed:?}"
            );
            assert_eq!(
                log.log.read(Lsn(0), ReadLimit::UNLIMITED).unwrap().len(),
                kept
            );
        }
    }

    #[test]
    fn topics_start_their_chains_apart() {
        let one = MemoryLog::new(TopicId([1; 16]));
        let two = MemoryLog::new(TopicId([2; 16]));
        assert_ne!(
            one.topic_chain(Lsn(0)).unwrap(),
            two.topic_chain(Lsn(0)).unwrap()
        );
    }
}
