use super::watch::skipped;
use super::{Batch, Bump, Checkpoint, IndexWrite, Parsers, Watch, Yielded};
use crate::log::{LogRead, Lsn, ReadLimit, StorageError, Thresholds, Trainable};

/// Folds a topic's log into an index, one batch of entries per [`step`],
/// read within a [`ReadLimit`].
///
/// Holds no state between calls, so it can run on any thread or in its own
/// process; the log and the index are passed in.
///
/// [`step`]: Indexer::step
pub struct Indexer {
    parsers: Parsers,
    batch: ReadLimit,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Recovery {
    /// The index had no header, or one for another topic or other parsers,
    /// and starts over from `Lsn(0)`.
    Reset,
    /// The log still holds what the index saw up to its position.
    Resumed(Lsn),
    /// The log no longer holds what the index saw past `to`, typically
    /// after a power loss rolled the log back; the index dropped it.
    Rewound { from: Lsn, to: Lsn },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Step {
    Indexed(Indexed),
    CaughtUp(Lsn),
}

/// A batch [`Indexer::step`] applied: the LSN it indexed up to, its entries
/// and their line bytes, the docs they yielded, placeholder docs of skipped
/// entries included, those docs' doc text bytes, and the entries it indexed
/// whose harness has no parser.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Indexed {
    pub lsn: Lsn,
    pub entries: u64,
    pub line_bytes: u64,
    pub docs: u64,
    pub doc_text_bytes: u64,
    pub unrecognised: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("the log disagrees with the index at LSN {0}; recover again")]
    Diverged(Lsn),
    #[error("the log disagreed with the index at LSN {0} and agreed again on recovery")]
    Damaged(Lsn),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl Indexer {
    /// Returns `index`'s trainable bytes if it is due to train by
    /// [`Thresholds::INDEX`], given the trainable bytes its last training
    /// failed at, if it failed, and those of its skipped training: the later
    /// of the two holds it back.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the index fails.
    pub fn due(
        index: &dyn IndexWrite,
        failed_at: Option<u64>,
    ) -> Result<Option<Trainable>, StorageError> {
        let trainable = index.trainable()?;
        let failed_at = failed_at.max(index.skipped_training()?);
        Ok(trainable
            .is_due_by(Thresholds::INDEX, failed_at)
            .then_some(trainable))
    }

    /// # Panics
    ///
    /// Panics if `batch` admits no entries.
    #[must_use]
    pub fn new(parsers: Parsers, batch: ReadLimit) -> Self {
        assert!(batch.entries > 0, "batch of no entries");
        Self { parsers, batch }
    }

    /// Brings `index` back in line with `log`, which it must be paired with
    /// before the first [`step`](Indexer::step).
    ///
    /// # Errors
    ///
    /// Returns [`IndexError::Storage`] if the log or the index fails.
    pub fn recover(
        &self,
        log: &dyn LogRead,
        index: &mut dyn IndexWrite,
    ) -> Result<Recovery, IndexError> {
        let header = self.parsers.header(log.topic());
        let reset = |index: &mut dyn IndexWrite| {
            index.reset(header)?;
            Ok(Recovery::Reset)
        };
        if index.header()? != Some(header) {
            return reset(index);
        }
        let position = index.position()?;
        if agrees(log, position)? {
            return Ok(Recovery::Resumed(position.lsn));
        }
        let mut good = index.checkpoint_at_or_before(Lsn(0))?;
        if !agrees(log, good)? {
            return reset(index);
        }
        let (mut low, mut high) = (0, position.lsn.0);
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            let checkpoint = index.checkpoint_at_or_before(Lsn(middle))?;
            if agrees(log, checkpoint)? {
                low = middle;
                good = checkpoint;
            } else {
                high = middle;
            }
        }
        index.rewind(good.lsn)?;
        Ok(Recovery::Rewound {
            from: position.lsn,
            to: good.lsn,
        })
    }

    /// Parses and applies the entries after the index's position, as many
    /// as the batch's [`ReadLimit`] admits. Beats `watch`'s heartbeat with
    /// each entry's LSN before parsing it and with `None` once the entries
    /// are parsed, so that a failure while the batch is applied is no
    /// entry's, and puts the skipped doc in place of each entry `watch`
    /// skips and of each lost entry. Relinks the topic chain over them on the way, so the
    /// index only ever holds what extends the chain it already covers.
    ///
    /// # Errors
    ///
    /// Returns [`IndexError::Diverged`] if the log no longer extends the
    /// index's position, and [`IndexError::Storage`] if the log or the index
    /// fails. Nothing is applied in either case.
    pub fn step(
        &self,
        log: &dyn LogRead,
        index: &mut dyn IndexWrite,
        watch: Watch<'_>,
    ) -> Result<Step, IndexError> {
        let position = index.position()?;
        let entries = log.read(position.lsn.next(), self.batch)?;
        let arena = Bump::new();
        let mut upto = position;
        let mut out = Yielded::default();
        let mut chains = Vec::with_capacity(entries.len());
        let mut unrecognised = 0;
        for entry in &entries {
            let topic_chain = upto.topic_chain.link_leaf(entry.leaf().digest());
            if entry.lsn.0 != upto.lsn.0 + 1 || entry.topic_chain != topic_chain {
                return Err(IndexError::Diverged(entry.lsn));
            }
            upto = Checkpoint {
                lsn: entry.lsn,
                topic_chain,
            };
            chains.push(topic_chain);
            if watch.skips.contains(entry.lsn) || entry.kept.is_lost() {
                out.docs.push(skipped(entry));
            } else {
                watch.heartbeat.beat(Some(entry.lsn));
                if !self.parsers.parse(entry, &arena, &mut out) {
                    unrecognised += 1;
                }
            }
        }
        watch.heartbeat.beat(None);
        if chains.is_empty() {
            return Ok(Step::CaughtUp(position.lsn));
        }
        let indexed = Indexed {
            lsn: upto.lsn,
            entries: chains.len() as u64,
            line_bytes: entries.iter().map(|entry| entry.len).sum(),
            docs: out.docs.len() as u64,
            doc_text_bytes: out.docs.iter().map(|doc| doc.text.len() as u64).sum(),
            unrecognised,
        };
        index.apply(Batch {
            docs: out.docs,
            links: out.links,
            chains,
        })?;
        Ok(Step::Indexed(indexed))
    }
}

fn agrees(log: &dyn LogRead, checkpoint: Checkpoint) -> Result<bool, StorageError> {
    Ok(log.topic_chain(checkpoint.lsn)? == Some(checkpoint.topic_chain))
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::index::conformance::{DatedLines, Words};
    use crate::index::{
        Doc, DocId, IndexRead, Kind, Link, MemoryIndex, SessionHandle, Skips, Timestamp,
    };
    use crate::log::conformance::{losing, push, push_at, stream};
    use crate::log::{Harness, MemoryLog, TopicId, TrainError, Trainable, Trained};

    const TOPIC: TopicId = TopicId([1; 16]);

    fn words() -> Harness {
        Harness::from("words")
    }

    fn indexer(version: u32, batch: usize) -> Indexer {
        Indexer::new(
            Parsers::new(version, 1 << 20).with(words(), Box::new(Words)),
            ReadLimit::entries(batch),
        )
    }

    fn append(log: &mut MemoryLog, harness: &str, path: &str, lines: &[&str]) {
        let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
        push(log, &stream(1, path), harness, &lines);
    }

    fn log_of(lines: &[&str]) -> MemoryLog {
        let mut log = MemoryLog::new(TOPIC);
        for line in lines {
            append(&mut log, "words", "a", &[line]);
        }
        log
    }

    fn run(indexer: &Indexer, log: &dyn LogRead, index: &mut MemoryIndex) -> Lsn {
        loop {
            if let Step::CaughtUp(lsn) = indexer.step(log, index, Watch::NONE).unwrap() {
                return lsn;
            }
        }
    }

    /// Returns the step that indexes `lines` up to `lsn`, yielding a doc of
    /// each of `texts`.
    fn indexed(lsn: u64, lines: &[&str], texts: &[&str]) -> Step {
        Step::Indexed(Indexed {
            lsn: Lsn(lsn),
            entries: lines.len() as u64,
            line_bytes: lines.iter().map(|line| line.len() as u64 + 1).sum(),
            docs: texts.len() as u64,
            doc_text_bytes: texts.iter().map(|text| text.len() as u64).sum(),
            unrecognised: 0,
        })
    }

    fn docs(index: &MemoryIndex) -> Vec<Doc> {
        index.scan(None, Lsn::MAX, usize::MAX).unwrap()
    }

    fn texts(index: &MemoryIndex) -> Vec<String> {
        docs(index).into_iter().map(|doc| doc.text).collect()
    }

    fn built(indexer: &Indexer, log: &dyn LogRead) -> MemoryIndex {
        let mut index = MemoryIndex::new();
        assert_eq!(indexer.recover(log, &mut index).unwrap(), Recovery::Reset);
        run(indexer, log, &mut index);
        index
    }

    const LINES: [&str; 5] = [
        "k1 other - - one",
        "k2 other - - two",
        "k3 other - - three",
        "k4 other - - four",
        "k5 other - - five",
    ];

    #[test]
    fn indexes_the_whole_log_in_batches() {
        let log = log_of(&LINES);
        let indexer = indexer(1, 2);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();

        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(2, &LINES[..2], &["one", "two"])
        );
        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(4, &LINES[2..4], &["three", "four"])
        );
        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(5, &LINES[4..], &["five"])
        );
        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            Step::CaughtUp(Lsn(5))
        );
        assert_eq!(texts(&index), ["one", "two", "three", "four", "five"]);
        assert_eq!(
            Some(index.position().unwrap().topic_chain),
            log.topic_chain(Lsn(5)).unwrap()
        );
    }

    #[test]
    fn byte_limit_splits_batches() {
        let log = log_of(&LINES);
        let line = LINES[0].len() as u64 + 1;
        let indexer = Indexer::new(
            Parsers::new(1, 1 << 20).with(words(), Box::new(Words)),
            ReadLimit {
                entries: usize::MAX,
                bytes: 2 * line,
            },
        );
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();

        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(2, &LINES[..2], &["one", "two"])
        );
        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(4, &LINES[2..4], &["three", "four"])
        );
        assert_eq!(
            indexer.step(&log, &mut index, Watch::NONE).unwrap(),
            indexed(5, &LINES[4..], &["five"])
        );
    }

    #[test]
    fn resumes_where_it_stopped() {
        let mut log = log_of(&LINES[..3]);
        let mut index = built(&indexer(1, 2), &log);
        for line in &LINES[3..] {
            append(&mut log, "words", "a", &[line]);
        }

        let indexer = indexer(1, 2);
        assert_eq!(
            indexer.recover(&log, &mut index).unwrap(),
            Recovery::Resumed(Lsn(3))
        );
        assert_eq!(run(&indexer, &log, &mut index), Lsn(5));
        assert_eq!(docs(&index), docs(&built(&indexer, &log)));
    }

    #[test]
    fn other_harnesses_advance_the_watermark_without_docs() {
        let mut log = log_of(&LINES[..1]);
        append(&mut log, "unknown", "b", &["not words"]);
        let index = built(&indexer(1, 10), &log);

        assert_eq!(index.position().unwrap().lsn, Lsn(2));
        assert_eq!(texts(&index), ["one"]);
    }

    #[test]
    fn a_batch_counts_the_entries_indexed_whose_harness_has_no_parser() {
        let mut log = log_of(&LINES[..1]);
        append(&mut log, "unknown", "b", &["not words", "nor these"]);
        let indexer = indexer(1, 10);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();

        let Step::Indexed(batch) = indexer.step(&log, &mut index, Watch::NONE).unwrap() else {
            panic!("a batch");
        };
        assert_eq!(batch.entries, 3);
        assert_eq!(batch.unrecognised, 2);
    }

    #[test]
    fn a_skipped_or_lost_entry_of_a_harness_with_no_parser_is_not_counted() {
        let mut log = log_of(&LINES[..2]);
        append(&mut log, "unknown", "b", &["skipped", "lost", "parsed"]);
        let log = losing(&log, &[Lsn(4)]);
        let indexer = indexer(1, 10);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();
        let mut skips = Skips::default();
        skips.insert(Lsn(3));
        let watch = Watch {
            heartbeat: &(),
            skips: &skips,
        };

        let Step::Indexed(batch) = indexer.step(&log, &mut index, watch).unwrap() else {
            panic!("a batch");
        };
        assert_eq!(batch.unrecognised, 1);
    }

    #[test]
    fn first_copy_of_a_record_wins() {
        let mut log = log_of(&["k1 other - - first"]);
        append(
            &mut log,
            "words",
            "b",
            &["k1 other - - copy", "k2 other - - next"],
        );
        let index = built(&indexer(1, 1), &log);

        assert_eq!(texts(&index), ["first", "next"]);
    }

    #[test]
    fn tool_output_takes_its_calls_tool() {
        let lines = [
            "k1@s call c1 Bash ls",
            "k2@s output c1 - file",
            "k3@s output c9 - orphan",
            "k4@s output c1 Read named",
        ];
        for batch in [1, 10] {
            let index = built(&indexer(1, batch), &log_of(&lines));
            let tools: Vec<_> = docs(&index).into_iter().map(|doc| doc.tool).collect();
            assert_eq!(
                tools,
                [
                    Some("Bash".to_owned()),
                    Some("Bash".to_owned()),
                    None,
                    Some("Read".to_owned())
                ],
                "batch of {batch}"
            );
        }
    }

    #[test]
    fn ids_are_cut_at_a_character_boundary() {
        let long = |max: usize| format!("{}é{}", "a".repeat(max - 1), "b".repeat(10));
        let (long_session, long_tool) = (
            long(Parsers::MAX_SESSION_ID_BYTES),
            long(Parsers::MAX_TOOL_AND_CALL_BYTES),
        );
        let line = format!("k1@{long_session} call {long_tool} {long_tool} text");
        let long_parent = "p".repeat(Parsers::MAX_SESSION_ID_BYTES + 10);
        let links = format!("link {long_session}>{long_parent}");
        let index = built(&indexer(1, 1), &log_of(&[&line, &links]));
        let [doc] = &docs(&index)[..] else {
            panic!("one doc");
        };
        let cut = |max: usize| "a".repeat(max - 1);
        let cut_tool = cut(Parsers::MAX_TOOL_AND_CALL_BYTES);
        assert_eq!(doc.call.as_deref(), Some(cut_tool.as_str()));
        assert_eq!(doc.tool.as_deref(), Some(cut_tool.as_str()));
        let handle = |id: &str| SessionHandle::derive(TOPIC, &words(), id);
        let cut_session = handle(&cut(Parsers::MAX_SESSION_ID_BYTES));
        assert_eq!(doc.session, Some(cut_session));
        assert_eq!(
            index.link(cut_session).unwrap(),
            Some(Link {
                child: cut_session,
                parent: handle(&long_parent[..Parsers::MAX_SESSION_ID_BYTES]),
                lsn: Lsn(2),
            })
        );
    }

    #[test]
    fn rewinds_past_entries_a_rollback_replaced() {
        let indexer = indexer(1, 2);
        let mut index = built(&indexer, &log_of(&LINES));
        let rolled_back = log_of(&[
            LINES[0],
            LINES[1],
            LINES[2],
            "k6 other - - six",
            "k7 other - - seven",
            "k8 other - - eight",
        ]);

        assert_eq!(
            indexer.recover(&rolled_back, &mut index).unwrap(),
            Recovery::Rewound {
                from: Lsn(5),
                to: Lsn(3)
            }
        );
        run(&indexer, &rolled_back, &mut index);
        assert_eq!(docs(&index), docs(&built(&indexer, &rolled_back)));
    }

    #[test]
    fn keeps_the_first_stored_time_of_entries_stored_again_at_a_later_time() {
        let indexer = Indexer::new(
            Parsers::new(1, 1 << 20).with("dated".into(), Box::new(DatedLines)),
            ReadLimit::entries(2),
        );
        let stored_again_from = |n: usize| {
            let mut log = MemoryLog::new(TOPIC);
            for (i, line) in LINES.iter().enumerate() {
                let at = Timestamp(if i < n { 10 } else { 20 });
                push_at(
                    &mut log,
                    &stream(1, "a"),
                    "dated",
                    &[format!("{line}\n")],
                    at,
                );
            }
            log
        };
        let mut index = built(&indexer, &stored_again_from(LINES.len()));
        let stored_again = stored_again_from(3);

        assert_eq!(
            indexer.recover(&stored_again, &mut index).unwrap(),
            Recovery::Resumed(Lsn(5))
        );
        run(&indexer, &stored_again, &mut index);
        let dates = |docs: &[Doc]| docs.iter().map(|doc| doc.ts).collect::<Vec<_>>();
        assert_eq!(dates(&docs(&index)), [Some(Timestamp(10)); 5]);
        let rebuilt = docs(&built(&indexer, &stored_again));
        assert_eq!(
            dates(&rebuilt),
            [10, 10, 10, 20, 20].map(|at| Some(Timestamp(at)))
        );
        let undated = |docs: Vec<Doc>| {
            docs.into_iter()
                .map(|doc| Doc { ts: None, ..doc })
                .collect::<Vec<_>>()
        };
        assert_eq!(undated(docs(&index)), undated(rebuilt));
    }

    #[test]
    fn rewinds_to_a_shorter_log() {
        let indexer = indexer(1, 1);
        let mut index = built(&indexer, &log_of(&LINES));
        let shorter = log_of(&LINES[..3]);

        assert_eq!(
            indexer.recover(&shorter, &mut index).unwrap(),
            Recovery::Rewound {
                from: Lsn(5),
                to: Lsn(3)
            }
        );
        assert_eq!(texts(&index), ["one", "two", "three"]);
    }

    #[test]
    fn rewinds_past_an_earlier_divergence_with_the_same_tail() {
        let indexer = indexer(1, 1);
        let mut index = built(&indexer, &log_of(&LINES));
        let reordered = log_of(&[LINES[0], LINES[2], LINES[1], LINES[3], LINES[4]]);

        assert_eq!(
            indexer.recover(&reordered, &mut index).unwrap(),
            Recovery::Rewound {
                from: Lsn(5),
                to: Lsn(1)
            }
        );
    }

    #[test]
    fn resets_for_another_topics_log() {
        let indexer = indexer(1, 2);
        let mut index = built(&indexer, &log_of(&LINES));
        let mut other = MemoryLog::new(TopicId([2; 16]));
        for line in LINES {
            append(&mut other, "words", "a", &[line]);
        }

        assert_eq!(
            indexer.recover(&other, &mut index).unwrap(),
            Recovery::Reset
        );
        assert_eq!(index.position().unwrap().lsn, Lsn(0));
        assert_eq!(docs(&index), []);
    }

    #[test]
    fn resets_for_new_parsers() {
        let log = log_of(&LINES);
        let mut index = built(&indexer(1, 2), &log);

        assert_eq!(
            indexer(2, 2).recover(&log, &mut index).unwrap(),
            Recovery::Reset
        );
    }

    #[test]
    fn resets_for_another_line_ceiling() {
        let log = log_of(&LINES);
        let mut index = built(&indexer(1, 2), &log);
        let lower = Indexer::new(
            Parsers::new(1, 4352).with(words(), Box::new(Words)),
            ReadLimit::entries(2),
        );

        assert_eq!(lower.recover(&log, &mut index).unwrap(), Recovery::Reset);
        assert_eq!(index.header().unwrap().unwrap().line_ceiling, 4352);
        assert_eq!(index.position().unwrap().lsn, Lsn(0));
    }

    #[test]
    fn step_refuses_a_log_that_does_not_extend_the_index() {
        let indexer = indexer(1, 2);
        let mut index = built(&indexer, &log_of(&LINES[..2]));
        let diverged = log_of(&[LINES[0], LINES[2], LINES[3]]);

        assert!(matches!(
            indexer.step(&diverged, &mut index, Watch::NONE),
            Err(IndexError::Diverged(Lsn(3)))
        ));
        assert_eq!(index.position().unwrap().lsn, Lsn(2));
    }

    #[derive(Default)]
    struct Beats(std::cell::RefCell<Vec<Option<Lsn>>>);

    impl crate::index::Heartbeat for Beats {
        fn beat(&self, parsing: Option<Lsn>) {
            self.0.borrow_mut().push(parsing);
        }
    }

    #[test]
    fn beats_before_each_entry_and_after_each_batch() {
        let log = log_of(&LINES);
        let indexer = indexer(1, 2);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();
        let beats = Beats::default();
        let watch = Watch {
            heartbeat: &beats,
            skips: &Skips::NONE,
        };

        while let Step::Indexed(_) = indexer.step(&log, &mut index, watch).unwrap() {}
        assert_eq!(
            beats.0.into_inner(),
            [
                Some(Lsn(1)),
                Some(Lsn(2)),
                None,
                Some(Lsn(3)),
                Some(Lsn(4)),
                None,
                Some(Lsn(5)),
                None,
                None,
            ]
        );
    }

    /// An index that records the heartbeat's last beat as each batch is
    /// applied.
    struct Applying<'a> {
        index: MemoryIndex,
        beats: &'a Beats,
        during: Vec<Option<Lsn>>,
    }

    impl IndexRead for Applying<'_> {
        fn header(&self) -> Result<Option<crate::index::Header>, StorageError> {
            self.index.header()
        }

        fn position(&self) -> Result<Checkpoint, StorageError> {
            self.index.position()
        }

        fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
            self.index.checkpoint_at_or_before(lsn)
        }

        fn scan(
            &self,
            after: Option<DocId>,
            upto: Lsn,
            limit: usize,
        ) -> Result<Vec<Doc>, StorageError> {
            self.index.scan(after, upto, limit)
        }

        fn session(
            &self,
            handle: crate::index::SessionHandle,
        ) -> Result<Option<crate::index::SessionRow>, StorageError> {
            self.index.session(handle)
        }

        fn unnamed(&self) -> Result<Vec<crate::index::SessionHandle>, StorageError> {
            self.index.unnamed()
        }

        fn link(
            &self,
            child: crate::index::SessionHandle,
        ) -> Result<Option<crate::index::Link>, StorageError> {
            self.index.link(child)
        }

        fn links_at(&self, lsn: Lsn) -> Result<Vec<crate::index::Link>, StorageError> {
            self.index.links_at(lsn)
        }

        fn children(
            &self,
            parent: crate::index::SessionHandle,
        ) -> Result<Vec<crate::index::Link>, StorageError> {
            self.index.children(parent)
        }
    }

    impl IndexWrite for Applying<'_> {
        fn reset(&mut self, header: crate::index::Header) -> Result<(), StorageError> {
            self.index.reset(header)
        }

        fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError> {
            let last = self.beats.0.borrow().last().copied().flatten();
            self.during.push(last);
            self.index.apply(batch)
        }

        fn rewind(&mut self, to: Lsn) -> Result<(), StorageError> {
            self.index.rewind(to)
        }

        fn trainable(&self) -> Result<Trainable, StorageError> {
            self.index.trainable()
        }

        fn train(&mut self, sample: u64) -> Result<Option<Trained>, TrainError> {
            self.index.train(sample)
        }

        fn skipped_training(&self) -> Result<Option<u64>, StorageError> {
            self.index.skipped_training()
        }

        fn skip_training(&mut self, trained: u64) -> Result<(), StorageError> {
            self.index.skip_training(trained)
        }
    }

    #[test]
    fn a_skipped_training_holds_the_index_until_it_is_due_past_it() {
        use crate::index::conformance::{HEADER, apply, doc};
        let mut index = MemoryIndex::new();
        index.reset(HEADER).unwrap();
        let grow = |index: &mut MemoryIndex, to: u64| {
            let from = index.position().unwrap().lsn.0 + 1;
            let docs: Vec<_> = (from..=to)
                .map(|lsn| doc(lsn, 0, &format!("k{lsn}"), &"x".repeat(16 << 10)))
                .collect();
            apply(index, to, docs);
            index.trainable().unwrap().bytes
        };
        let skipped = grow(&mut index, 6);
        assert!(Indexer::due(&index, None).unwrap().is_some());
        index.skip_training(skipped).unwrap();
        assert_eq!(Indexer::due(&index, None).unwrap(), None);

        grow(&mut index, 23);
        assert_eq!(Indexer::due(&index, None).unwrap(), None);
        let past = grow(&mut index, 24);
        assert_eq!(
            Indexer::due(&index, Some(1)).unwrap().map(|due| due.bytes),
            Some(past),
            "the skipped training is the later"
        );
        assert_eq!(
            Indexer::due(&index, Some(past)).unwrap(),
            None,
            "the failed training is the later"
        );
    }

    #[test]
    fn no_entry_is_named_while_a_batch_is_applied() {
        let log = log_of(&LINES);
        let indexer = indexer(1, 2);
        let beats = Beats::default();
        let mut index = Applying {
            index: MemoryIndex::new(),
            beats: &beats,
            during: Vec::new(),
        };
        indexer.recover(&log, &mut index).unwrap();
        let watch = Watch {
            heartbeat: &beats,
            skips: &Skips::NONE,
        };
        while let Step::Indexed(_) = indexer.step(&log, &mut index, watch).unwrap() {}
        assert_eq!(index.during, [None, None, None]);
    }

    #[test]
    fn a_skipped_entry_is_not_parsed_and_says_why() {
        let mut lines = LINES;
        lines[2] = "a line that panics the parser";
        let log = log_of(&lines);
        let indexer = indexer(1, 16);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();
        let mut skips = Skips::default();
        skips.insert(Lsn(3));
        let beats = Beats::default();
        let watch = Watch {
            heartbeat: &beats,
            skips: &skips,
        };

        assert_eq!(
            indexer.step(&log, &mut index, watch).unwrap(),
            indexed(5, &lines, &["one", "two", "[SKPPD]", "four", "five"])
        );
        let skipped = &docs(&index)[2];
        assert_eq!(skipped.id, DocId { lsn: Lsn(3), n: 0 });
        assert_eq!(skipped.kind, Kind::Other);
        assert_eq!(skipped.text, "[SKPPD]");
        assert!(!beats.0.into_inner().contains(&Some(Lsn(3))));
    }

    /// Returns the texts an index holds of the line `text` appended twice to
    /// one stream, under a parser that keys its doc by line, when `skipped`
    /// are skipped.
    fn texts_of_a_line_twice(skipped: &[u64]) -> Vec<String> {
        let indexer = Indexer::new(
            Parsers::new(1, 1 << 20).with("dated".into(), Box::new(DatedLines)),
            ReadLimit::entries(16),
        );
        let mut log = MemoryLog::new(TOPIC);
        append(&mut log, "dated", "a", &["text", "text"]);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();
        let mut skips = Skips::default();
        for &lsn in skipped {
            skips.insert(Lsn(lsn));
        }
        let watch = Watch {
            heartbeat: &(),
            skips: &skips,
        };
        while let Step::Indexed(_) = indexer.step(&log, &mut index, watch).unwrap() {}
        texts(&index)
    }

    #[test]
    fn a_line_parsed_after_its_earlier_skip_is_indexed() {
        assert_eq!(texts_of_a_line_twice(&[1]), ["[SKPPD]", "text"]);
    }

    #[test]
    fn a_line_skipped_after_it_was_parsed_holds_its_placeholder() {
        assert_eq!(texts_of_a_line_twice(&[2]), ["text", "[SKPPD]"]);
    }

    #[test]
    fn a_line_skipped_twice_keeps_one_placeholder() {
        assert_eq!(texts_of_a_line_twice(&[1, 2]), ["[SKPPD]"]);
    }

    #[test]
    fn a_lost_entry_is_not_parsed_and_holds_the_skipped_doc() {
        let log = losing(&log_of(&LINES), &[Lsn(3)]);
        let indexer = indexer(1, 16);
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();
        let beats = Beats::default();
        let watch = Watch {
            heartbeat: &beats,
            skips: &Skips::NONE,
        };

        assert_eq!(
            indexer.step(&log, &mut index, watch).unwrap(),
            indexed(5, &LINES, &["one", "two", "[SKPPD]", "four", "five"])
        );
        let entry = log.read(Lsn(3), ReadLimit::entries(1)).unwrap().remove(0);
        assert!(entry.kept.is_lost());
        let held: Vec<Doc> = docs(&index)
            .into_iter()
            .filter(|doc| doc.id.lsn == Lsn(3))
            .collect();
        assert_eq!(held, [skipped(&entry).to_doc(TOPIC)]);
        assert!(!beats.0.into_inner().contains(&Some(Lsn(3))));
    }

    #[test]
    fn index_error_formats_lsn_in_decimal() {
        let diverged = IndexError::Diverged(Lsn(3)).to_string();
        assert_eq!(
            diverged,
            "the log disagrees with the index at LSN 3; recover again"
        );
        assert!(!diverged.contains("Lsn("), "{diverged}");

        let damaged = IndexError::Damaged(Lsn(42)).to_string();
        assert_eq!(
            damaged,
            "the log disagreed with the index at LSN 42 and agreed again on recovery"
        );
        assert!(!damaged.contains("Lsn("), "{damaged}");
    }
}
