use super::{Batch, Checkpoint, Header, IndexWrite, Parsers};
use crate::log::{LogRead, Lsn, ReadLimit, StorageError};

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
    Indexed(Lsn),
    CaughtUp(Lsn),
}

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("the log disagrees with the index at {0:?}; recover again")]
    Diverged(Lsn),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl Indexer {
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
        let header = Header {
            seed: log
                .topic_chain(Lsn(0))?
                .ok_or_else(|| StorageError::new("log has no topic chain at LSN 0"))?,
            parsers: self.parsers.version(),
        };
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
    /// as the batch's [`ReadLimit`] admits. Relinks the topic chain over them on the way, so the
    /// index only ever holds what extends the chain it already covers.
    ///
    /// # Errors
    ///
    /// Returns [`IndexError::Diverged`] if the log no longer extends the
    /// index's position, and [`IndexError::Storage`] if the log or the index
    /// fails. Nothing is applied in either case.
    pub fn step(&self, log: &dyn LogRead, index: &mut dyn IndexWrite) -> Result<Step, IndexError> {
        let position = index.position()?;
        let entries = log.read(Lsn(position.lsn.0 + 1), self.batch)?;
        let mut upto = position;
        let mut docs = Vec::new();
        for entry in &entries {
            let topic_chain = upto.topic_chain.link_leaf(entry.leaf().digest());
            if entry.lsn.0 != upto.lsn.0 + 1 || entry.topic_chain != topic_chain {
                return Err(IndexError::Diverged(entry.lsn));
            }
            upto = Checkpoint {
                lsn: entry.lsn,
                topic_chain,
            };
            docs.extend(self.parsers.parse(entry));
        }
        if upto == position {
            return Ok(Step::CaughtUp(position.lsn));
        }
        index.apply(Batch { docs, upto })?;
        Ok(Step::Indexed(upto.lsn))
    }
}

fn agrees(log: &dyn LogRead, checkpoint: Checkpoint) -> Result<bool, StorageError> {
    Ok(log.topic_chain(checkpoint.lsn)? == Some(checkpoint.topic_chain))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use bytes::Bytes;

    use super::*;
    use crate::index::{Doc, DocId, DocKey, IndexRead, Kind, MemoryIndex, Parser};
    use crate::log::{
        Append, Appended, Digest, Entry, Harness, IdentityId, Line, LogWrite, MemoryLog, StreamId,
        TopicId,
    };

    const TOPIC: TopicId = TopicId([1; 16]);

    /// Parses `key kind call tool text`, with `-` for no call or tool; the
    /// kind is `call`, `output` or anything else for `Other`.
    struct Words;

    impl Parser for Words {
        fn parse(&self, entry: &Entry) -> Vec<Doc> {
            let line = std::str::from_utf8(&entry.bytes).unwrap().trim_end();
            let [key, kind, call, tool, text] = line.splitn(5, ' ').collect::<Vec<_>>()[..] else {
                panic!("malformed test line {line:?}");
            };
            let some = |word: &str| (word != "-").then(|| word.to_owned());
            vec![Doc {
                id: DocId {
                    lsn: entry.lsn,
                    n: 0,
                },
                key: DocKey::Record(key.to_owned()),
                ts: None,
                session: None,
                agent: None,
                kind: match kind {
                    "call" => Kind::ToolCall,
                    "output" => Kind::ToolOutput,
                    _ => Kind::Other,
                },
                tool: some(tool),
                call: some(call),
                text: text.to_owned(),
                truncated: false,
            }]
        }
    }

    fn words() -> Harness {
        Harness("words".to_owned())
    }

    fn indexer(version: u32, batch: usize) -> Indexer {
        Indexer::new(
            Parsers::new(version).with(words(), Box::new(Words)),
            ReadLimit::entries(batch),
        )
    }

    fn stream(path: &str) -> StreamId {
        StreamId {
            identity: IdentityId(1),
            path: PathBuf::from(path),
        }
    }

    fn append(log: &mut MemoryLog, harness: Harness, path: &str, lines: &[&str]) {
        let stream = stream(path);
        let head = log
            .head(&stream)
            .unwrap()
            .unwrap_or(crate::log::Head::empty(0));
        let lines: Vec<Bytes> = lines
            .iter()
            .map(|line| Bytes::from(format!("{line}\n")))
            .collect();
        let after = lines
            .iter()
            .fold(head.chain, |chain, line| chain.link_line(Digest::of(line)));
        let appended = log
            .append(
                &stream,
                Append {
                    harness,
                    generation: head.generation,
                    start: head.end,
                    before: head.chain,
                    after,
                    lines: lines.into_iter().map(Line::Whole).collect(),
                },
            )
            .unwrap();
        assert!(matches!(appended, Appended::Committed(_)));
    }

    fn log_of(lines: &[&str]) -> MemoryLog {
        let mut log = MemoryLog::new(TOPIC);
        for line in lines {
            append(&mut log, words(), "a", &[line]);
        }
        log
    }

    fn run(indexer: &Indexer, log: &dyn LogRead, index: &mut MemoryIndex) -> Lsn {
        loop {
            if let Step::CaughtUp(lsn) = indexer.step(log, index).unwrap() {
                return lsn;
            }
        }
    }

    fn docs(index: &MemoryIndex) -> Vec<Doc> {
        index.scan(None, Lsn(u64::MAX), usize::MAX).unwrap()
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
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(2))
        );
        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(4))
        );
        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(5))
        );
        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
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
            Parsers::new(1).with(words(), Box::new(Words)),
            ReadLimit {
                entries: usize::MAX,
                bytes: 2 * line,
            },
        );
        let mut index = MemoryIndex::new();
        indexer.recover(&log, &mut index).unwrap();

        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(2))
        );
        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(4))
        );
        assert_eq!(
            indexer.step(&log, &mut index).unwrap(),
            Step::Indexed(Lsn(5))
        );
    }

    #[test]
    fn resumes_where_it_stopped() {
        let mut log = log_of(&LINES[..3]);
        let mut index = built(&indexer(1, 2), &log);
        for line in &LINES[3..] {
            append(&mut log, words(), "a", &[line]);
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
        append(&mut log, Harness("unknown".to_owned()), "b", &["not words"]);
        let index = built(&indexer(1, 10), &log);

        assert_eq!(index.position().unwrap().lsn, Lsn(2));
        assert_eq!(texts(&index), ["one"]);
    }

    #[test]
    fn first_copy_of_a_record_wins() {
        let mut log = log_of(&["k1 other - - first"]);
        append(
            &mut log,
            words(),
            "b",
            &["k1 other - - copy", "k2 other - - next"],
        );
        let index = built(&indexer(1, 1), &log);

        assert_eq!(texts(&index), ["first", "next"]);
    }

    #[test]
    fn tool_output_takes_its_calls_tool() {
        let lines = [
            "k1 call c1 Bash ls",
            "k2 output c1 - file",
            "k3 output c9 - orphan",
            "k4 output c1 Read named",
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
                to: Lsn(2)
            }
        );
        run(&indexer, &rolled_back, &mut index);
        assert_eq!(docs(&index), docs(&built(&indexer, &rolled_back)));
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
            append(&mut other, words(), "a", &[line]);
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
    fn step_refuses_a_log_that_does_not_extend_the_index() {
        let indexer = indexer(1, 2);
        let mut index = built(&indexer, &log_of(&LINES[..2]));
        let diverged = log_of(&[LINES[0], LINES[2], LINES[3]]);

        assert!(matches!(
            indexer.step(&diverged, &mut index),
            Err(IndexError::Diverged(Lsn(3)))
        ));
        assert_eq!(index.position().unwrap().lsn, Lsn(2));
    }
}
