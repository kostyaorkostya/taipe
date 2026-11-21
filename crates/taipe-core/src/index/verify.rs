//! Checking an index against its log, reading both and writing nothing.

use super::watch::skipped;
use super::{Bump, Checkpoint, Doc, DocId, DocRef, Heartbeat, IndexRead, Kind, Parsers};
use crate::log::{Entry, LogRead, Lsn, ReadLimit, Scrub, StorageError, TopicId};

pub trait ScrubbedLog: LogRead + Scrub {}

impl<T: LogRead + Scrub + ?Sized> ScrubbedLog for T {}

pub type Opened<'a> = (&'a dyn ScrubbedLog, Option<&'a dyn IndexRead>);

pub trait Verifiable {
    fn topics(&mut self) -> Result<Vec<TopicId>, StorageError>;

    /// Returns `None` without a log, and no index while it is missing or has
    /// no header yet.
    fn open(&mut self, topic: TopicId) -> Result<Option<Opened<'_>>, StorageError>;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Finding {
    /// Nothing past it is checked.
    Chain(Lsn),
    /// The first of its copies.
    Missing(DocId),
    Unexplained(DocId),
    /// In fields besides its tool.
    Differs(DocId),
    LaterCopy(DocId),
    Tool(DocId),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Checked {
    /// The one it started after if none was checked.
    pub upto: Lsn,
    pub findings: Vec<Finding>,
    /// Held as a skip's placeholder, so not parsed.
    pub skips: Vec<Lsn>,
}

impl Checked {
    fn at(upto: Lsn) -> Self {
        Self {
            upto,
            findings: Vec::new(),
            skips: Vec::new(),
        }
    }
}

/// Copies and tools resolve against the docs the index holds, which never
/// change once applied.
pub struct Verifier {
    parsers: Parsers,
    batch: ReadLimit,
}

impl Verifier {
    #[must_use]
    pub fn new(parsers: Parsers, batch: ReadLimit) -> Self {
        Self { parsers, batch }
    }

    #[must_use]
    pub fn version(&self) -> u32 {
        self.parsers.version()
    }

    /// Beats `heartbeat` with each entry's LSN before parsing it, and with
    /// `None` once the batch is parsed.
    pub fn check(
        &self,
        log: &dyn LogRead,
        index: &dyn IndexRead,
        after: Lsn,
        upto: Lsn,
        heartbeat: &dyn Heartbeat,
    ) -> Result<Checked, StorageError> {
        let checked = self.batch(log, index, after, upto, heartbeat);
        heartbeat.beat(None);
        checked
    }

    fn batch(
        &self,
        log: &dyn LogRead,
        index: &dyn IndexRead,
        after: Lsn,
        upto: Lsn,
        heartbeat: &dyn Heartbeat,
    ) -> Result<Checked, StorageError> {
        let mut checked = Checked::at(after);
        if after >= upto {
            return Ok(checked);
        }
        let mut entries = log.read(after.next(), self.batch)?;
        entries.retain(|entry| entry.lsn <= upto);
        let Some(last) = entries.last().map(|entry| entry.lsn) else {
            return Ok(checked);
        };
        let start = DocId {
            lsn: after,
            n: u32::MAX,
        };
        let stored = index.scan(Some(start), last, usize::MAX)?;
        let mut chain = index.checkpoint_at_or_before(after)?.topic_chain;
        let arena = Bump::new();
        for entry in &entries {
            chain = chain.link_leaf(entry.leaf().digest());
            let expected = Checkpoint {
                lsn: entry.lsn,
                topic_chain: chain,
            };
            if index.checkpoint_at_or_before(entry.lsn)? != expected {
                checked.findings.push(Finding::Chain(entry.lsn));
                break;
            }
            let held: Vec<&Doc> = stored
                .iter()
                .filter(|doc| doc.id.lsn == entry.lsn)
                .collect();
            checked.upto = entry.lsn;
            if held_as_skip(index, entry, &held)? {
                checked.skips.push(entry.lsn);
                continue;
            }
            heartbeat.beat(Some(entry.lsn));
            let mut parsed = Vec::new();
            self.parsers.parse(entry, &arena, &mut parsed);
            Self::compare(index, &parsed, &held, &mut checked.findings)?;
        }
        Ok(checked)
    }

    fn compare(
        index: &dyn IndexRead,
        parsed: &[DocRef<'_>],
        held: &[&Doc],
        findings: &mut Vec<Finding>,
    ) -> Result<(), StorageError> {
        let mut explained = vec![false; held.len()];
        for doc in parsed {
            let at = held.iter().position(|stored| stored.id == doc.id);
            match index.copy_of(doc.key, doc.id.n)? {
                Some(copy) if copy == doc.id => {
                    let Some(at) = at else {
                        findings.push(Finding::Missing(doc.id));
                        continue;
                    };
                    explained[at] = true;
                    let tool = Self::tool(index, doc)?;
                    let expected = Doc {
                        tool: tool.clone(),
                        ..doc.to_doc()
                    };
                    let stored = held[at];
                    if stored.tool != tool {
                        findings.push(Finding::Tool(doc.id));
                    }
                    let besides_tool = Doc {
                        tool: stored.tool.clone(),
                        ..expected
                    };
                    if besides_tool != *stored {
                        findings.push(Finding::Differs(doc.id));
                    }
                }
                Some(copy) if copy < doc.id => {}
                Some(_) => findings.push(Finding::LaterCopy(doc.id)),
                None => findings.push(Finding::Missing(doc.id)),
            }
        }
        for (stored, explained) in held.iter().zip(explained) {
            if !explained {
                findings.push(Finding::Unexplained(stored.id));
            }
        }
        Ok(())
    }

    fn tool(index: &dyn IndexRead, doc: &DocRef<'_>) -> Result<Option<String>, StorageError> {
        match (doc.tool, doc.kind, doc.call) {
            (None, Kind::ToolOutput, Some(call)) => Ok(index
                .first_call(call)?
                .filter(|&(first, _)| first < doc.id)
                .and_then(|(_, tool)| tool)),
            (tool, _, _) => Ok(tool.map(str::to_owned)),
        }
    }
}

/// A placeholder is keyed by its line, so a line skipped again, as in a
/// rewritten file, holds nothing: its placeholder is a copy of the first.
fn held_as_skip(index: &dyn IndexRead, entry: &Entry, held: &[&Doc]) -> Result<bool, StorageError> {
    let placeholder = skipped(entry);
    match held {
        [only] => Ok(only.view() == placeholder),
        [] => {
            let Some(first) = index.copy_of(placeholder.key, 0)? else {
                return Ok(false);
            };
            if first >= placeholder.id {
                return Ok(false);
            }
            let before = DocId {
                lsn: Lsn(first.lsn.0 - 1),
                n: u32::MAX,
            };
            Ok(index
                .scan(Some(before), first.lsn, usize::MAX)?
                .iter()
                .any(|doc| {
                    doc.id == first
                        && doc.view()
                            == DocRef {
                                id: first,
                                ..placeholder
                            }
                }))
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::index::conformance::{FlakyIndex, Words, apply, doc};
    use std::ops::Range;

    use crate::index::{
        Batch, DocKey, Header, IndexWrite, Indexer, MemoryIndex, Recovery, Skips, Step, Watch,
    };
    use crate::log::conformance::{push, stream};
    use crate::log::{Digest, Entry, EntryMeta, Harness, MemoryLog, StreamId, TopicId};

    const TOPIC: TopicId = TopicId([1; 16]);

    #[derive(Default)]
    struct Beats(RefCell<Vec<Option<Lsn>>>);

    impl Heartbeat for Beats {
        fn beat(&self, parsing: Option<Lsn>) {
            self.0.borrow_mut().push(parsing);
        }
    }

    fn words() -> Harness {
        Harness::from("words")
    }

    fn parsers() -> Parsers {
        Parsers::new(1).with(words(), Box::new(Words))
    }

    fn log_of(lines: &[&str]) -> MemoryLog {
        let mut log = MemoryLog::new(TOPIC);
        for line in lines {
            push(&mut log, &stream(1, "a"), "words", &[format!("{line}\n")]);
        }
        log
    }

    fn built(log: &MemoryLog, skips: &Skips) -> MemoryIndex {
        let indexer = Indexer::new(parsers(), ReadLimit::entries(2));
        let mut index = MemoryIndex::new();
        assert_eq!(indexer.recover(log, &mut index).unwrap(), Recovery::Reset);
        let watch = Watch {
            heartbeat: &(),
            skips,
        };
        while let Step::Indexed(_) = indexer.step(log, &mut index, watch).unwrap() {}
        index
    }

    fn verify(log: &MemoryLog, index: &dyn IndexRead, batch: usize) -> Checked {
        let verifier = Verifier::new(parsers(), ReadLimit::entries(batch));
        let upto = index.position().unwrap().lsn;
        let mut all = Checked::at(Lsn(0));
        loop {
            let checked = verifier.check(log, index, all.upto, upto, &()).unwrap();
            let stuck = checked.upto == all.upto;
            all.upto = checked.upto;
            all.findings.extend(checked.findings);
            all.skips.extend(checked.skips);
            if stuck {
                return all;
            }
        }
    }

    fn id(lsn: u64, n: u32) -> DocId {
        DocId { lsn: Lsn(lsn), n }
    }

    fn holding(log: &MemoryLog, docs: &[Doc]) -> MemoryIndex {
        let mut index = MemoryIndex::new();
        index
            .reset(Header {
                seed: TOPIC.seed(),
                parsers: 1,
            })
            .unwrap();
        let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
        index
            .apply(Batch {
                docs: docs.iter().map(Doc::view).collect(),
                chains: entries.iter().map(|entry| entry.topic_chain).collect(),
            })
            .unwrap();
        index
    }

    const LINES: [&str; 6] = [
        "k1 call x Bash run",
        "k2 output x - ran",
        "k1 other - - copy",
        "k3 output y - none yet",
        "k4 call y Read read",
        "k5 other - - five",
    ];

    #[test]
    fn an_index_its_indexer_built_has_nothing_to_find() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        for batch in [1, 2, 4, 100] {
            assert_eq!(verify(&log, &index, batch), Checked::at(Lsn(6)), "{batch}");
        }
    }

    #[test]
    fn a_check_stops_at_upto_and_at_its_batch_and_beats_each_entry() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let verifier = Verifier::new(parsers(), ReadLimit::entries(4));
        let beats = Beats::default();
        assert_eq!(
            verifier
                .check(&log, &index, Lsn(1), Lsn(3), &beats)
                .unwrap()
                .upto,
            Lsn(3)
        );
        assert_eq!(*beats.0.borrow(), [Some(Lsn(2)), Some(Lsn(3)), None]);
        let checked = verifier.check(&log, &index, Lsn(0), Lsn(6), &()).unwrap();
        assert_eq!(checked.upto, Lsn(4));
        let none = verifier.check(&log, &index, Lsn(6), Lsn(6), &()).unwrap();
        assert_eq!(none.upto, Lsn(6));
    }

    #[test]
    fn docs_the_index_lacks_holds_extra_or_holds_otherwise_are_found() {
        let log = log_of(&["k1 other - - one", "k2 other - - two", "k3 other - - three"]);
        let docs = [
            doc(1, 0, "k1", "one"),
            doc(1, 1, "k9", "extra"),
            doc(3, 0, "k3", "altered"),
        ];
        let index = holding(&log, &docs);
        assert_eq!(
            verify(&log, &index, 10).findings,
            [
                Finding::Unexplained(id(1, 1)),
                Finding::Missing(id(2, 0)),
                Finding::Differs(id(3, 0)),
            ]
        );
    }

    #[test]
    fn a_copy_held_in_place_of_the_first_is_found() {
        let log = log_of(&["k1 other - - one", "k1 other - - copy"]);
        let index = holding(&log, &[doc(2, 0, "k1", "copy")]);
        assert_eq!(
            verify(&log, &index, 10).findings,
            [Finding::LaterCopy(id(1, 0))]
        );
    }

    #[test]
    fn a_tool_other_than_the_first_calls_is_found() {
        let log = log_of(&[
            "c1 call x Bash run",
            "o1 output x - ran",
            "o2 output z - ran",
        ]);
        let call = Doc {
            kind: Kind::ToolCall,
            call: Some("x".to_owned()),
            tool: Some("Bash".to_owned()),
            ..doc(1, 0, "c1", "run")
        };
        let output = |lsn, key: &str, call: &str, tool: Option<&str>| Doc {
            kind: Kind::ToolOutput,
            call: Some(call.to_owned()),
            tool: tool.map(str::to_owned),
            ..doc(lsn, 0, key, "ran")
        };
        let wrong = [
            call,
            output(2, "o1", "x", Some("Read")),
            output(3, "o2", "z", Some("Edit")),
        ];
        let index = holding(&log, &wrong);
        assert_eq!(
            verify(&log, &index, 10).findings,
            [Finding::Tool(id(2, 0)), Finding::Tool(id(3, 0))]
        );
    }

    #[test]
    fn checkpoints_off_the_logs_topic_chain_stop_the_check() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let mut index = MemoryIndex::new();
        index
            .reset(Header {
                seed: TOPIC.seed(),
                parsers: 1,
            })
            .unwrap();
        apply(
            &mut index,
            2,
            [doc(1, 0, "k1", "one"), doc(2, 0, "k2", "two")],
        );
        let checked = verify(&log, &index, 10);
        assert_eq!(checked.findings, [Finding::Chain(Lsn(1))]);
        assert_eq!(checked.upto, Lsn(0));
    }

    #[test]
    fn a_line_skipped_again_after_a_rewrite_is_not_parsed() {
        let log = log_of(&["malformed", "k2 other - - two", "malformed"]);
        let mut skips = Skips::NONE;
        skips.insert(Lsn(1));
        skips.insert(Lsn(3));
        let index = built(&log, &skips);
        assert_eq!(index.scan(Some(id(2, 0)), Lsn(3), 9).unwrap(), []);
        let checked = verify(&log, &index, 10);
        assert_eq!(
            checked,
            Checked {
                upto: Lsn(3),
                findings: Vec::new(),
                skips: vec![Lsn(1), Lsn(3)],
            }
        );
    }

    #[test]
    fn a_line_held_only_later_under_its_placeholders_key_is_no_skip() {
        let log = log_of(&["k1 other - - one", "k2 other - - two", "k2 other - - two"]);
        let line = log.read(Lsn(2), ReadLimit::entries(1)).unwrap().remove(0);
        let later = Doc {
            key: DocKey::Line {
                stream: line.stream.clone(),
                digest: line.digest,
            },
            ..doc(3, 0, "", "later")
        };
        let index = holding(&log, &[doc(1, 0, "k1", "one"), later]);
        let checked = verify(&log, &index, 10);
        assert_eq!(checked.skips, []);
        assert!(checked.findings.contains(&Finding::Missing(id(2, 0))));
    }

    #[test]
    fn a_failure_while_looking_for_a_copied_skip_fails_the_check() {
        let log = log_of(&["malformed", "k2 other - - two", "malformed"]);
        let mut skips = Skips::NONE;
        skips.insert(Lsn(1));
        skips.insert(Lsn(3));
        let index = built(&log, &skips);
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let mut failed = 0;
        for fail in 0.. {
            let flaky = FlakyIndex::new(&index, fail, false);
            match verifier.check(&log, &flaky, Lsn(0), Lsn(3), &()) {
                Err(_) => failed += 1,
                Ok(checked) => {
                    assert_eq!(checked.skips, [Lsn(1), Lsn(3)]);
                    break;
                }
            }
        }
        assert!(failed > 5, "{failed}");
    }

    #[test]
    fn a_failed_check_names_no_entry_on_the_heartbeat() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let mut named = 0;
        for fail in 0..40 {
            let beats = Beats::default();
            let flaky = FlakyIndex::new(&index, fail, false);
            if verifier
                .check(&log, &flaky, Lsn(0), Lsn(6), &beats)
                .is_err()
            {
                let beats = beats.0.borrow();
                if beats.iter().any(Option::is_some) {
                    named += 1;
                    assert_eq!(beats.last(), Some(&None), "{fail}");
                }
            }
        }
        assert!(named > 0);
    }

    #[test]
    fn a_skipped_entry_is_not_parsed_and_is_listed() {
        let log = log_of(&["k1 other - - one", "malformed", "k3 other - - three"]);
        let mut skips = Skips::NONE;
        skips.insert(Lsn(2));
        let index = built(&log, &skips);
        let checked = verify(&log, &index, 10);
        assert_eq!(
            checked,
            Checked {
                upto: Lsn(3),
                findings: Vec::new(),
                skips: vec![Lsn(2)],
            }
        );
        let placeholder = index.scan(Some(id(1, 0)), Lsn(2), 1).unwrap();
        assert_eq!(
            placeholder[0].key,
            DocKey::Line {
                stream: stream(1, "a"),
                digest: log.read(Lsn(2), ReadLimit::entries(1)).unwrap()[0].digest,
            }
        );
    }

    struct FailingLog;

    impl LogRead for FailingLog {
        fn read(&self, _: Lsn, _: ReadLimit) -> Result<Vec<Entry>, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn read_stream(
            &self,
            _: &StreamId,
            _: u32,
            _: Range<u64>,
        ) -> Result<Vec<EntryMeta>, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn topic_chain(&self, _: Lsn) -> Result<Option<Digest>, StorageError> {
            Err(StorageError::new("failing"))
        }
    }

    #[test]
    fn a_failure_of_the_log_or_of_any_read_of_the_index_fails_the_check() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        assert!(
            verifier
                .check(&FailingLog, &index, Lsn(0), Lsn(6), &())
                .is_err()
        );
        let mut fail = 0;
        loop {
            match verifier.check(
                &log,
                &FlakyIndex::new(&index, fail, false),
                Lsn(0),
                Lsn(6),
                &(),
            ) {
                Err(_) => fail += 1,
                Ok(checked) => {
                    assert_eq!(checked, Checked::at(Lsn(6)));
                    assert!(fail > 10, "{fail}");
                    return;
                }
            }
        }
    }

    #[test]
    fn a_doc_the_copy_lookup_finds_and_the_scan_does_not_is_missing() {
        let log = log_of(&["k1 other - - one"]);
        let index = built(&log, &Skips::NONE);
        let hiding = FlakyIndex::new(&index, usize::MAX, true);
        assert_eq!(
            verify(&log, &hiding, 10).findings,
            [Finding::Missing(id(1, 0))]
        );
    }

    #[test]
    fn an_index_past_its_log_is_checked_up_to_the_logs_end() {
        let log = log_of(&["k1 other - - one"]);
        let index = built(&log, &Skips::NONE);
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let checked = verifier.check(&log, &index, Lsn(1), Lsn(9), &()).unwrap();
        assert_eq!(checked, Checked::at(Lsn(1)));
    }
}
