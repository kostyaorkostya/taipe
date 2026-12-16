//! Checking an index against its log, reading both and writing nothing.

use super::watch::skipped;
use super::{
    Bump, Checkpoint, Doc, DocId, DocRef, Header, Heartbeat, IndexRead, Kind, Parsers, Rows,
    SessionHandle, SubagentHandle,
};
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
    /// The row of its session holds other than it was derived from, or is
    /// missing.
    Session(DocId),
    /// The row of its subagent holds other than it was derived from, or is
    /// missing.
    Subagent(DocId),
    /// A row that no doc names.
    UnnamedSession(SessionHandle),
    UnnamedSubagent(SubagentHandle),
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

    /// Returns whether `header` names the parsers and the line ceiling this
    /// verifier checks with; an index built otherwise awaits its rebuild.
    #[must_use]
    pub fn checks(&self, header: &Header) -> bool {
        *header == self.parsers.header(header.topic)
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

    /// Returns a finding for each session and subagent row of `index` that
    /// no doc names, which the docs' checks cannot find.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if `index` fails.
    pub fn rows(&self, index: &dyn IndexRead) -> Result<Vec<Finding>, StorageError> {
        let unnamed = index.unnamed()?;
        Ok(unnamed
            .sessions
            .into_iter()
            .map(Finding::UnnamedSession)
            .chain(unnamed.subagents.into_iter().map(Finding::UnnamedSubagent))
            .collect())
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
        let topic = log.topic();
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
            if entry.kept.is_lost() {
                continue;
            }
            if held_as_skip(index, topic, entry, &held)? {
                checked.skips.push(entry.lsn);
                continue;
            }
            heartbeat.beat(Some(entry.lsn));
            let mut parsed = Vec::new();
            self.parsers.parse(entry, &arena, &mut parsed);
            compare(index, topic, &parsed, &held, &mut checked.findings)?;
        }
        Ok(checked)
    }
}

fn compare(
    index: &dyn IndexRead,
    topic: TopicId,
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
                let tool = tool_of(index, topic, doc)?;
                let expected = Doc {
                    tool: tool.clone(),
                    ..doc.to_doc(topic)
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
                let Rows { session, subagent } = doc.rows(topic);
                if let Some((handle, row)) = session
                    && index.session(handle)? != Some(row)
                {
                    findings.push(Finding::Session(doc.id));
                }
                if let Some((handle, row)) = subagent
                    && index.subagent(handle)? != Some(row)
                {
                    findings.push(Finding::Subagent(doc.id));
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

fn tool_of(
    index: &dyn IndexRead,
    topic: TopicId,
    doc: &DocRef<'_>,
) -> Result<Option<String>, StorageError> {
    match (doc.tool, doc.kind, doc.handles(topic).0, doc.call) {
        (None, Kind::ToolOutput, Some(session), Some(call)) => Ok(index
            .first_call(session, call, doc.id.lsn)?
            .filter(|&(first, _)| first < doc.id)
            .and_then(|(_, tool)| tool)),
        (tool, ..) => Ok(tool.map(str::to_owned)),
    }
}

/// A placeholder is keyed by its line, so a line skipped again, as in a
/// rewritten file, holds nothing: its placeholder is a copy of the first.
fn held_as_skip(
    index: &dyn IndexRead,
    topic: TopicId,
    entry: &Entry,
    held: &[&Doc],
) -> Result<bool, StorageError> {
    let placeholder = skipped(entry);
    match held {
        [only] => Ok(**only == placeholder.to_doc(topic)),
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
                        && *doc
                            == DocRef {
                                id: first,
                                ..placeholder
                            }
                            .to_doc(topic)
                }))
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ops::Range;

    use super::*;
    use crate::index::conformance::{
        FlakyIndex, Parsed, WORDS_TOPIC as TOPIC, apply, doc, holding, words as parsers,
        words_index as built, words_log as log_of,
    };
    use crate::index::{
        DocKey, Header, IndexWrite, MemoryIndex, SessionRow, Skips, SubagentRow, Timestamp, Unnamed,
    };
    use crate::log::conformance::{losing, stream};
    use crate::log::{Digest, End, EntryMeta, MemoryLog, StreamId};

    #[derive(Default)]
    struct Beats(RefCell<Vec<Option<Lsn>>>);

    impl Heartbeat for Beats {
        fn beat(&self, parsing: Option<Lsn>) {
            self.0.borrow_mut().push(parsing);
        }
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

    const LINES: [&str; 6] = [
        "k1 call x Bash run",
        "k2 output x - ran",
        "k1 other - - copy",
        "k3 output y - none yet",
        "k4 call y Read read",
        "k5 other - - five",
    ];

    const SESSIONS: [&str; 3] = [
        "k1@s/a call x Bash run",
        "k2@s output x - ran",
        "k3@t other - - three",
    ];

    fn words() -> crate::log::Harness {
        crate::log::Harness::from("words")
    }

    /// An index that answers for its rows as it is told, and for the rest
    /// as `index` does.
    struct Tampered {
        index: MemoryIndex,
        session: Option<SessionRow>,
        subagent: Option<SubagentRow>,
        unnamed: Unnamed,
    }

    impl IndexRead for Tampered {
        fn header(&self) -> Result<Option<Header>, StorageError> {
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

        fn session(&self, _: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
            Ok(self.session.clone())
        }

        fn subagent(&self, _: SubagentHandle) -> Result<Option<SubagentRow>, StorageError> {
            Ok(self.subagent.clone())
        }

        fn unnamed(&self) -> Result<Unnamed, StorageError> {
            Ok(self.unnamed.clone())
        }
    }

    #[test]
    fn an_index_its_indexer_built_with_sessions_has_nothing_to_find() {
        let log = log_of(&SESSIONS);
        let index = built(&log, &Skips::NONE);
        assert!(
            index
                .scan(None, Lsn::MAX, usize::MAX)
                .unwrap()
                .iter()
                .all(|doc| doc.session.is_some())
        );
        assert_eq!(verify(&log, &index, 2), Checked::at(Lsn(3)));
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        assert_eq!(verifier.rows(&index).unwrap(), []);
    }

    #[test]
    fn a_stored_handle_other_than_its_entry_derives_differs() {
        let log = log_of(&SESSIONS);
        let call = Parsed {
            kind: Kind::ToolCall,
            call: Some("x".to_owned()),
            tool: Some("Bash".to_owned()),
            ..doc(1, 0, "k1", "run").of("another", Some("a"))
        };
        let output = Parsed {
            kind: Kind::ToolOutput,
            call: Some("x".to_owned()),
            ..doc(2, 0, "k2", "ran").of("s", None)
        };
        let index = holding(
            &log,
            &[call, output, doc(3, 0, "k3", "three").of("t", None)],
        );
        assert_eq!(
            verify(&log, &index, 10).findings,
            [Finding::Differs(id(1, 0)), Finding::Subagent(id(1, 0))]
        );
    }

    #[test]
    fn a_row_other_than_its_docs_derive_from_is_found() {
        let log = log_of(&SESSIONS);
        let rows = |session, subagent| Tampered {
            index: built(&log, &Skips::NONE),
            session,
            subagent,
            unnamed: Unnamed::default(),
        };
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let check = |index: &dyn IndexRead| {
            verifier
                .check(&log, index, Lsn(0), Lsn(3), &())
                .unwrap()
                .findings
        };
        assert_eq!(
            check(&rows(None, None)),
            [
                Finding::Session(id(1, 0)),
                Finding::Subagent(id(1, 0)),
                Finding::Session(id(2, 0)),
                Finding::Session(id(3, 0)),
            ]
        );
        let s = SessionRow {
            harness: words(),
            session: "s".to_owned(),
        };
        let a = SubagentRow {
            session: SessionHandle::derive(TOPIC, &words(), "s"),
            agent: "a".to_owned(),
        };
        assert_eq!(
            check(&rows(Some(s.clone()), Some(a.clone()))),
            [Finding::Session(id(3, 0))]
        );
        let elsewhere = SessionRow {
            harness: crate::log::Harness::from("other"),
            ..s.clone()
        };
        assert_eq!(
            check(&rows(Some(elsewhere), Some(a.clone()))),
            [
                Finding::Session(id(1, 0)),
                Finding::Session(id(2, 0)),
                Finding::Session(id(3, 0)),
            ]
        );
        let of_another = SubagentRow {
            session: SessionHandle::derive(TOPIC, &words(), "t"),
            ..a
        };
        assert_eq!(
            check(&rows(Some(s), Some(of_another))),
            [Finding::Subagent(id(1, 0)), Finding::Session(id(3, 0))]
        );
    }

    #[test]
    fn rows_no_doc_names_are_found() {
        let log = log_of(&SESSIONS);
        let session = SessionHandle([1; 16]);
        let subagent = SubagentHandle([2; 16]);
        let tampered = Tampered {
            index: built(&log, &Skips::NONE),
            session: None,
            subagent: None,
            unnamed: Unnamed {
                sessions: vec![session],
                subagents: vec![subagent],
            },
        };
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        assert_eq!(
            verifier.rows(&tampered).unwrap(),
            [
                Finding::UnnamedSession(session),
                Finding::UnnamedSubagent(subagent)
            ]
        );
    }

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
    fn a_tool_other_than_the_first_calls_of_its_session_is_found() {
        let log = log_of(&[
            "c1@s call x Bash run",
            "o1@s output x - ran",
            "o2@s output z - ran",
            "o3@t output x - ran",
            "o4@s output x - ran",
        ]);
        let call = Parsed {
            kind: Kind::ToolCall,
            call: Some("x".to_owned()),
            tool: Some("Bash".to_owned()),
            ..doc(1, 0, "c1", "run").of("s", None)
        };
        let output = |lsn, key: &str, session, call: &str, tool: Option<&str>| Parsed {
            kind: Kind::ToolOutput,
            call: Some(call.to_owned()),
            tool: tool.map(str::to_owned),
            ..doc(lsn, 0, key, "ran").of(session, None)
        };
        let wrong = [
            call,
            output(2, "o1", "s", "x", Some("Read")),
            output(3, "o2", "s", "z", Some("Edit")),
            output(4, "o3", "t", "x", Some("Bash")),
            output(5, "o4", "s", "x", Some("Bash")),
        ];
        let index = holding(&log, &wrong);
        assert_eq!(
            verify(&log, &index, 10).findings,
            [
                Finding::Tool(id(2, 0)),
                Finding::Tool(id(3, 0)),
                Finding::Tool(id(4, 0))
            ]
        );
    }

    #[test]
    fn checkpoints_off_the_logs_topic_chain_stop_the_check() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let mut index = MemoryIndex::new();
        index
            .reset(Header {
                topic: TOPIC,
                parsers: 1,
                line_ceiling: 1 << 20,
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
    fn a_lost_entry_is_not_parsed_and_its_docs_are_not_checked() {
        let log = log_of(&["k1 other - - one", "k2 other - - two", "k3 other - - three"]);
        let index = built(&log, &Skips::NONE);
        let lost = losing(&log, &[Lsn(2)]);
        let checked = verify(&lost, &index, 10);
        assert_eq!(
            checked,
            Checked {
                upto: Lsn(3),
                findings: Vec::new(),
                skips: Vec::new(),
            }
        );
        let broken = holding(&log, &[doc(1, 0, "k1", "one"), doc(3, 0, "k3", "three")]);
        assert_eq!(verify(&lost, &broken, 10).findings, []);
        assert_eq!(
            verify(&log, &broken, 10).findings,
            [Finding::Missing(id(2, 0))]
        );
    }

    #[test]
    fn a_line_held_only_later_under_its_placeholders_key_is_no_skip() {
        let log = log_of(&["k1 other - - one", "k2 other - - two", "k2 other - - two"]);
        let line = log.read(Lsn(2), ReadLimit::entries(1)).unwrap().remove(0);
        let later = Parsed {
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
    fn a_line_held_earlier_under_its_placeholders_key_but_otherwise_is_no_skip() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let line = log.read(Lsn(2), ReadLimit::entries(1)).unwrap().remove(0);
        let earlier = Parsed {
            key: DocKey::Line {
                stream: line.stream.clone(),
                digest: line.digest,
            },
            ..doc(1, 0, "", "earlier")
        };
        let index = holding(&log, &[earlier]);
        let checked = verify(&log, &index, 10);
        assert_eq!(checked.skips, []);
        assert_eq!(
            checked.findings,
            [
                Finding::Missing(id(1, 0)),
                Finding::Unexplained(id(1, 0)),
                Finding::Missing(id(2, 0))
            ]
        );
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
    fn a_failure_while_reading_rows_fails_the_check() {
        let log = log_of(&SESSIONS);
        let index = built(&log, &Skips::NONE);
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let mut failed = 0;
        for fail in 0.. {
            let flaky = FlakyIndex::new(&index, fail, false);
            match verifier.check(&log, &flaky, Lsn(0), Lsn(3), &()) {
                Err(_) => failed += 1,
                Ok(checked) => {
                    assert_eq!(checked, Checked::at(Lsn(3)));
                    break;
                }
            }
        }
        assert!(failed > 10, "{failed}");
        assert!(verifier.rows(&FlakyIndex::new(&index, 0, false)).is_err());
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
        fn topic(&self) -> TopicId {
            TopicId([0; 16])
        }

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

        fn end(&self) -> Result<End, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn stopped(&self) -> Result<Option<crate::log::Stopped>, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn topic_chain(&self, _: Lsn) -> Result<Option<Digest>, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn streams(
            &self,
            _: Option<&StreamId>,
            _: usize,
        ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
            Err(StorageError::new("failing"))
        }

        fn identities(&self) -> Result<Vec<crate::log::IdentityStreams>, StorageError> {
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
