//! Checking an index against its log, reading both and writing nothing.

use super::watch::skipped;
use super::{
    Bump, Checkpoint, Doc, DocId, DocRef, Header, Heartbeat, IndexRead, Kind, Link, LinkRef,
    Parsers, Rows, SessionHandle, Yielded,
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
    /// In fields besides its tool, and besides its time where the time
    /// expected is its entry's stored time, which no chain covers.
    Differs(DocId),
    LaterCopy(DocId),
    Tool(DocId),
    /// The row of its session or of its stored main session holds other
    /// than it was derived from, or is missing.
    Session(DocId),
    /// The parent links the index holds at the entry are not the first ones
    /// it states for children without a link at an earlier LSN.
    Links(Lsn),
    /// A row that no doc names.
    UnnamedSession(SessionHandle),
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
/// change once applied, and links against the links it holds.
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

    /// Returns a finding for each session row of `index` that no doc names,
    /// which the docs' checks cannot find.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if `index` fails.
    pub fn rows(&self, index: &dyn IndexRead) -> Result<Vec<Finding>, StorageError> {
        Ok(index
            .unnamed()?
            .into_iter()
            .map(Finding::UnnamedSession)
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
            let mut parsed = Yielded::default();
            self.parsers.parse(entry, &arena, &mut parsed);
            compare(
                index,
                topic,
                entry,
                &parsed.docs,
                &held,
                &mut checked.findings,
            )?;
            if !links_agree(index, topic, entry.lsn, &parsed.links)? {
                checked.findings.push(Finding::Links(entry.lsn));
            }
        }
        Ok(checked)
    }
}

fn compare(
    index: &dyn IndexRead,
    topic: TopicId,
    entry: &Entry,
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
                let ts = if expected.ts == Some(entry.stored) {
                    stored.ts
                } else {
                    expected.ts
                };
                let compared = Doc {
                    tool: stored.tool.clone(),
                    ts,
                    ..expected
                };
                if compared != *stored {
                    findings.push(Finding::Differs(doc.id));
                }
                let Rows { session, main } = doc.rows(topic);
                for (handle, row) in [session, main].into_iter().flatten() {
                    if index.session(handle)? != Some(row) {
                        findings.push(Finding::Session(doc.id));
                        break;
                    }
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
    let session = doc
        .session
        .map(|session| SessionHandle::derive(topic, doc.harness, session));
    match (doc.tool, doc.kind, session, doc.call) {
        (None, Kind::ToolOutput, Some(session), Some(call)) => Ok(index
            .first_call(session, call, doc.id.lsn)?
            .filter(|&(first, _)| first < doc.id)
            .and_then(|(_, tool)| tool)),
        (tool, ..) => Ok(tool.map(str::to_owned)),
    }
}

/// Returns whether the links `index` holds at `lsn` are, for each child
/// without a link held at an earlier LSN, the first of `stated` that the
/// index would store, and no others.
fn links_agree(
    index: &dyn IndexRead,
    topic: TopicId,
    lsn: Lsn,
    stated: &[LinkRef<'_>],
) -> Result<bool, StorageError> {
    let mut expected: Vec<Link> = Vec::new();
    for link in stated.iter().filter_map(|link| link.to_link(topic)) {
        if expected.iter().any(|first| first.child == link.child)
            || index.link(link.child)?.is_some_and(|held| held.lsn < lsn)
        {
            continue;
        }
        expected.push(link);
    }
    expected.sort_by_key(|link| link.child);
    Ok(index.links_at(lsn)? == expected)
}

/// Placeholders of one line share their key, so a line skipped again, as in
/// a rewritten file, holds nothing: its placeholder is a copy of the first.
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
        FlakyIndex, Parsed, ParsedLink, WORDS_TOPIC as TOPIC, apply, doc, holding, holding_links,
        words as parsers, words_index as built, words_log as log_of,
    };
    use crate::index::{DocKey, Header, IndexWrite, MemoryIndex, SessionRow, Skips, Timestamp};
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
        unnamed: Vec<SessionHandle>,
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

        fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
            Ok(self.unnamed.clone())
        }

        fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
            self.index.link(child)
        }

        fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
            self.index.links_at(lsn)
        }

        fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
            self.index.children(parent)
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
            ..doc(1, 0, "k1", "run").of("another/a", Some("s"))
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
            [
                Finding::Differs(id(1, 0)),
                Finding::Session(id(1, 0)),
                Finding::Links(Lsn(1))
            ]
        );
    }

    #[test]
    fn a_row_other_than_its_docs_derive_from_is_found() {
        let log = log_of(&SESSIONS);
        let rows = |session| Tampered {
            index: built(&log, &Skips::NONE),
            session,
            unnamed: Vec::new(),
        };
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        let check = |index: &dyn IndexRead| {
            verifier
                .check(&log, index, Lsn(0), Lsn(3), &())
                .unwrap()
                .findings
        };
        let every = [
            Finding::Session(id(1, 0)),
            Finding::Session(id(2, 0)),
            Finding::Session(id(3, 0)),
        ];
        assert_eq!(check(&rows(None)), every);
        let row = |session: &str| SessionRow {
            harness: words(),
            session: session.to_owned(),
        };
        assert_eq!(
            check(&rows(Some(row("s")))),
            [Finding::Session(id(1, 0)), Finding::Session(id(3, 0))]
        );
        assert_eq!(
            check(&rows(Some(row("s/a")))),
            every,
            "the stored main session's row is checked too"
        );
        let elsewhere = SessionRow {
            harness: crate::log::Harness::from("other"),
            ..row("s")
        };
        assert_eq!(check(&rows(Some(elsewhere))), every);
    }

    #[test]
    fn rows_no_doc_names_are_found() {
        let log = log_of(&SESSIONS);
        let sessions = [SessionHandle([1; 16]), SessionHandle([2; 16])];
        let tampered = Tampered {
            index: built(&log, &Skips::NONE),
            session: None,
            unnamed: sessions.to_vec(),
        };
        let verifier = Verifier::new(parsers(), ReadLimit::UNLIMITED);
        assert_eq!(
            verifier.rows(&tampered).unwrap(),
            sessions.map(Finding::UnnamedSession)
        );
    }

    const LINKS: [&str; 4] = [
        "k1@s/a other - - one",
        "link s/b>s s/a>t s/b>t",
        "k3@s/a other - - three",
        "link s/c>s/c s/c>s",
    ];

    fn link(lsn: u64, child: &str, parent: &str) -> ParsedLink {
        ParsedLink {
            lsn: Lsn(lsn),
            harness: words(),
            child: child.to_owned(),
            parent: parent.to_owned(),
        }
    }

    #[test]
    fn an_index_its_indexer_built_with_links_has_nothing_to_find() {
        let log = log_of(&LINKS);
        let index = built(&log, &Skips::NONE);
        let child = |child| SessionHandle::derive(TOPIC, &words(), child);
        assert_eq!(index.link(child("s/a")).unwrap().unwrap().lsn, Lsn(1));
        assert_eq!(index.links_at(Lsn(2)).unwrap().len(), 1);
        assert_eq!(index.links_at(Lsn(3)).unwrap(), []);
        assert_eq!(index.link(child("s/c")).unwrap().unwrap().lsn, Lsn(4));
        for batch in [1, 3, 10] {
            assert_eq!(verify(&log, &index, batch), Checked::at(Lsn(4)), "{batch}");
        }
    }

    #[test]
    fn links_the_index_lacks_holds_extra_or_holds_otherwise_are_found() {
        let log = log_of(&LINKS);
        let docs = [
            doc(1, 0, "k1", "one").of("s/a", Some("s")),
            doc(3, 0, "k3", "three").of("s/a", Some("s")),
        ];
        let right = [
            link(1, "s/a", "s"),
            link(2, "s/b", "s"),
            link(4, "s/c", "s"),
        ];
        assert_eq!(
            verify(&log, &holding_links(&log, &docs, &right), 10).findings,
            []
        );
        let cases: [(&[ParsedLink], &[Finding]); 5] = [
            (&right[..2], &[Finding::Links(Lsn(4))]),
            (
                &[
                    link(1, "s/a", "s"),
                    link(2, "s/b", "t"),
                    link(4, "s/c", "s"),
                ],
                &[Finding::Links(Lsn(2))],
            ),
            (
                &[
                    link(1, "s/a", "s"),
                    link(2, "s/b", "s"),
                    link(3, "s/d", "s"),
                    link(4, "s/c", "s"),
                ],
                &[Finding::Links(Lsn(3))],
            ),
            (
                &[
                    link(1, "s/a", "s"),
                    link(3, "s/b", "s"),
                    link(4, "s/c", "s"),
                ],
                &[Finding::Links(Lsn(2)), Finding::Links(Lsn(3))],
            ),
            (
                &[
                    link(2, "s/a", "t"),
                    link(2, "s/b", "s"),
                    link(4, "s/c", "s"),
                ],
                &[Finding::Links(Lsn(1))],
            ),
        ];
        for (links, findings) in cases {
            assert_eq!(
                verify(&log, &holding_links(&log, &docs, links), 10).findings,
                findings,
                "{links:?}"
            );
        }
    }

    #[test]
    fn a_skipped_entry_states_no_link() {
        let log = log_of(&["link s/a>s", "k2@s/a other - - two"]);
        let mut skips = Skips::NONE;
        skips.insert(Lsn(1));
        let index = built(&log, &skips);
        assert_eq!(index.links_at(Lsn(1)).unwrap(), []);
        assert_eq!(
            index.links_at(Lsn(2)).unwrap(),
            [link(2, "s/a", "s").view().to_link(TOPIC).unwrap()]
        );
        let checked = verify(&log, &index, 10);
        assert_eq!(checked.findings, []);
        assert_eq!(checked.skips, [Lsn(1)]);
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
            key: DocKey::Placeholder {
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
            key: DocKey::Placeholder {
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
            DocKey::Placeholder {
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

    /// Parses `key time text` into an `Other` doc dated by `time`, or by the
    /// entry's stored time for a `time` of `-`.
    struct Dated;

    impl crate::index::Parser for Dated {
        fn parse<'b>(&self, entry: &'b Entry, _: &'b Bump, out: &mut Yielded<'b>) {
            let crate::log::Kept::Whole(bytes) = &entry.kept else {
                panic!("test lines are whole");
            };
            let line = std::str::from_utf8(bytes).unwrap().trim_end();
            let [key, time, text] = line.splitn(3, ' ').collect::<Vec<_>>()[..] else {
                panic!("malformed test line {line:?}");
            };
            out.docs.push(DocRef {
                id: DocId {
                    lsn: entry.lsn,
                    n: 0,
                },
                key: crate::index::KeyRef::Record(key),
                ts: Some(if time == "-" {
                    entry.stored
                } else {
                    Timestamp(time.parse().unwrap())
                }),
                harness: &entry.harness,
                session: None,
                main: None,
                kind: Kind::Other,
                tool: None,
                call: None,
                text,
                truncated: false,
            });
        }
    }

    /// Checks `held` against a log of `lines`, each stored at 10.
    fn verify_dated(lines: &[&str], held: &[Parsed]) -> Vec<Finding> {
        let mut log = MemoryLog::new(TOPIC);
        for line in lines {
            crate::log::conformance::push_at(
                &mut log,
                &stream(1, "a"),
                "words",
                &[format!("{line}\n")],
                Timestamp(10),
            );
        }
        let index = holding(&log, held);
        let parsers = crate::index::Parsers::new(1, crate::index::conformance::LINE_CEILING)
            .with(words(), Box::new(Dated));
        let verifier = Verifier::new(parsers, ReadLimit::UNLIMITED);
        verifier
            .check(&log, &index, Lsn(0), index.position().unwrap().lsn, &())
            .unwrap()
            .findings
    }

    fn dated(lsn: u64, key: &str, ts: i64, text: &str) -> Parsed {
        Parsed {
            ts: Some(Timestamp(ts)),
            ..doc(lsn, 0, key, text)
        }
    }

    #[test]
    fn a_doc_dated_by_its_entry_s_stored_time_is_not_checked_for_its_time() {
        let lines = ["k1 - one", "k2 10 two", "k3 - three"];
        let held = [
            dated(1, "k1", 99, "one"),
            dated(2, "k2", 99, "two"),
            dated(3, "k3", 99, "altered"),
        ];
        assert_eq!(verify_dated(&lines, &held), [Finding::Differs(id(3, 0))]);
    }

    #[test]
    fn a_doc_dated_by_its_record_at_another_time_than_its_entry_s_is_checked() {
        let lines = ["k1 7 one", "k2 7 two"];
        let held = [dated(1, "k1", 7, "one"), dated(2, "k2", 99, "two")];
        assert_eq!(verify_dated(&lines, &held), [Finding::Differs(id(2, 0))]);
    }
}
