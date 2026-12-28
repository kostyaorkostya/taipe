//! The verifier: while the server runs, checks every topic's index against
//! its log and scrubs the log, writing nothing.

use std::thread;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::Beat;
use taipe_core::clock::Clock;
use taipe_core::index::{
    Finding, Heartbeat, IndexRead, Parsers, ScrubbedLog, Verifiable, Verifier,
};
use taipe_core::log::{Lsn, ReadLimit, StorageError, TopicId};
use tracing::{debug, error, info, warn};

use crate::indexer::{TopicBeat, Watchdog};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "Config::default_enabled")]
    pub enabled: bool,
    /// From the start of one pass to the start of the next.
    #[serde(
        default = "Config::default_every",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub every: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: Self::default_enabled(),
            every: Self::default_every(),
        }
    }
}

impl Config {
    fn default_enabled() -> bool {
        true
    }

    fn default_every() -> Duration {
        Duration::from_hours(1)
    }
}

const STOP_POLL: Duration = Duration::from_millis(250);

/// Where the verifier's pass is, kept across the verifier's restarts: the
/// topic it is in, and how many verifiers began that topic.
pub trait Place {
    fn place(&self) -> Option<(TopicId, u64)>;
    /// Records that a verifier begins `topic`, the `tries`-th to.
    fn begin(&self, topic: TopicId, tries: u64);
    /// Records that a pass ended.
    fn end(&self);
}

/// `crashed` names the entry a verifier before this one was parsing when it
/// failed, which this one reports and passes over once.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the verifier"
)]
pub fn run(
    config: &Config,
    batch: ReadLimit,
    topics: &mut dyn Verifiable,
    parsers: Parsers,
    progress: &dyn Watchdog,
    place: &dyn Place,
    crashed: Option<(TopicId, Lsn)>,
    stop: &dyn Fn() -> bool,
    clock: &dyn Clock,
    beat: &dyn Beat,
    every: Duration,
) {
    if let Some((topic, lsn)) = crashed {
        error!(
            %topic,
            lsn = lsn.0,
            "the verifier failed parsing an entry the indexer had parsed"
        );
    }
    let mut pass = Pass {
        verifier: Verifier::new(parsers, batch),
        crashed,
        stop,
    };
    progress.serving();
    while !stop() {
        let started = clock.now();
        pass.over(topics, progress, place);
        let elapsed = || clock.now().saturating_duration_since(started);
        while !stop() && elapsed() < config.every {
            thread::sleep(
                STOP_POLL
                    .min(every)
                    .min(config.every.saturating_sub(elapsed())),
            );
            beat.beat();
        }
    }
}

struct Pass<'a> {
    verifier: Verifier,
    crashed: Option<(TopicId, Lsn)>,
    stop: &'a dyn Fn() -> bool,
}

impl Pass<'_> {
    /// Verifies every topic `topics` lists, in the order of their ids,
    /// going on from the topic `place` names: a topic two verifiers began
    /// already is passed over and reported.
    fn over(&mut self, topics: &mut dyn Verifiable, progress: &dyn Watchdog, place: &dyn Place) {
        let listed = match topics.topics() {
            Ok(listed) => listed,
            Err(error) => {
                warn!(%error, "cannot list the topics to verify");
                return;
            }
        };
        let resumed = place.place();
        for topic in listed {
            if (self.stop)() {
                return;
            }
            match resumed {
                Some((at, _)) if topic < at => continue,
                Some((at, tries)) if topic == at && tries >= 2 => {
                    warn!(
                        %topic,
                        "the verifier passed over a topic two verifiers began and did not finish"
                    );
                    continue;
                }
                Some((at, tries)) if topic == at => place.begin(topic, tries + 1),
                _ => place.begin(topic, 1),
            }
            let (log, index) = match topics.open(topic) {
                Ok(Some(opened)) => opened,
                Ok(None) => continue,
                Err(error) => {
                    warn!(%topic, %error, "cannot open the topic to verify");
                    continue;
                }
            };
            let beat = TopicBeat {
                topic,
                watchdog: progress,
            };
            match index.map(|index| self.index(topic, log, index, &beat)) {
                None => {}
                Some(Ok(Some((upto, findings)))) => {
                    info!(%topic, upto = upto.0, findings, "verified the index");
                }
                Some(Ok(None)) => {
                    info!(
                        %topic,
                        "the index awaits its build, or its rebuild for other parsers or another line ceiling"
                    );
                }
                Some(Err(error)) => warn!(%topic, %error, "cannot verify the index"),
            }
            Self::scrub(topic, log);
        }
        place.end();
    }

    fn scrub(topic: TopicId, log: &dyn ScrubbedLog) {
        match log.scrub() {
            Ok(report) if report.problems.is_empty() && report.topic_problems.is_empty() => {
                debug!(%topic, entries = report.entries, "the log scrubs clean");
            }
            Ok(report) => {
                let first = report
                    .topic_problems
                    .first()
                    .map(|problem| format!("{problem:?}"))
                    .or_else(|| {
                        report
                            .problems
                            .first()
                            .map(|problem| format!("{:?}", problem.kind))
                    });
                error!(
                    %topic,
                    problems = report.problems.len() + report.topic_problems.len(),
                    first = first.as_deref(),
                    "the log does not scrub clean"
                );
            }
            Err(error) => warn!(%topic, %error, "cannot scrub the log"),
        }
    }

    /// A batch with findings is checked again and only what that finds
    /// again is reported, since the index can change between two reads.
    /// The rows no doc names are read once the docs are checked up to the
    /// position, which a `Chain` finding keeps a check from reaching, and
    /// reported likewise.
    fn index(
        &mut self,
        topic: TopicId,
        log: &dyn ScrubbedLog,
        index: &dyn IndexRead,
        beat: &dyn Heartbeat,
    ) -> Result<Option<(Lsn, usize)>, StorageError> {
        if !index
            .header()?
            .is_some_and(|header| self.verifier.checks(&header))
        {
            return Ok(None);
        }
        let position = index.position()?.lsn;
        let mut after = Lsn(0);
        let mut findings = 0;
        while after < position && !(self.stop)() {
            let crashed = self
                .crashed
                .filter(|&(at, lsn)| at == topic && lsn > after && lsn <= position)
                .map(|(_, lsn)| lsn);
            let upto = crashed.map_or(position, |lsn| Lsn(lsn.0 - 1));
            let checked = self.verifier.check(log, index, after, upto, beat)?;
            let diverged = checked
                .findings
                .iter()
                .any(|finding| matches!(finding, Finding::Chain(_)));
            if !checked.findings.is_empty() {
                let again = self.verifier.check(log, index, after, upto, beat)?;
                for finding in checked
                    .findings
                    .iter()
                    .filter(|f| again.findings.contains(f))
                {
                    findings += 1;
                    Self::report(topic, *finding);
                }
            }
            let stuck = checked.upto == after;
            after = checked.upto;
            if after == upto
                && let Some(lsn) = crashed
            {
                self.crashed = None;
                after = lsn;
            } else if stuck || diverged {
                break;
            }
        }
        if after == position && !(self.stop)() {
            let unnamed = self.verifier.rows(index)?;
            if !unnamed.is_empty() {
                let again = self.verifier.rows(index)?;
                for finding in unnamed.iter().filter(|f| again.contains(f)) {
                    findings += 1;
                    Self::report(topic, *finding);
                }
            }
        }
        Ok(Some((after, findings)))
    }

    fn report(topic: TopicId, finding: Finding) {
        match finding {
            Finding::Chain(lsn) => error!(
                %topic,
                lsn = lsn.0,
                "the index's checkpoint is not the log's topic chain"
            ),
            Finding::Missing(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index lacks a doc its entry parses to"
            ),
            Finding::Unexplained(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index holds a doc its entry does not parse to"
            ),
            Finding::Differs(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index holds a doc other than its entry parses to"
            ),
            Finding::LaterCopy(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index holds a later copy of a doc in its place"
            ),
            Finding::Tool(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index holds a doc with another tool than its call gives"
            ),
            Finding::Session(id) => error!(
                %topic,
                lsn = id.lsn.0,
                n = id.n,
                "the index holds a row of a doc's session or stored main session other than its entry parses to"
            ),
            Finding::Links(lsn) => error!(
                %topic,
                lsn = lsn.0,
                "the index holds links other than its entry states"
            ),
            Finding::UnnamedSession(handle) => error!(
                %topic,
                session = %handle,
                "the index holds a session row that no doc names"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::io;
    use std::ops::Range;
    use std::sync::{Arc, Mutex};

    use taipe_core::index::conformance::{
        FlakyIndex, Parsed, WORDS_TOPIC as TOPIC, apply, doc, holding, holding_links, link,
        words as parsers, words_index as built, words_log as log_of,
    };
    use taipe_core::index::{Batch, DocId, Header, IndexWrite, MemoryIndex, Skips};
    use taipe_core::index::{Link, Opened, SessionHandle, SessionRow};
    use taipe_core::log::conformance::stream;
    use taipe_core::log::{
        Digest, Entry, EntryMeta, LogRead, MemoryLog, Problem, ProblemKind, Report, Scrub,
        StreamId, TopicProblem,
    };
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::heartbeat::testing::Still;
    use crate::indexer::Suspect;

    enum Opens {
        Fails,
        Missing,
        Unindexed,
        Holds,
    }

    struct Fake<'a> {
        listed: bool,
        opens: Opens,
        log: &'a dyn ScrubbedLog,
        index: &'a dyn IndexRead,
    }

    impl<'a> Fake<'a> {
        fn holding(log: &'a dyn ScrubbedLog, index: &'a dyn IndexRead) -> Self {
            Self {
                listed: true,
                opens: Opens::Holds,
                log,
                index,
            }
        }
    }

    impl Verifiable for Fake<'_> {
        fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
            if self.listed {
                Ok(vec![TOPIC])
            } else {
                Err(StorageError::new("unlisted"))
            }
        }

        fn open(&mut self, topic: TopicId) -> Result<Option<Opened<'_>>, StorageError> {
            assert_eq!(topic, TOPIC);
            match self.opens {
                Opens::Fails => Err(StorageError::new("unopened")),
                Opens::Missing => Ok(None),
                Opens::Unindexed => Ok(Some((self.log, None))),
                Opens::Holds => Ok(Some((self.log, Some(self.index)))),
            }
        }
    }

    struct Scrubbed<'a> {
        log: &'a MemoryLog,
        report: Option<Report>,
    }

    impl LogRead for Scrubbed<'_> {
        fn topic(&self) -> TopicId {
            self.log.topic()
        }

        fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
            self.log.read(from, limit)
        }

        fn read_stream(
            &self,
            stream: &StreamId,
            generation: u32,
            seqs: Range<u64>,
        ) -> Result<Vec<EntryMeta>, StorageError> {
            self.log.read_stream(stream, generation, seqs)
        }

        fn end(&self) -> Result<taipe_core::log::End, StorageError> {
            LogRead::end(self.log)
        }

        fn stopped(&self) -> Result<Option<taipe_core::log::Stopped>, StorageError> {
            LogRead::stopped(self.log)
        }

        fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
            self.log.topic_chain(lsn)
        }

        fn streams(
            &self,
            after: Option<&StreamId>,
            limit: usize,
        ) -> Result<Vec<(StreamId, taipe_core::index::Timestamp)>, StorageError> {
            self.log.streams(after, limit)
        }

        fn identities(&self) -> Result<Vec<taipe_core::log::IdentityStreams>, StorageError> {
            self.log.identities()
        }
    }

    impl Scrub for Scrubbed<'_> {
        fn scrub(&self) -> Result<Report, StorageError> {
            self.report
                .clone()
                .ok_or_else(|| StorageError::new("unscrubbed"))
        }
    }

    #[derive(Clone, Default)]
    struct Reports(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Reports {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Reports {
        type Writer = Self;

        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    fn reported(run: impl FnOnce()) -> String {
        let reports = Reports::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(reports.clone())
            .with_max_level(tracing::Level::DEBUG)
            .finish();
        tracing::subscriber::with_default(subscriber, run);
        String::from_utf8(reports.0.lock().unwrap().clone()).unwrap()
    }

    /// Records each beat, and how many it had recorded when it was told the
    /// verifier serves.
    #[derive(Default)]
    struct Progress(
        RefCell<Vec<Option<(TopicId, Suspect)>>>,
        std::cell::Cell<Option<usize>>,
    );

    impl Watchdog for Progress {
        fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
            self.0.borrow_mut().push(suspect);
        }

        fn skips(&self, _: TopicId) -> &Skips {
            unreachable!("the verifier skips what the index holds as skipped")
        }

        fn training_skip(&self, _: TopicId) -> Option<u64> {
            unreachable!("the verifier trains nothing")
        }

        fn clear_training_skip(&self, _: TopicId) {
            unreachable!("the verifier trains nothing")
        }

        fn serving(&self) {
            self.1.set(Some(self.0.borrow().len()));
        }
    }

    impl Progress {
        fn parsed(&self) -> Vec<Lsn> {
            self.0
                .borrow()
                .iter()
                .flatten()
                .map(|&(_, suspect)| match suspect {
                    Suspect::Entry(lsn) => lsn,
                    Suspect::Training { .. } => unreachable!("the verifier trains nothing"),
                })
                .collect()
        }
    }

    fn pass(crashed: Option<(TopicId, Lsn)>) -> Pass<'static> {
        Pass {
            verifier: Verifier::new(parsers(), ReadLimit::entries(2)),
            crashed,
            stop: &|| false,
        }
    }

    fn index(pass: &mut Pass<'_>, log: &MemoryLog, index: &MemoryIndex) -> (Lsn, usize) {
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        pass.index(TOPIC, log, index, &beat).unwrap().unwrap()
    }

    const LINES: [&str; 5] = [
        "c1 call x Bash run",
        "o1 output x - ran",
        "c1 other - - copy",
        "k4 other - - four",
        "k5 other - - five",
    ];

    #[test]
    fn an_index_is_checked_to_its_position_and_beats_each_entry() {
        let log = log_of(&LINES);
        let built = built(&log, &Skips::NONE);
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        assert_eq!(
            pass(None).index(TOPIC, &log, &built, &beat).unwrap(),
            Some((Lsn(5), 0))
        );
        assert_eq!(progress.parsed(), [Lsn(1), Lsn(2), Lsn(3), Lsn(4), Lsn(5)]);
    }

    #[test]
    fn what_an_index_holds_otherwise_is_counted() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let held = holding(&log, &[doc(1, 0, "k1", "altered"), doc(2, 0, "k2", "two")]);
        assert_eq!(index(&mut pass(None), &log, &held), (Lsn(2), 1));
    }

    /// An index that holds, for its first `reads` reads of them, two
    /// sessions no doc names.
    struct Unnaming {
        index: MemoryIndex,
        reads: Cell<usize>,
    }

    impl IndexRead for Unnaming {
        fn header(&self) -> Result<Option<Header>, StorageError> {
            self.index.header()
        }

        fn position(&self) -> Result<taipe_core::index::Checkpoint, StorageError> {
            self.index.position()
        }

        fn checkpoint_at_or_before(
            &self,
            lsn: Lsn,
        ) -> Result<taipe_core::index::Checkpoint, StorageError> {
            self.index.checkpoint_at_or_before(lsn)
        }

        fn scan(
            &self,
            after: Option<DocId>,
            upto: Lsn,
            limit: usize,
        ) -> Result<Vec<taipe_core::index::Doc>, StorageError> {
            self.index.scan(after, upto, limit)
        }

        fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
            self.index.session(handle)
        }

        fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
            let reads = self.reads.get();
            if reads == 0 {
                return self.index.unnamed();
            }
            self.reads.set(reads - 1);
            Ok(vec![SessionHandle([1; 16]), SessionHandle([2; 16])])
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

    fn unnamed_checked(index: &dyn IndexRead, log: &MemoryLog) -> Option<(Lsn, usize)> {
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        pass(None).index(TOPIC, log, index, &beat).unwrap()
    }

    #[test]
    fn rows_no_doc_names_are_reported_once_found_again() {
        let log = log_of(&["k1@s/a other - - one", "k2@t other - - two"]);
        let unnaming = |reads| Unnaming {
            index: built(&log, &Skips::NONE),
            reads: Cell::new(reads),
        };
        let mut found = None;
        let reports = reported(|| found = unnamed_checked(&unnaming(2), &log));
        assert_eq!(found, Some((Lsn(2), 2)));
        assert!(
            reports.contains("the index holds a session row that no doc names"),
            "{reports}"
        );
        assert!(
            reports.contains(&format!("session={}", hex::encode([1; 16]))),
            "{reports}"
        );
        assert!(
            reports.contains(&format!("session={}", hex::encode([2; 16]))),
            "{reports}"
        );
        assert_eq!(unnamed_checked(&unnaming(1), &log), Some((Lsn(2), 0)));
        assert_eq!(unnamed_checked(&unnaming(0), &log), Some((Lsn(2), 0)));
    }

    #[test]
    fn rows_are_not_read_past_a_broken_chain() {
        let log = log_of(&["k1@s other - - one", "k2@t other - - two"]);
        let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
        let mut off = MemoryIndex::new();
        off.reset(Header {
            topic: TOPIC,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
        let docs = [doc(1, 0, "k1", "one").of("s", None)];
        off.apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            links: Vec::new(),
            chains: vec![entries[1].topic_chain, entries[1].topic_chain],
        })
        .unwrap();
        let unnaming = Unnaming {
            index: off,
            reads: Cell::new(2),
        };
        assert_eq!(unnamed_checked(&unnaming, &log), Some((Lsn(0), 1)));
        assert_eq!(unnaming.reads.get(), 2);
    }

    #[test]
    fn rows_are_not_read_past_a_chain_broken_at_the_last_entry_nor_once_stopped() {
        let log = log_of(&["k1@s other - - one", "k2@t other - - two"]);
        let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
        let mut off = MemoryIndex::new();
        off.reset(Header {
            topic: TOPIC,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
        let docs = [
            doc(1, 0, "k1", "one").of("s", None),
            doc(2, 0, "k2", "two").of("t", None),
        ];
        off.apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            links: Vec::new(),
            chains: vec![entries[0].topic_chain, entries[0].topic_chain],
        })
        .unwrap();
        let unnaming = Unnaming {
            index: off,
            reads: Cell::new(2),
        };
        assert_eq!(unnamed_checked(&unnaming, &log), Some((Lsn(1), 1)));
        assert_eq!(unnaming.reads.get(), 2);

        let unnaming = Unnaming {
            index: built(&log, &Skips::NONE),
            reads: Cell::new(2),
        };
        let asked = Cell::new(0);
        let stop = || {
            asked.set(asked.get() + 1);
            asked.get() > 1
        };
        let mut stopping = Pass {
            verifier: Verifier::new(parsers(), ReadLimit::entries(2)),
            crashed: None,
            stop: &stop,
        };
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        assert_eq!(
            stopping.index(TOPIC, &log, &unnaming, &beat).unwrap(),
            Some((Lsn(2), 0))
        );
        assert_eq!(asked.get(), 2);
        assert_eq!(unnaming.reads.get(), 2);
    }

    #[test]
    fn a_doc_whose_session_row_differs_is_reported() {
        let log = log_of(&["k1@s other - - one"]);
        let held = holding(&log, &[doc(1, 0, "k1", "one").of("t", None)]);
        let mut found = None;
        let reports = reported(|| found = Some(index(&mut pass(None), &log, &held)));
        assert_eq!(found, Some((Lsn(1), 2)));
        assert!(
            reports.contains(
                "the index holds a row of a doc's session or stored main session other than its \
                 entry parses to"
            ),
            "{reports}"
        );
    }

    #[test]
    fn a_doc_whose_stored_main_session_row_differs_is_reported() {
        let log = log_of(&["k1@s/a other - - one"]);
        let held = holding_links(
            &log,
            &[doc(1, 0, "k1", "one").of("s/a", Some("b"))],
            &[link(1, "s/a", "s")],
        );
        let mut found = None;
        let reports = reported(|| found = Some(index(&mut pass(None), &log, &held)));
        assert_eq!(found, Some((Lsn(1), 2)));
        assert!(
            reports.contains(
                "the index holds a row of a doc's session or stored main session other than its \
                 entry parses to"
            ),
            "{reports}"
        );
        assert!(!reports.contains("links"), "{reports}");
    }

    #[test]
    fn links_other_than_an_entry_states_are_reported() {
        let log = log_of(&["link s/a>s"]);
        let held = holding(&log, &[]);
        let mut found = None;
        let reports = reported(|| found = Some(index(&mut pass(None), &log, &held)));
        assert_eq!(found, Some((Lsn(1), 1)));
        assert!(
            reports.contains("the index holds links other than its entry states"),
            "{reports}"
        );
        assert!(reports.contains("lsn=1"), "{reports}");
    }

    #[test]
    fn the_entry_a_verifier_failed_on_is_passed_over_once() {
        let log = log_of(&["k1 other - - one", "malformed", "k3 other - - three"]);
        let held = holding(&log, &[doc(1, 0, "k1", "one"), doc(3, 0, "k3", "three")]);
        let mut crashed = pass(Some((TOPIC, Lsn(2))));
        assert_eq!(index(&mut crashed, &log, &held), (Lsn(3), 0));
        assert_eq!(crashed.crashed, None);

        let mut at_first = pass(Some((TOPIC, Lsn(1))));
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        let short = log_of(&["malformed"]);
        assert_eq!(
            at_first
                .index(TOPIC, &short, &holding(&short, &[]), &beat)
                .unwrap(),
            Some((Lsn(1), 0))
        );
        assert_eq!(progress.parsed(), Vec::<Lsn>::new());

        let other = TopicId([9; 16]);
        let mut elsewhere = pass(Some((other, Lsn(2))));
        let mut skips = Skips::NONE;
        skips.insert(Lsn(2));
        assert_eq!(
            index(&mut elsewhere, &log, &built(&log, &skips)),
            (Lsn(3), 0)
        );
        assert_eq!(elsewhere.crashed, Some((other, Lsn(2))));
    }

    #[test]
    fn an_index_without_a_header_is_not_checked() {
        let log = log_of(&LINES);
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        let unstarted = MemoryIndex::new();
        assert_eq!(
            pass(None).index(TOPIC, &log, &unstarted, &beat).unwrap(),
            None
        );
    }

    #[test]
    fn a_run_passes_over_every_topic_until_stopped() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let mut topics = Fake::holding(&log, &index);
        let progress = Progress::default();
        let asked = RefCell::new(0);
        let stop = || {
            *asked.borrow_mut() += 1;
            *asked.borrow() > 30
        };
        let config = Config {
            enabled: true,
            every: Duration::from_millis(1),
        };
        let reports = reported(|| {
            run(
                &config,
                ReadLimit::entries(2),
                &mut topics,
                parsers(),
                &progress,
                &Placed::default(),
                Some((TOPIC, Lsn(9))),
                &stop,
                &taipe_core::clock::SystemClock,
                &(),
                Duration::MAX,
            );
        });
        assert!(progress.parsed().contains(&Lsn(5)));
        assert!(reports.contains("the verifier failed parsing an entry the indexer had parsed"));
        assert!(reports.contains("the log scrubs clean"));
        assert!(reports.contains("verified the index"));
    }

    #[test]
    fn a_stop_ends_a_pass_between_topics() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let progress = Progress::default();
        let mut stopped = Pass {
            verifier: Verifier::new(parsers(), ReadLimit::entries(2)),
            crashed: None,
            stop: &|| true,
        };
        stopped.over(
            &mut Fake::holding(&log, &index),
            &progress,
            &Placed::default(),
        );
        assert_eq!(progress.parsed(), Vec::<Lsn>::new());
    }

    #[test]
    fn a_pass_reports_what_it_cannot_list_open_scrub_or_verify() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let progress = Progress::default();
        let over = |mut topics: Fake<'_>| {
            reported(|| pass(None).over(&mut topics, &progress, &Placed::default()))
        };

        let unlisted = Fake {
            listed: false,
            ..Fake::holding(&log, &index)
        };
        assert!(over(unlisted).contains("cannot list the topics to verify"));
        let unopened = Fake {
            opens: Opens::Fails,
            ..Fake::holding(&log, &index)
        };
        assert!(over(unopened).contains("cannot open the topic to verify"));
        let missing = Fake {
            opens: Opens::Missing,
            ..Fake::holding(&log, &index)
        };
        assert_eq!(over(missing), "");

        let unscrubbed = Scrubbed {
            log: &log,
            report: None,
        };
        assert!(over(Fake::holding(&unscrubbed, &index)).contains("cannot scrub the log"));
        let gap = Scrubbed {
            log: &log,
            report: Some(Report {
                topic_problems: vec![TopicProblem::Gap {
                    expected: Lsn(2),
                    found: Lsn(3),
                }],
                ..Report::default()
            }),
        };
        let reports = over(Fake::holding(&gap, &index));
        assert!(
            reports.contains("the log does not scrub clean"),
            "{reports}"
        );
        assert!(reports.contains(&format!("topic={TOPIC}")), "{reports}");
        assert!(reports.contains("problems=1"), "{reports}");
        assert!(
            reports.contains(r#"first="Gap { expected: Lsn(2), found: Lsn(3) }""#),
            "{reports}"
        );
        assert!(!reports.contains("Some("), "{reports}");
        assert!(!reports.contains("TopicId("), "{reports}");
        let digest = Scrubbed {
            log: &log,
            report: Some(Report {
                problems: vec![Problem {
                    stream: stream(1, "a"),
                    generation: 0,
                    kind: ProblemKind::StoredDigest { seq: 0 },
                }],
                ..Report::default()
            }),
        };
        let reports = over(Fake::holding(&digest, &index));
        assert!(
            reports.contains(r#"first="StoredDigest { seq: 0 }""#),
            "{reports}"
        );
        assert!(!reports.contains("Some("), "{reports}");

        let unindexed = Fake {
            opens: Opens::Unindexed,
            ..Fake::holding(&gap, &index)
        };
        let reports = over(unindexed);
        assert!(
            reports.contains("the log does not scrub clean"),
            "{reports}"
        );
        assert!(!reports.contains("verified the index"), "{reports}");
        let mut rebuilt = built(&log, &Skips::NONE);
        rebuilt
            .reset(Header {
                topic: TOPIC,
                parsers: 2,
                line_ceiling: 1 << 20,
            })
            .unwrap();
        let reports = over(Fake::holding(&log, &rebuilt));
        assert!(
            reports
                .contains("the index awaits its build, or its rebuild for other parsers or another line ceiling"),
            "{reports}"
        );

        let failing = FlakyIndex::new(&index, 0, false);
        assert!(over(Fake::holding(&log, &failing)).contains("cannot verify the index"));
    }

    #[test]
    fn a_failure_of_either_check_of_a_batch_fails_the_index() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let held = holding(&log, &[doc(1, 0, "k1", "altered"), doc(2, 0, "k2", "two")]);
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        let mut failed = 0;
        for fail in 0.. {
            let flaky = FlakyIndex::new(&held, fail, false);
            match pass(None).index(TOPIC, &log, &flaky, &beat) {
                Err(_) => failed += 1,
                Ok(done) => {
                    assert_eq!(done, Some((Lsn(2), 1)));
                    break;
                }
            }
        }
        assert!(failed > 6, "{failed}");
    }

    #[test]
    fn a_chain_broken_past_the_first_entry_is_reported_once() {
        let log = log_of(&["k1 other - - one", "k2 other - - two", "k3 other - - three"]);
        let entries = log.read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
        let mut off = MemoryIndex::new();
        off.reset(Header {
            topic: TOPIC,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
        let docs = [
            doc(1, 0, "k1", "one"),
            doc(2, 0, "k2", "two"),
            doc(3, 0, "k3", "three"),
        ];
        off.apply(Batch {
            docs: docs.iter().map(Parsed::view).collect(),
            links: Vec::new(),
            chains: vec![
                entries[0].topic_chain,
                entries[0].topic_chain,
                entries[2].topic_chain,
            ],
        })
        .unwrap();
        assert_eq!(index(&mut pass(None), &log, &off), (Lsn(1), 1));
    }

    #[test]
    fn an_index_of_other_parsers_awaits_its_rebuild() {
        let log = log_of(&LINES);
        let mut other = built(&log, &Skips::NONE);
        other
            .reset(Header {
                topic: TOPIC,
                parsers: 2,
                line_ceiling: 1 << 20,
            })
            .unwrap();
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        assert_eq!(pass(None).index(TOPIC, &log, &other, &beat).unwrap(), None);
        assert_eq!(progress.parsed(), Vec::<Lsn>::new());
    }

    #[test]
    fn an_index_under_another_line_ceiling_awaits_its_rebuild() {
        let log = log_of(&LINES);
        let progress = Progress::default();
        let beat = TopicBeat {
            topic: TOPIC,
            watchdog: &progress,
        };
        let own = built(&log, &Skips::NONE);
        assert!(
            pass(None)
                .index(TOPIC, &log, &own, &beat)
                .unwrap()
                .is_some()
        );
        let mut other = built(&log, &Skips::NONE);
        other
            .reset(Header {
                line_ceiling: 4352,
                ..own.header().unwrap().unwrap()
            })
            .unwrap();
        let parsed = progress.parsed().len();
        assert_eq!(pass(None).index(TOPIC, &log, &other, &beat).unwrap(), None);
        assert_eq!(progress.parsed().len(), parsed);
    }

    #[test]
    fn checkpoints_off_the_logs_chain_end_the_index_at_the_first() {
        let log = log_of(&["k1 other - - one", "k2 other - - two"]);
        let mut off = MemoryIndex::new();
        off.reset(Header {
            topic: TOPIC,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
        apply(
            &mut off,
            2,
            [doc(1, 0, "k1", "one"), doc(2, 0, "k2", "two")],
        );
        let reports = reported(|| {
            assert_eq!(index(&mut pass(None), &log, &off), (Lsn(0), 1));
        });
        assert!(reports.contains("the index's checkpoint is not the log's topic chain"));
    }

    #[test]
    fn each_finding_is_reported_with_its_entry() {
        let id = |lsn| DocId {
            lsn: Lsn(lsn),
            n: 3,
        };
        let findings = [
            (
                Finding::Chain(Lsn(1)),
                "the index's checkpoint is not the log's topic chain",
            ),
            (
                Finding::Missing(id(2)),
                "the index lacks a doc its entry parses to",
            ),
            (
                Finding::Unexplained(id(3)),
                "the index holds a doc its entry does not parse to",
            ),
            (
                Finding::Differs(id(4)),
                "the index holds a doc other than its entry parses to",
            ),
            (
                Finding::LaterCopy(id(5)),
                "the index holds a later copy of a doc in its place",
            ),
            (
                Finding::Tool(id(6)),
                "the index holds a doc with another tool than its call gives",
            ),
        ];
        for (lsn, (finding, message)) in (1..).zip(findings) {
            let reports = reported(|| Pass::report(TOPIC, finding));
            assert!(reports.contains(message), "{reports}");
            assert!(reports.contains(&format!("lsn={lsn}")), "{reports}");
        }
    }

    #[test]
    fn a_verifier_is_on_by_default_once_an_hour() {
        let config: Config = toml::from_str("").unwrap();
        assert!(config.enabled);
        assert_eq!(config.every, Duration::from_hours(1));
        let off: Config = toml::from_str("enabled = false\nevery = \"5m\"").unwrap();
        assert!(!off.enabled);
        assert_eq!(off.every, Duration::from_mins(5));
    }

    /// Counts its beats.
    #[derive(Default)]
    struct Counting(std::cell::Cell<u32>);

    impl Beat for Counting {
        fn beat(&self) {
            self.0.set(self.0.get() + 1);
        }
    }

    #[test]
    fn a_running_verifier_serves_before_its_loop_and_beats_while_it_waits_between_passes() {
        let log = log_of(&LINES);
        let index = built(&log, &Skips::NONE);
        let mut topics = Fake::holding(&log, &index);
        let progress = Progress::default();
        let beat = Counting::default();
        let asked = RefCell::new(0);
        let stop = || {
            *asked.borrow_mut() += 1;
            *asked.borrow() > 100
        };
        let config = Config {
            enabled: true,
            every: Duration::from_hours(1),
        };
        run(
            &config,
            ReadLimit::entries(2),
            &mut topics,
            parsers(),
            &progress,
            &Placed::default(),
            None,
            &stop,
            &Still,
            &beat,
            Duration::ZERO,
        );
        assert_eq!(progress.1.get(), Some(0));
        assert!(!progress.0.borrow().is_empty());
        assert!(beat.0.get() >= 2);
    }

    /// Where a pass is, as a page holds it, with each topic begun.
    #[derive(Default)]
    struct Placed {
        place: std::cell::Cell<Option<(TopicId, u64)>>,
        begun: RefCell<Vec<(TopicId, u64)>>,
    }

    impl Place for Placed {
        fn place(&self) -> Option<(TopicId, u64)> {
            self.place.get()
        }

        fn begin(&self, topic: TopicId, tries: u64) {
            self.place.set(Some((topic, tries)));
            self.begun.borrow_mut().push((topic, tries));
        }

        fn end(&self) {
            self.place.set(None);
        }
    }

    /// Topics of which none has a log.
    struct Listed(Vec<TopicId>);

    impl Verifiable for Listed {
        fn topics(&mut self) -> Result<Vec<TopicId>, StorageError> {
            Ok(self.0.clone())
        }

        fn open(&mut self, _: TopicId) -> Result<Option<Opened<'_>>, StorageError> {
            Ok(None)
        }
    }

    /// A topic, and how many verifiers began it.
    type Begun = (TopicId, u64);

    const TOPICS: [TopicId; 3] = [TopicId([1; 16]), TopicId([2; 16]), TopicId([3; 16])];

    /// Runs one pass over [`TOPICS`] with its place at `place`, and returns
    /// what it begun, where it ends, and what it reported.
    fn resumed(
        place: Option<(TopicId, u64)>,
        listed: &[TopicId],
    ) -> (Vec<Begun>, Option<Begun>, String) {
        let placed = Placed::default();
        placed.place.set(place);
        let progress = Progress::default();
        let reports = reported(|| {
            pass(None).over(&mut Listed(listed.to_vec()), &progress, &placed);
        });
        let begun = placed.begun.borrow().clone();
        (begun, placed.place.get(), reports)
    }

    #[test]
    fn a_pass_goes_on_from_the_topic_its_place_names_and_ends_clearing_it() {
        let [a, b, c] = TOPICS;
        let (begun, place, reports) = resumed(Some((b, 1)), &TOPICS);
        assert_eq!(begun, [(b, 2), (c, 1)]);
        assert_eq!(place, None);
        assert!(!reports.contains("passed over a topic"), "{reports}");
        let (begun, _, _) = resumed(None, &TOPICS);
        assert_eq!(begun, [(a, 1), (b, 1), (c, 1)]);
    }

    #[test]
    fn a_topic_two_verifiers_began_is_passed_over_for_that_pass_and_reported() {
        let [_, b, c] = TOPICS;
        let (begun, place, reports) = resumed(Some((b, 2)), &TOPICS);
        assert_eq!(begun, [(c, 1)]);
        assert_eq!(place, None);
        assert!(
            reports.contains(
                "the verifier passed over a topic two verifiers began and did not finish"
            ),
            "{reports}"
        );
    }

    #[test]
    fn a_pass_whose_topic_is_gone_goes_on_from_the_next_topic_as_any_other() {
        let [a, b, c] = TOPICS;
        let (begun, _, _) = resumed(Some((b, 1)), &[a, c]);
        assert_eq!(begun, [(c, 1)]);
    }
}
