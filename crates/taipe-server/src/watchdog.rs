//! The indexer's watchdog: a page of memory the starter keeps and the indexer
//! beats, and the starter's account of the entries and trainings that crashed
//! it.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::Ordering;
use taipe_core::clock::Instant;

use taipe_core::index::Skips;
use taipe_core::log::{Lsn, TopicId};
use taipe_roles::indexer::{Suspect, Watchdog};
use taipe_sys::SharedTable;

use crate::config::StarterSection;

/// Slots of the page, each an `AtomicU64`: a count of beats shifted left by
/// one, its low bit set while the last beat named a suspect, which suspect,
/// then the skips. The starter reads the count and the bit in one load, so
/// that it times the beat it counted.
const BEATS: usize = 0;
const NAMED: usize = 1;
const SKIP_COUNT: usize = NAMED + SLOT;
const SKIPS: usize = SKIP_COUNT + 1;
/// Slots of one suspect: its topic, its kind, then its LSN or trainable
/// bytes.
const SLOT: usize = 4;
const KIND: usize = 2;
const VALUE: usize = 3;
const ENTRY: u64 = 0;
const TRAINING: u64 = 1;
const CLEARED: u64 = 2;
/// Skips the page holds; past them the oldest is left out.
pub const MAX_SKIPS: usize = 64;
const LEN: usize = SKIPS + MAX_SKIPS * SLOT;

/// One skip slot of the page.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Held {
    Skip((TopicId, Suspect)),
    /// A training skip the indexer cleared, having recorded it in the
    /// topic's index.
    Cleared(TopicId, u64),
}

/// The heartbeat page, as the starter or the indexer maps it.
pub struct Page(SharedTable);

impl Page {
    /// Returns a new page, as a memfd to hand to the indexer and map.
    ///
    /// # Errors
    ///
    /// Returns the error of creating the memfd.
    pub fn create() -> io::Result<OwnedFd> {
        SharedTable::create(LEN)
    }

    /// Maps the page in `fd`.
    ///
    /// # Errors
    ///
    /// Returns what [`SharedTable::map`] returns.
    pub fn map(fd: impl AsFd) -> io::Result<Self> {
        SharedTable::map(fd, LEN).map(Self)
    }

    /// Records what the indexer is about to do, or nothing, and counts a
    /// beat.
    pub fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
        if let Some(named) = suspect {
            self.store(NAMED, named);
        }
        let named = u64::from(suspect.is_some());
        self.0[BEATS].update(Ordering::Release, Ordering::Relaxed, |word| {
            (((word >> 1) + 1) << 1) | named
        });
    }

    /// Returns how many beats the indexer counted, and whether the last of
    /// them named a suspect.
    pub fn beats(&self) -> (u64, bool) {
        let word = self.0[BEATS].load(Ordering::Acquire);
        (word >> 1, word & 1 == 1)
    }

    /// Returns what the indexer last said it was about to do, if its last
    /// beat named something.
    pub fn suspect(&self) -> Option<(TopicId, Suspect)> {
        if !self.beats().1 {
            return None;
        }
        let (topic, kind, value) = self.load(NAMED);
        Some((topic, Self::suspect_of(kind, value)))
    }

    /// Forgets the last beat's suspect, before an indexer starts.
    pub fn clear(&self) {
        self.0[BEATS].fetch_and(!1, Ordering::Relaxed);
    }

    /// Replaces the skips with `skips`, the newest last; past [`MAX_SKIPS`]
    /// the oldest are left out.
    pub fn set_skips(&self, skips: &[(TopicId, Suspect)]) {
        let kept = &skips[skips.len().saturating_sub(MAX_SKIPS)..];
        for (n, &named) in kept.iter().enumerate() {
            self.store(SKIPS + n * SLOT, named);
        }
        self.0[SKIP_COUNT].store(kept.len() as u64, Ordering::Release);
    }

    /// Returns the skip slots in use. A page whose count is past
    /// [`MAX_SKIPS`] is read as holding [`MAX_SKIPS`].
    fn held(&self) -> Vec<Held> {
        let count = usize::try_from(self.0[SKIP_COUNT].load(Ordering::Acquire))
            .unwrap_or(MAX_SKIPS)
            .min(MAX_SKIPS);
        (0..count)
            .map(|n| match self.load(SKIPS + n * SLOT) {
                (topic, CLEARED, trained) => Held::Cleared(topic, trained),
                (topic, kind, value) => Held::Skip((topic, Self::suspect_of(kind, value))),
            })
            .collect()
    }

    fn is_cleared(&self, n: usize) -> bool {
        self.0[SKIPS + n * SLOT + KIND].load(Ordering::Relaxed) == CLEARED
    }

    fn clear_training_skip(&self, n: usize) {
        self.0[SKIPS + n * SLOT + KIND].store(CLEARED, Ordering::Relaxed);
    }

    fn suspect_of(kind: u64, value: u64) -> Suspect {
        match kind {
            TRAINING => Suspect::Training { trained: value },
            _ => Suspect::Entry(Lsn(value)),
        }
    }

    fn store(&self, at: usize, (topic, suspect): (TopicId, Suspect)) {
        let (halves, _) = topic.0.as_chunks::<8>();
        for (slot, half) in self.0[at..at + KIND].iter().zip(halves) {
            slot.store(u64::from_le_bytes(*half), Ordering::Relaxed);
        }
        let (kind, value) = match suspect {
            Suspect::Entry(lsn) => (ENTRY, lsn.0),
            Suspect::Training { trained } => (TRAINING, trained),
        };
        self.0[at + KIND].store(kind, Ordering::Relaxed);
        self.0[at + VALUE].store(value, Ordering::Relaxed);
    }

    /// Returns the topic, kind and value of the slot at `at`.
    fn load(&self, at: usize) -> (TopicId, u64, u64) {
        let mut topic = TopicId([0; 16]);
        let (halves, _) = topic.0.as_chunks_mut::<8>();
        for (half, slot) in halves.iter_mut().zip(&self.0[at..at + KIND]) {
            *half = slot.load(Ordering::Relaxed).to_le_bytes();
        }
        (
            topic,
            self.0[at + KIND].load(Ordering::Relaxed),
            self.0[at + VALUE].load(Ordering::Relaxed),
        )
    }
}

/// The indexer's side: beats into the page, skips what the page said to
/// skip when the indexer started, and clears a training skip on it once the
/// topic's index records it.
pub struct Watched {
    page: Page,
    entries: HashMap<TopicId, Skips>,
    /// Each topic's training skip: its slot, and the trainable bytes.
    trainings: HashMap<TopicId, (usize, u64)>,
}

impl Watched {
    pub fn new(page: Page) -> Self {
        let mut entries: HashMap<TopicId, Skips> = HashMap::new();
        let mut trainings = HashMap::new();
        for (n, held) in page.held().into_iter().enumerate() {
            match held {
                Held::Skip((topic, Suspect::Entry(lsn))) => {
                    entries.entry(topic).or_default().insert(lsn);
                }
                Held::Skip((topic, Suspect::Training { trained })) => {
                    trainings.insert(topic, (n, trained));
                }
                Held::Cleared(..) => {}
            }
        }
        Self {
            page,
            entries,
            trainings,
        }
    }
}

impl Watchdog for Watched {
    fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
        self.page.beat(suspect);
    }

    fn skips(&self, topic: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        self.entries.get(&topic).unwrap_or(&NONE)
    }

    fn training_skip(&self, topic: TopicId) -> Option<u64> {
        let &(n, trained) = self.trainings.get(&topic)?;
        (!self.page.is_cleared(n)).then_some(trained)
    }

    fn clear_training_skip(&self, topic: TopicId) {
        if let Some(&(n, _)) = self.trainings.get(&topic) {
            self.page.clear_training_skip(n);
        }
    }
}

/// The starter's account of the indexer's failures: what fails it twice in
/// a row is skipped from then on, a training until an indexer records it.
#[derive(Debug, Default)]
pub struct Failures {
    last: Option<(TopicId, Suspect)>,
    skips: Vec<(TopicId, Suspect)>,
}

impl Failures {
    /// Records a failure while the indexer's last beat named `suspect`, and
    /// returns the skip made if it failed twice in a row. The skip is the
    /// newest, in place of the same one and of the topic's earlier training
    /// skip.
    pub fn failed(&mut self, suspect: Option<(TopicId, Suspect)>) -> Option<(TopicId, Suspect)> {
        let Some(named) = suspect else {
            self.last = None;
            return None;
        };
        if self.last.replace(named) != Some(named) {
            return None;
        }
        self.last = None;
        let (topic, suspect) = named;
        let replaced = |skip: Suspect| match (skip, suspect) {
            (Suspect::Training { .. }, Suspect::Training { .. }) => true,
            _ => skip == suspect,
        };
        self.skips
            .retain(|&(other, skip)| other != topic || !replaced(skip));
        self.skips.push(named);
        Some(named)
    }

    /// Drops the training skips in `cleared`, which an indexer recorded.
    fn drop_cleared(&mut self, cleared: &[(TopicId, u64)]) {
        self.skips.retain(|&(topic, skip)| match skip {
            Suspect::Training { trained } => !cleared.contains(&(topic, trained)),
            Suspect::Entry(_) => true,
        });
    }

    /// Returns the skips, the newest last.
    pub fn skips(&self) -> &[(TopicId, Suspect)] {
        &self.skips
    }
}

/// The starter's side: the page every indexer it starts beats, when it
/// last saw the beats move, and what crashed the indexer.
pub struct Supervisor {
    fd: OwnedFd,
    page: Page,
    /// The beats when the starter last saw them change, and when.
    seen: (u64, Instant),
    failures: Failures,
    injected: bool,
}

/// What the starter learns of an indexer that failed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Failed {
    /// What its last beat named, if anything.
    pub suspect: Option<(TopicId, Suspect)>,
    /// The skip made at this failure and kept, having failed it twice.
    pub skipped: Option<(TopicId, Suspect)>,
}

impl Supervisor {
    /// # Errors
    ///
    /// Returns the error of creating or mapping the page.
    pub fn new(now: Instant) -> io::Result<Self> {
        let fd = Page::create()?;
        let page = Page::map(&fd)?;
        Ok(Self {
            fd,
            page,
            seen: (0, now),
            failures: Failures::default(),
            injected: false,
        })
    }

    /// Readies the page for the next indexer, naming nothing and the skips
    /// so far, and returns it to hand over.
    pub fn hand_over(&self) -> BorrowedFd<'_> {
        self.page.clear();
        self.page.set_skips(self.failures.skips());
        self.fd.as_fd()
    }

    /// Counts the indexer started at `now` silent from then.
    pub fn started(&mut self, now: Instant) {
        self.seen = (self.page.beats().0, now);
        self.injected = false;
    }

    /// Records that the starter injects, or has just injected, a fault into
    /// the running indexer: whatever its last beat named, its failure is no
    /// suspect's and leaves the account of failures in a row as it was.
    pub fn injected(&mut self) {
        self.injected = true;
    }

    /// Returns when the indexer counts as hung unless it beats again, noting
    /// the beats it made by `now`: `starter.suspect_timeout` after its last
    /// beat if that named a suspect, else `starter.heartbeat_timeout`, as
    /// recovering an index or applying a batch can take far longer than any
    /// one entry or training.
    pub fn deadline(&mut self, now: Instant, starter: &StarterSection) -> Instant {
        let (beats, named) = self.page.beats();
        if beats != self.seen.0 {
            self.seen = (beats, now);
        }
        let timeout = if named {
            starter.suspect_timeout
        } else {
            starter.heartbeat_timeout
        };
        self.seen.1 + timeout
    }

    /// Returns what the indexer's last beat named, if anything.
    pub fn suspect(&self) -> Option<(TopicId, Suspect)> {
        self.page.suspect()
    }

    /// Records that the indexer failed, then that it exited. A skip made at
    /// this failure that the indexer had cleared is dropped with the cleared
    /// one, and is not returned as made.
    pub fn failed(&mut self) -> Failed {
        let suspect = self.page.suspect();
        let made = if self.injected {
            None
        } else {
            self.failures.failed(suspect)
        };
        self.exited();
        let skipped = made.filter(|skip| self.failures.skips().contains(skip));
        Failed { suspect, skipped }
    }

    /// Records that the indexer exited: drops the training skips it cleared,
    /// having recorded them in their topics' indexes.
    pub fn exited(&mut self) {
        let cleared: Vec<(TopicId, u64)> = self
            .page
            .held()
            .into_iter()
            .filter_map(|held| match held {
                Held::Cleared(topic, trained) => Some((topic, trained)),
                Held::Skip(_) => None,
            })
            .collect();
        self.failures.drop_cleared(&cleared);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use taipe_core::clock::{Clock as _, SystemClock};
    use taipe_core::index::conformance::Lines;
    use taipe_core::index::{IndexWrite as _, Indexer, MemoryIndexes, Parsers};
    use taipe_core::log::conformance::{push, stream};
    use taipe_core::log::{Harness, MemoryLog, ReadLimit};
    use taipe_roles::indexer::Scheduler;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([0xb2; 16]);

    fn entry_skips(page: &Page) -> HashMap<TopicId, Skips> {
        let mut skips: HashMap<TopicId, Skips> = HashMap::new();
        for held in page.held() {
            if let Held::Skip((topic, Suspect::Entry(lsn))) = held {
                skips.entry(topic).or_default().insert(lsn);
            }
        }
        skips
    }

    fn timeouts(suspect: Duration, heartbeat: Duration) -> StarterSection {
        StarterSection {
            suspect_timeout: suspect,
            heartbeat_timeout: heartbeat,
            ..StarterSection::default()
        }
    }

    fn shared() -> (Page, Page) {
        let fd = Page::create().unwrap();
        (Page::map(&fd).unwrap(), Page::map(&fd).unwrap())
    }

    #[test]
    fn the_starter_sees_the_indexers_beats_and_last_entry() {
        let (indexer, starter) = shared();
        assert_eq!((starter.beats().0, starter.suspect()), (0, None));
        indexer.beat(Some((B, Suspect::Entry(Lsn(7)))));
        assert_eq!(
            (starter.beats().0, starter.suspect()),
            (1, Some((B, Suspect::Entry(Lsn(7)))))
        );
        indexer.beat(None);
        assert_eq!((starter.beats().0, starter.suspect()), (2, None));
        indexer.beat(Some((A, Suspect::Entry(Lsn(u64::MAX)))));
        starter.clear();
        assert_eq!(starter.suspect(), None);
    }

    #[test]
    fn an_entry_an_indexer_fails_on_twice_is_skipped_by_the_next() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (A, Suspect::Entry(Lsn(5)));
        for failure in 0..2 {
            let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
            assert!(!indexer.skips(A).contains(Lsn(5)), "failure {failure}");
            indexer.beat(Some(entry));
            let failed = supervisor.failed();
            assert_eq!(failed.suspect, Some(entry));
            assert_eq!(failed.skipped, (failure == 1).then_some(entry));
        }
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        assert!(indexer.skips(A).contains(Lsn(5)));
        assert_eq!(supervisor.suspect(), None);
    }

    fn fail_parsing(
        supervisor: &mut Supervisor,
        entry: (TopicId, Suspect),
        injected: bool,
    ) -> Failed {
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        supervisor.started(SystemClock.now());
        indexer.beat(Some(entry));
        if injected {
            supervisor.injected();
        }
        supervisor.failed()
    }

    #[test]
    fn a_failure_the_starter_injected_is_no_entrys() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (A, Suspect::Entry(Lsn(5)));
        for _ in 0..3 {
            let failed = fail_parsing(&mut supervisor, entry, true);
            assert_eq!(
                failed,
                Failed {
                    suspect: Some(entry),
                    skipped: None
                }
            );
        }
        assert_eq!(supervisor.failures.skips(), []);
    }

    #[test]
    fn a_failure_the_starter_injected_leaves_the_failures_in_a_row() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (A, Suspect::Entry(Lsn(5)));
        assert_eq!(fail_parsing(&mut supervisor, entry, false).skipped, None);
        assert_eq!(fail_parsing(&mut supervisor, entry, true).skipped, None);
        assert_eq!(
            fail_parsing(&mut supervisor, entry, false).skipped,
            Some(entry)
        );
    }

    #[test]
    fn an_injected_fault_marks_only_the_indexer_it_was_injected_into() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (B, Suspect::Entry(Lsn(2)));
        fail_parsing(&mut supervisor, entry, true);
        assert_eq!(fail_parsing(&mut supervisor, entry, false).skipped, None);
        assert_eq!(
            fail_parsing(&mut supervisor, entry, false).skipped,
            Some(entry)
        );
    }

    #[test]
    fn an_indexer_is_hung_once_silent_for_the_timeout_of_what_it_does() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        let (parsing, otherwise) = (Duration::from_secs(30), Duration::from_secs(600));
        let start = SystemClock.now();
        supervisor.started(start);
        assert_eq!(
            supervisor.deadline(start + parsing, &timeouts(parsing, otherwise)),
            start + otherwise
        );
        indexer.beat(Some((A, Suspect::Entry(Lsn(1)))));
        let later = start + parsing;
        assert_eq!(
            supervisor.deadline(later, &timeouts(parsing, otherwise)),
            later + parsing
        );
        assert_eq!(
            supervisor.deadline(later + parsing, &timeouts(parsing, otherwise)),
            later + parsing
        );
        indexer.beat(None);
        let applying = later + parsing / 2;
        assert_eq!(
            supervisor.deadline(applying, &timeouts(parsing, otherwise)),
            applying + otherwise
        );
    }

    #[test]
    fn a_deadline_takes_the_timeout_of_the_beat_it_counted() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let indexer = Page::map(supervisor.hand_over()).unwrap();
        let stop = std::sync::atomic::AtomicBool::new(false);
        let (parsing, otherwise) = (Duration::from_secs(1), Duration::from_secs(3600));
        let start = SystemClock.now();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    indexer.beat(Some((A, Suspect::Entry(Lsn(1)))));
                    indexer.beat(None);
                }
            });
            for n in 0..2_000_000 {
                let now = start + Duration::from_nanos(n);
                let deadline = supervisor.deadline(now, &timeouts(parsing, otherwise));
                let named = supervisor.seen.0 % 2 == 1;
                let timeout = if named { parsing } else { otherwise };
                if deadline != supervisor.seen.1 + timeout {
                    stop.store(true, Ordering::Relaxed);
                    panic!("beat {} given the other timeout", supervisor.seen.0);
                }
            }
            stop.store(true, Ordering::Relaxed);
        });
    }

    #[test]
    fn the_indexer_reads_the_skips_the_starter_set() {
        let (indexer, starter) = shared();
        starter.set_skips(&[
            (A, Suspect::Entry(Lsn(3))),
            (B, Suspect::Entry(Lsn(4))),
            (A, Suspect::Entry(Lsn(9))),
        ]);
        let watched = Watched::new(indexer);
        assert!(watched.skips(A).contains(Lsn(3)) && watched.skips(A).contains(Lsn(9)));
        assert!(watched.skips(B).contains(Lsn(4)) && !watched.skips(B).contains(Lsn(3)));
        assert!(!watched.skips(TopicId([9; 16])).contains(Lsn(3)));
    }

    #[test]
    fn a_page_keeps_the_newest_skips() {
        let (_, page) = shared();
        let skips: Vec<(TopicId, Suspect)> = (0..MAX_SKIPS as u64 + 2)
            .map(|n| (A, Suspect::Entry(Lsn(n))))
            .collect();
        page.set_skips(&skips);
        let kept = &entry_skips(&page)[&A];
        assert!(!kept.contains(Lsn(0)) && !kept.contains(Lsn(1)));
        assert!(kept.contains(Lsn(2)) && kept.contains(Lsn(MAX_SKIPS as u64 + 1)));
    }

    #[test]
    fn a_skip_made_again_is_the_newest_and_on_the_next_page() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let again = (B, Suspect::Entry(Lsn(1)));
        for entry in
            std::iter::once(again).chain((0..MAX_SKIPS as u64).map(|n| (A, Suspect::Entry(Lsn(n)))))
        {
            supervisor.failures.failed(Some(entry));
            supervisor.failures.failed(Some(entry));
        }
        let page = Page::map(supervisor.hand_over()).unwrap();
        assert!(
            !entry_skips(&page).contains_key(&B),
            "the oldest is left out"
        );

        assert_eq!(supervisor.failures.failed(Some(again)), None);
        assert_eq!(supervisor.failures.failed(Some(again)), Some(again));
        assert_eq!(supervisor.failures.skips().last(), Some(&again));
        assert_eq!(supervisor.failures.skips().len(), MAX_SKIPS + 1);
        let page = Page::map(supervisor.hand_over()).unwrap();
        assert!(entry_skips(&page)[&B].contains(Lsn(1)));
        assert!(!entry_skips(&page)[&A].contains(Lsn(0)));
    }

    #[test]
    fn an_entry_is_skipped_once_it_failed_twice_in_a_row() {
        let mut failures = Failures::default();
        assert_eq!(failures.failed(Some((A, Suspect::Entry(Lsn(5))))), None);
        assert_eq!(failures.failed(Some((A, Suspect::Entry(Lsn(6))))), None);
        assert_eq!(failures.failed(None), None);
        assert_eq!(failures.failed(Some((A, Suspect::Entry(Lsn(6))))), None);
        assert_eq!(
            failures.failed(Some((A, Suspect::Entry(Lsn(6))))),
            Some((A, Suspect::Entry(Lsn(6))))
        );
        assert_eq!(failures.failed(Some((A, Suspect::Entry(Lsn(6))))), None);
        assert_eq!(failures.skips(), [(A, Suspect::Entry(Lsn(6)))]);
    }

    fn training(topic: TopicId, trained: u64) -> (TopicId, Suspect) {
        (topic, Suspect::Training { trained })
    }

    #[test]
    fn the_page_carries_every_suspect() {
        let (indexer, starter) = shared();
        for suspect in [
            (A, Suspect::Entry(Lsn(u64::MAX))),
            training(B, u64::MAX),
            training(A, 0),
        ] {
            indexer.beat(Some(suspect));
            assert_eq!(starter.suspect(), Some(suspect));
        }
        starter.set_skips(&[(A, Suspect::Entry(Lsn(3))), training(B, 7)]);
        let watched = Watched::new(indexer);
        assert!(watched.skips(A).contains(Lsn(3)));
        assert_eq!(watched.training_skip(B), Some(7));
        assert_eq!(watched.training_skip(A), None);
        assert!(!watched.skips(B).contains(Lsn(7)));
    }

    #[test]
    fn a_page_holds_the_beats_suspect_and_the_skips_apart() {
        let (indexer, starter) = shared();
        let skips = [(A, Suspect::Entry(Lsn(3))), training(B, 7)];
        indexer.beat(Some(training(A, 900)));
        starter.set_skips(&skips);
        assert_eq!(starter.suspect(), Some(training(A, 900)));
        indexer.beat(Some((B, Suspect::Entry(Lsn(800)))));
        assert_eq!(starter.suspect(), Some((B, Suspect::Entry(Lsn(800)))));
        assert_eq!(starter.held(), skips.map(Held::Skip));
    }

    #[test]
    fn the_supervisor_reads_what_the_indexers_last_beat_named() {
        let supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        indexer.beat(Some(training(A, 9)));
        assert_eq!(supervisor.suspect(), Some(training(A, 9)));
        indexer.beat(None);
        assert_eq!(supervisor.suspect(), None);
    }

    #[test]
    fn a_hang_in_training_is_timed_as_a_suspect_and_blamed_on_it() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        let (suspect, otherwise) = (Duration::from_secs(30), Duration::from_secs(600));
        let start = SystemClock.now();
        supervisor.started(start);
        indexer.beat(Some(training(A, 9)));
        assert_eq!(
            supervisor.deadline(start, &timeouts(suspect, otherwise)),
            start + suspect
        );
        assert_eq!(supervisor.failed().suspect, Some(training(A, 9)));
    }

    #[test]
    fn a_training_an_indexer_fails_on_twice_is_skipped_by_the_next() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        for failure in 0..2 {
            let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
            assert_eq!(indexer.training_skip(A), None, "failure {failure}");
            indexer.beat(Some(training(A, 9)));
            let failed = supervisor.failed();
            assert_eq!(failed.suspect, Some(training(A, 9)));
            assert_eq!(failed.skipped, (failure == 1).then_some(training(A, 9)));
        }
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        assert_eq!(indexer.training_skip(A), Some(9));
    }

    fn make(failures: &mut Failures, skip: (TopicId, Suspect)) {
        failures.failed(Some(skip));
        assert_eq!(failures.failed(Some(skip)), Some(skip));
    }

    #[test]
    fn a_training_skip_made_past_64_entry_skips_is_on_the_page() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        for n in 0..MAX_SKIPS as u64 {
            make(&mut supervisor.failures, (B, Suspect::Entry(Lsn(n))));
        }
        make(&mut supervisor.failures, training(A, 9));
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        assert_eq!(indexer.training_skip(A), Some(9));
    }

    #[test]
    fn a_topic_s_training_skip_replaces_its_earlier_one_as_the_newest() {
        let mut failures = Failures::default();
        make(&mut failures, training(A, 9));
        make(&mut failures, training(B, 4));
        for n in 0..MAX_SKIPS as u64 {
            make(&mut failures, (B, Suspect::Entry(Lsn(n))));
        }
        make(&mut failures, training(A, 30));
        assert_eq!(failures.skips().len(), MAX_SKIPS + 2);
        assert!(!failures.skips().contains(&training(A, 9)));
        assert_eq!(failures.skips().last(), Some(&training(A, 30)));
        let (indexer, starter) = shared();
        starter.set_skips(failures.skips());
        assert_eq!(Watched::new(indexer).training_skip(A), Some(30));
    }

    #[test]
    fn the_starter_drops_the_training_skips_the_indexer_cleared_and_keeps_the_rest() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        make(&mut supervisor.failures, training(A, 9));
        make(&mut supervisor.failures, training(B, 9));
        make(&mut supervisor.failures, (A, Suspect::Entry(Lsn(9))));
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        indexer.clear_training_skip(A);
        assert_eq!(indexer.training_skip(A), None);
        supervisor.failures.failed(Some(training(A, 30)));
        indexer.beat(Some(training(A, 30)));
        assert_eq!(supervisor.failed().skipped, Some(training(A, 30)));
        assert_eq!(
            supervisor.failures.skips(),
            [training(B, 9), (A, Suspect::Entry(Lsn(9))), training(A, 30)]
        );
        let next = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        assert_eq!(next.training_skip(A), Some(30));
        assert_eq!(next.training_skip(B), Some(9));
    }

    #[test]
    fn a_training_skip_cleared_past_the_first_slot_clears_only_its_own() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        make(&mut supervisor.failures, training(B, 4));
        make(&mut supervisor.failures, training(A, 9));
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        indexer.clear_training_skip(A);
        assert_eq!(indexer.training_skip(A), None);
        assert_eq!(indexer.training_skip(B), Some(4));
        supervisor.exited();
        assert_eq!(supervisor.failures.skips(), [training(B, 4)]);
    }

    #[test]
    fn an_indexer_that_exits_without_failing_leaves_its_cleared_skips_dropped() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        make(&mut supervisor.failures, training(A, 9));
        make(&mut supervisor.failures, training(B, 9));
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        indexer.clear_training_skip(A);
        supervisor.exited();
        assert_eq!(supervisor.failures.skips(), [training(B, 9)]);
    }

    #[test]
    fn a_skip_made_again_at_the_failure_of_the_indexer_that_cleared_it_is_dropped() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        make(&mut supervisor.failures, training(A, 9));
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        indexer.clear_training_skip(A);
        supervisor.failures.failed(Some(training(A, 9)));
        indexer.beat(Some(training(A, 9)));
        assert_eq!(supervisor.failed().skipped, None);
        assert_eq!(supervisor.failures.skips(), []);
    }

    /// Crashes, as the indexer's process does, as a beat names a training.
    struct Crashing<'a>(&'a Watched);

    impl Watchdog for Crashing<'_> {
        fn beat(&self, suspect: Option<(TopicId, Suspect)>) {
            self.0.beat(suspect);
            if let Some((_, Suspect::Training { .. })) = suspect {
                panic!("the training crashed");
            }
        }

        fn skips(&self, topic: TopicId) -> &Skips {
            self.0.skips(topic)
        }

        fn training_skip(&self, topic: TopicId) -> Option<u64> {
            self.0.training_skip(topic)
        }

        fn clear_training_skip(&self, topic: TopicId) {
            self.0.clear_training_skip(topic);
        }
    }

    /// Returns whether a new indexer over `topics` runs out of work without
    /// crashing.
    fn life(supervisor: &mut Supervisor, topics: &mut MemoryIndexes) -> bool {
        let watched = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        supervisor.started(SystemClock.now());
        let indexer = Indexer::new(
            Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
            ReadLimit::entries(1),
        );
        let metrics = taipe_metrics::MemoryMetrics::new();
        let mut scheduler =
            Scheduler::new(indexer, Box::new(SystemClock), Duration::ZERO, &metrics);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scheduler.discover(topics);
            while scheduler.round(topics, &Crashing(&watched)).worked {}
        }))
        .is_ok()
    }

    #[test]
    fn a_training_that_crashes_the_indexer_twice_is_not_run_again_after_restarts() {
        let mut topics = MemoryIndexes::default();
        let mut log = MemoryLog::new(A);
        for n in 0..11 {
            push(
                &mut log,
                &stream(1, "a"),
                "lines",
                &[format!("{n:0>8192}\n")],
            );
        }
        topics.insert(A, log);
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let at = training(A, 11 * 8192);
        for failure in 0..2 {
            assert!(!life(&mut supervisor, &mut topics), "failure {failure}");
            assert_eq!(supervisor.failed().skipped, (failure == 1).then_some(at));
        }
        assert!(life(&mut supervisor, &mut topics));
        let index = topics.index(A).unwrap();
        assert_eq!(index.skipped_training().unwrap(), Some(11 * 8192));
        assert_eq!(index.trainable().unwrap().trained, 0);
        assert_eq!(
            supervisor.failed().skipped,
            None,
            "stopped for another reason"
        );
        assert_eq!(supervisor.failures.skips(), []);
        assert!(
            life(&mut supervisor, &mut topics),
            "with no skip on the page"
        );
    }
}
