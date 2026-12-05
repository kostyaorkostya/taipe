//! The indexer's watchdog: a page of memory the starter keeps and the indexer
//! beats, and the starter's account of the entries that crashed it.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::Ordering;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_core::index::Skips;
use taipe_core::log::{Lsn, TopicId};
use taipe_roles::indexer::Watchdog;
use taipe_sys::SharedTable;

/// Slots of the page, each an `AtomicU64`: a count of beats shifted left by
/// one, its low bit set while the indexer is parsing an entry, which entry,
/// then the entries to skip. The starter reads the count and the bit in one
/// load, so that it times the beat it counted.
const BEATS: usize = 0;
const PARSED: usize = 1;
const SKIP_COUNT: usize = PARSED + ENTRY;
const SKIPS: usize = SKIP_COUNT + 1;
/// Slots of one entry: its topic, then its LSN.
const ENTRY: usize = 3;
/// Entries to skip the page holds; past them the oldest is left out, and a
/// skip made again becomes the newest.
pub const MAX_SKIPS: usize = 64;
const LEN: usize = SKIPS + MAX_SKIPS * ENTRY;

/// An entry of a topic's log.
pub type Entry = (TopicId, Lsn);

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

    /// Records the entry about to be parsed, or none, and counts a beat.
    pub fn beat(&self, parsing: Option<Entry>) {
        if let Some((topic, lsn)) = parsing {
            self.store_entry(PARSED, (topic, lsn));
        }
        let named = u64::from(parsing.is_some());
        self.0[BEATS].update(Ordering::Release, Ordering::Relaxed, |word| {
            (((word >> 1) + 1) << 1) | named
        });
    }

    /// Returns how many beats the indexer counted, and whether the last of
    /// them named an entry.
    pub fn beats(&self) -> (u64, bool) {
        let word = self.0[BEATS].load(Ordering::Acquire);
        (word >> 1, word & 1 == 1)
    }

    /// Returns the entry the indexer last said it was parsing, if its last
    /// beat named one.
    pub fn parsing(&self) -> Option<Entry> {
        self.beats().1.then(|| self.load_entry(PARSED))
    }

    /// Forgets the last beat's entry, before an indexer starts.
    pub fn clear(&self) {
        self.0[BEATS].fetch_and(!1, Ordering::Relaxed);
    }

    /// Replaces the entries to skip with `skips`, the newest last; past
    /// [`MAX_SKIPS`] the oldest are left out.
    pub fn set_skips(&self, skips: &[Entry]) {
        let kept = &skips[skips.len().saturating_sub(MAX_SKIPS)..];
        for (n, &entry) in kept.iter().enumerate() {
            self.store_entry(SKIPS + n * ENTRY, entry);
        }
        self.0[SKIP_COUNT].store(kept.len() as u64, Ordering::Release);
    }

    /// Returns the entries to skip, by topic. A page whose count is past
    /// [`MAX_SKIPS`] is read as holding [`MAX_SKIPS`].
    pub fn skips(&self) -> HashMap<TopicId, Skips> {
        let count = usize::try_from(self.0[SKIP_COUNT].load(Ordering::Acquire))
            .unwrap_or(MAX_SKIPS)
            .min(MAX_SKIPS);
        let mut skips: HashMap<TopicId, Skips> = HashMap::new();
        for n in 0..count {
            let (topic, lsn) = self.load_entry(SKIPS + n * ENTRY);
            skips.entry(topic).or_default().insert(lsn);
        }
        skips
    }

    fn store_entry(&self, at: usize, (topic, lsn): Entry) {
        let (halves, _) = topic.0.as_chunks::<8>();
        for (slot, half) in self.0[at..at + 2].iter().zip(halves) {
            slot.store(u64::from_le_bytes(*half), Ordering::Relaxed);
        }
        self.0[at + 2].store(lsn.0, Ordering::Relaxed);
    }

    fn load_entry(&self, at: usize) -> Entry {
        let mut topic = TopicId([0; 16]);
        let (halves, _) = topic.0.as_chunks_mut::<8>();
        for (half, slot) in halves.iter_mut().zip(&self.0[at..at + 2]) {
            *half = slot.load(Ordering::Relaxed).to_le_bytes();
        }
        (topic, Lsn(self.0[at + 2].load(Ordering::Relaxed)))
    }
}

/// The indexer's side: beats into the page, and skips what the page said to
/// skip when the indexer started.
pub struct Watched {
    page: Page,
    skips: HashMap<TopicId, Skips>,
}

impl Watched {
    pub fn new(page: Page) -> Self {
        let skips = page.skips();
        Self { page, skips }
    }
}

impl Watchdog for Watched {
    fn beat(&self, parsing: Option<Entry>) {
        self.page.beat(parsing);
    }

    fn skips(&self, topic: TopicId) -> &Skips {
        static NONE: Skips = Skips::NONE;
        self.skips.get(&topic).unwrap_or(&NONE)
    }
}

/// The starter's account of the indexer's failures: an entry that fails
/// twice in a row is skipped from then on.
#[derive(Debug, Default)]
pub struct Failures {
    last: Option<Entry>,
    skips: Vec<Entry>,
}

impl Failures {
    /// Records a failure while parsing `parsing`, if the indexer was, and
    /// returns the entry to skip from now on if it failed twice.
    pub fn failed(&mut self, parsing: Option<Entry>) -> Option<Entry> {
        let Some(entry) = parsing else {
            self.last = None;
            return None;
        };
        if self.last.replace(entry) != Some(entry) {
            return None;
        }
        self.last = None;
        self.skips.retain(|&skip| skip != entry);
        self.skips.push(entry);
        Some(entry)
    }

    /// Returns the entries to skip, the newest last.
    pub fn skips(&self) -> &[Entry] {
        &self.skips
    }
}

/// The starter's side: the page every indexer it starts beats, when it
/// last saw the beats move, and the entries that crashed the indexer.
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
    /// The entry it was parsing, if it was.
    pub parsing: Option<Entry>,
    /// The entry skipped from now on, having failed it twice.
    pub skipped: Option<Entry>,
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

    /// Readies the page for the next indexer, naming no entry and the
    /// entries to skip so far, and returns it to hand over.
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

    /// Records that the starter injected a fault into the running indexer,
    /// before it does: whatever the indexer was parsing, its failure is no
    /// entry's and leaves the account of failures in a row as it was.
    pub fn injected(&mut self) {
        self.injected = true;
    }

    /// Returns when the indexer counts as hung unless it beats again, noting
    /// the beats it made by `now`: `parsing` after its last beat if that
    /// named an entry, else `otherwise`, as recovering an index or applying
    /// a batch can take far longer than any one entry.
    pub fn deadline(&mut self, now: Instant, parsing: Duration, otherwise: Duration) -> Instant {
        let (beats, parsing_entry) = self.page.beats();
        if beats != self.seen.0 {
            self.seen = (beats, now);
        }
        let timeout = if parsing_entry { parsing } else { otherwise };
        self.seen.1 + timeout
    }

    /// Returns the entry the indexer last said it was parsing, if it was.
    pub fn parsing(&self) -> Option<Entry> {
        self.page.parsing()
    }

    /// Records that the indexer failed.
    pub fn failed(&mut self) -> Failed {
        let parsing = self.page.parsing();
        let skipped = if self.injected {
            None
        } else {
            self.failures.failed(parsing)
        };
        Failed { parsing, skipped }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taipe_core::clock::{Clock as _, SystemClock};

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([0xb2; 16]);

    fn shared() -> (Page, Page) {
        let fd = Page::create().unwrap();
        (Page::map(&fd).unwrap(), Page::map(&fd).unwrap())
    }

    #[test]
    fn the_starter_sees_the_indexers_beats_and_last_entry() {
        let (indexer, starter) = shared();
        assert_eq!((starter.beats().0, starter.parsing()), (0, None));
        indexer.beat(Some((B, Lsn(7))));
        assert_eq!(
            (starter.beats().0, starter.parsing()),
            (1, Some((B, Lsn(7))))
        );
        indexer.beat(None);
        assert_eq!((starter.beats().0, starter.parsing()), (2, None));
        indexer.beat(Some((A, Lsn(u64::MAX))));
        starter.clear();
        assert_eq!(starter.parsing(), None);
    }

    #[test]
    fn an_entry_an_indexer_fails_on_twice_is_skipped_by_the_next() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (A, Lsn(5));
        for failure in 0..2 {
            let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
            assert!(!indexer.skips(A).contains(Lsn(5)), "failure {failure}");
            indexer.beat(Some(entry));
            let failed = supervisor.failed();
            assert_eq!(failed.parsing, Some(entry));
            assert_eq!(failed.skipped, (failure == 1).then_some(entry));
        }
        let indexer = Watched::new(Page::map(supervisor.hand_over()).unwrap());
        assert!(indexer.skips(A).contains(Lsn(5)));
        assert_eq!(supervisor.parsing(), None);
    }

    fn fail_parsing(supervisor: &mut Supervisor, entry: Entry, injected: bool) -> Failed {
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
        let entry = (A, Lsn(5));
        for _ in 0..3 {
            let failed = fail_parsing(&mut supervisor, entry, true);
            assert_eq!(
                failed,
                Failed {
                    parsing: Some(entry),
                    skipped: None
                }
            );
        }
        assert_eq!(supervisor.failures.skips(), []);
    }

    #[test]
    fn a_failure_the_starter_injected_leaves_the_failures_in_a_row() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let entry = (A, Lsn(5));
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
        let entry = (B, Lsn(2));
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
            supervisor.deadline(start + parsing, parsing, otherwise),
            start + otherwise
        );
        indexer.beat(Some((A, Lsn(1))));
        let later = start + parsing;
        assert_eq!(
            supervisor.deadline(later, parsing, otherwise),
            later + parsing
        );
        assert_eq!(
            supervisor.deadline(later + parsing, parsing, otherwise),
            later + parsing
        );
        indexer.beat(None);
        let applying = later + parsing / 2;
        assert_eq!(
            supervisor.deadline(applying, parsing, otherwise),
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
                    indexer.beat(Some((A, Lsn(1))));
                    indexer.beat(None);
                }
            });
            for n in 0..2_000_000 {
                let now = start + Duration::from_nanos(n);
                let deadline = supervisor.deadline(now, parsing, otherwise);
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
        starter.set_skips(&[(A, Lsn(3)), (B, Lsn(4)), (A, Lsn(9))]);
        let watched = Watched::new(indexer);
        assert!(watched.skips(A).contains(Lsn(3)) && watched.skips(A).contains(Lsn(9)));
        assert!(watched.skips(B).contains(Lsn(4)) && !watched.skips(B).contains(Lsn(3)));
        assert!(!watched.skips(TopicId([9; 16])).contains(Lsn(3)));
    }

    #[test]
    fn a_page_keeps_the_newest_skips() {
        let (_, page) = shared();
        let skips: Vec<Entry> = (0..MAX_SKIPS as u64 + 2).map(|n| (A, Lsn(n))).collect();
        page.set_skips(&skips);
        let kept = &page.skips()[&A];
        assert!(!kept.contains(Lsn(0)) && !kept.contains(Lsn(1)));
        assert!(kept.contains(Lsn(2)) && kept.contains(Lsn(MAX_SKIPS as u64 + 1)));
    }

    #[test]
    fn a_skip_made_again_is_the_newest_and_on_the_next_page() {
        let mut supervisor = Supervisor::new(SystemClock.now()).unwrap();
        let again = (B, Lsn(1));
        for entry in std::iter::once(again).chain((0..MAX_SKIPS as u64).map(|n| (A, Lsn(n)))) {
            supervisor.failures.failed(Some(entry));
            supervisor.failures.failed(Some(entry));
        }
        let page = Page::map(supervisor.hand_over()).unwrap();
        assert!(!page.skips().contains_key(&B), "the oldest is left out");

        assert_eq!(supervisor.failures.failed(Some(again)), None);
        assert_eq!(supervisor.failures.failed(Some(again)), Some(again));
        assert_eq!(supervisor.failures.skips().last(), Some(&again));
        assert_eq!(supervisor.failures.skips().len(), MAX_SKIPS + 1);
        let page = Page::map(supervisor.hand_over()).unwrap();
        assert!(page.skips()[&B].contains(Lsn(1)));
        assert!(!page.skips()[&A].contains(Lsn(0)));
    }

    #[test]
    fn an_entry_is_skipped_once_it_failed_twice_in_a_row() {
        let mut failures = Failures::default();
        assert_eq!(failures.failed(Some((A, Lsn(5)))), None);
        assert_eq!(failures.failed(Some((A, Lsn(6)))), None);
        assert_eq!(failures.failed(None), None);
        assert_eq!(failures.failed(Some((A, Lsn(6)))), None);
        assert_eq!(failures.failed(Some((A, Lsn(6)))), Some((A, Lsn(6))));
        assert_eq!(failures.failed(Some((A, Lsn(6)))), None);
        assert_eq!(failures.skips(), [(A, Lsn(6))]);
    }
}
