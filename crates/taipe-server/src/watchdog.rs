//! The watchdog: a heartbeat page per process, which the starter keeps and
//! times and the process beats, and the starter's account of the entries
//! and trainings that crashed the indexer.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_core::Beat;
use taipe_core::index::Skips;
use taipe_core::log::{Lsn, TopicId};
use taipe_roles::heartbeat::ProcessHeartbeat;
use taipe_roles::indexer::{Suspect, Watchdog};
use taipe_roles::verifier::Place;
use taipe_sys::SharedTable;

use crate::config::StarterSection;
use crate::role::Process;

/// Slots of the page, each an `AtomicU64`: a count of beats shifted left by
/// one, its low bit set while the last beat named a suspect, whether the
/// process serves, which suspect, the skips, then two places of the
/// verifier's pass and which of them is current. The starter reads the count
/// and the bit in one load, so that it times the beat it counted.
const BEATS: usize = 0;
const SERVING: usize = 1;
const NAMED: usize = 2;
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
/// Slots of one place of the verifier's pass: its topic, then how many
/// verifiers began it, 0 when no pass is under way.
const PLACE: usize = KIND + 1;
const PLACES: usize = SKIPS + MAX_SKIPS * SLOT;
/// Which of the two places is current. A place is written into the other
/// one, then made current by this one store, so that a verifier killed while
/// it writes leaves the current place whole.
const CURRENT: usize = PLACES + 2 * PLACE;
const LEN: usize = CURRENT + 1;

/// One skip slot of the page.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Held {
    Skip((TopicId, Suspect)),
    /// A training skip the indexer cleared, having recorded it in the
    /// topic's index.
    Cleared(TopicId, u64),
}

/// A process's heartbeat page, as the starter or the process maps it.
pub struct Page(SharedTable);

impl Page {
    /// Returns a new page, as a memfd to hand to a process and map.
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

    /// Returns how many beats the process counted, and whether the last of
    /// them named a suspect.
    pub fn beats(&self) -> (u64, bool) {
        let word = self.0[BEATS].load(Ordering::Acquire);
        (word >> 1, word & 1 == 1)
    }

    /// Counts a beat, keeping what the last beat named.
    pub fn beat_count(&self) {
        self.0[BEATS].fetch_add(2, Ordering::Release);
    }

    /// Records that the process serves.
    pub fn set_serving(&self) {
        self.0[SERVING].store(1, Ordering::Release);
    }

    pub fn is_serving(&self) -> bool {
        self.0[SERVING].load(Ordering::Acquire) != 0
    }

    /// Returns the topic the verifier's pass is in, and how many verifiers
    /// began it, if a pass is under way.
    fn place(&self) -> Option<(TopicId, u64)> {
        let at = Self::place_at(self.current());
        let tries = self.0[at + KIND].load(Ordering::Relaxed);
        (tries != 0).then(|| (self.load_topic(at), tries))
    }

    fn set_place(&self, place: Option<(TopicId, u64)>) {
        let (topic, tries) = place.unwrap_or((TopicId([0; 16]), 0));
        let next = 1 - self.current();
        let at = Self::place_at(next);
        self.store_topic(at, topic);
        self.0[at + KIND].store(tries, Ordering::Relaxed);
        self.0[CURRENT].store(next as u64, Ordering::Release);
    }

    /// Returns which place is current, 0 or 1, whatever the slot holds.
    fn current(&self) -> usize {
        usize::from(self.0[CURRENT].load(Ordering::Acquire) & 1 == 1)
    }

    fn place_at(which: usize) -> usize {
        PLACES + which * PLACE
    }

    fn store_topic(&self, at: usize, topic: TopicId) {
        let (halves, _) = topic.0.as_chunks::<8>();
        for (slot, half) in self.0[at..at + KIND].iter().zip(halves) {
            slot.store(u64::from_le_bytes(*half), Ordering::Relaxed);
        }
    }

    fn load_topic(&self, at: usize) -> TopicId {
        let mut topic = TopicId([0; 16]);
        let (halves, _) = topic.0.as_chunks_mut::<8>();
        for (half, slot) in halves.iter_mut().zip(&self.0[at..at + KIND]) {
            *half = slot.load(Ordering::Relaxed).to_le_bytes();
        }
        topic
    }

    /// Readies the page for the next start of its process: no beats and
    /// not serving, keeping what the last beat named and every other slot.
    fn reset(&self) {
        self.0[BEATS].fetch_and(1, Ordering::Relaxed);
        self.0[SERVING].store(0, Ordering::Relaxed);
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
        self.store_topic(at, topic);
        let (kind, value) = match suspect {
            Suspect::Entry(lsn) => (ENTRY, lsn.0),
            Suspect::Training { trained } => (TRAINING, trained),
        };
        self.0[at + KIND].store(kind, Ordering::Relaxed);
        self.0[at + VALUE].store(value, Ordering::Relaxed);
    }

    /// Returns the topic, kind and value of the slot at `at`.
    fn load(&self, at: usize) -> (TopicId, u64, u64) {
        (
            self.load_topic(at),
            self.0[at + KIND].load(Ordering::Relaxed),
            self.0[at + VALUE].load(Ordering::Relaxed),
        )
    }
}

/// The side of a process but the indexer and the verifier: beats into its
/// page, naming nothing, and says there that it serves.
pub struct Beats(pub Page);

impl Beat for Beats {
    fn beat(&self) {
        self.0.beat_count();
    }
}

impl ProcessHeartbeat for Beats {
    fn serving(&self) {
        self.0.set_serving();
    }
}

/// The indexer's or the verifier's side: beats into the page and says there
/// that it serves; for the indexer, skips what the page said to skip when
/// it started and clears a training skip on it once the topic's index
/// records it; for the verifier, keeps the place of its pass.
pub struct Watched {
    page: Arc<Page>,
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
            page: Arc::new(page),
            entries,
            trainings,
        }
    }

    /// Returns beats from within the process's work, which keep what its last
    /// beat named.
    pub fn unnamed(&self) -> Unnamed {
        Unnamed(Arc::clone(&self.page))
    }
}

/// A beat from within the verifier's work, which keeps what its last beat
/// named.
pub struct Unnamed(Arc<Page>);

impl Beat for Unnamed {
    fn beat(&self) {
        self.0.beat_count();
    }
}

impl Place for Watched {
    fn place(&self) -> Option<(TopicId, u64)> {
        self.page.place()
    }

    fn begin(&self, topic: TopicId, tries: u64) {
        self.page.set_place(Some((topic, tries)));
    }

    fn end(&self) {
        self.page.set_place(None);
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

    fn serving(&self) {
        self.page.set_serving();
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

/// The starter's side of one process's page: the memfd it hands to every
/// start of the process, and when it last saw the beats move.
pub struct Timed {
    fd: OwnedFd,
    page: Page,
    /// The beats when the starter last saw them change, and when.
    seen: (u64, Instant),
}

impl Timed {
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
        })
    }

    pub fn page(&self) -> &Page {
        &self.page
    }

    /// Readies the page for the next start of the process, with no beats
    /// and not serving, and returns it to hand over.
    pub fn hand_over(&self) -> BorrowedFd<'_> {
        self.page.reset();
        self.fd.as_fd()
    }

    /// Counts the process started at `now` silent from then.
    pub fn started(&mut self, now: Instant) {
        self.seen = (self.page.beats().0, now);
    }

    /// Notes the beats made by `now`, and returns whether the last of them
    /// named a suspect.
    fn look(&mut self, now: Instant) -> bool {
        let (beats, named) = self.page.beats();
        if beats != self.seen.0 {
            self.seen = (beats, now);
        }
        named
    }

    /// Returns when the process counts as hung unless it beats again,
    /// `timeout` after the starter last saw its beats move, noting the beats
    /// it made by `now`. `None` past the last time there is.
    pub fn deadline(&mut self, now: Instant, timeout: Duration) -> Option<Instant> {
        self.look(now);
        self.seen.1.checked_add(timeout)
    }
}

/// The starter's side of the indexer: its page, and what crashed it.
pub struct Supervisor {
    timed: Timed,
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
        Ok(Self {
            timed: Timed::new(now)?,
            failures: Failures::default(),
            injected: false,
        })
    }

    /// Readies the page for the next indexer, naming nothing and the skips
    /// so far, and returns it to hand over.
    pub fn hand_over(&self) -> BorrowedFd<'_> {
        self.timed.page.clear();
        self.timed.page.set_skips(self.failures.skips());
        self.timed.hand_over()
    }

    /// Counts the indexer started at `now` silent from then.
    pub fn started(&mut self, now: Instant) {
        self.timed.started(now);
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
    /// one entry or training. `None` past the last time there is.
    pub fn deadline(&mut self, now: Instant, starter: &StarterSection) -> Option<Instant> {
        let timeout = if self.timed.look(now) {
            starter.suspect_timeout
        } else {
            starter.heartbeat_timeout
        };
        self.timed.seen.1.checked_add(timeout)
    }

    /// Returns what the indexer's last beat named, if anything.
    pub fn suspect(&self) -> Option<(TopicId, Suspect)> {
        self.timed.page.suspect()
    }

    /// Records that the indexer failed, then that it exited. A skip made at
    /// this failure that the indexer had cleared is dropped with the cleared
    /// one, and is not returned as made.
    pub fn failed(&mut self) -> Failed {
        let suspect = self.timed.page.suspect();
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
            .timed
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

/// The starter's watch over every process's page: the indexer's
/// [`Supervisor`], and a [`Timed`] for each other process the incarnation
/// runs.
pub struct HeartbeatPages {
    indexer: Supervisor,
    timed: Vec<(Process, Timed)>,
}

impl HeartbeatPages {
    /// Makes a page for the indexer and for each of `processes` but it.
    ///
    /// # Errors
    ///
    /// Returns the error of creating or mapping a page.
    pub fn new(processes: impl Iterator<Item = Process>, now: Instant) -> io::Result<Self> {
        Ok(Self {
            indexer: Supervisor::new(now)?,
            timed: processes
                .filter(|&process| process != Process::Indexer)
                .map(|process| Ok((process, Timed::new(now)?)))
                .collect::<io::Result<_>>()?,
        })
    }

    /// Returns whether `process` serves: whether `watched` holds it, as a
    /// process that runs and that the starter is not killing, and its page
    /// says it serves.
    pub fn serving(&self, process: Process, watched: &dyn Fn(Process) -> bool) -> bool {
        watched(process) && self.page(process).is_some_and(Page::is_serving)
    }

    pub fn indexer(&mut self) -> &mut Supervisor {
        &mut self.indexer
    }

    fn timed(&self, process: Process) -> Option<&Timed> {
        self.timed
            .iter()
            .find_map(|(of, timed)| (*of == process).then_some(timed))
    }

    /// Returns the page of `process`, unless the incarnation does not run
    /// it.
    pub fn page(&self, process: Process) -> Option<&Page> {
        match process {
            Process::Indexer => Some(&self.indexer.timed.page),
            _ => self.timed(process).map(Timed::page),
        }
    }

    /// Readies the page of `process` for its next start and returns it to
    /// hand over, unless the incarnation does not run it.
    pub fn hand_over(&self, process: Process) -> Option<BorrowedFd<'_>> {
        match process {
            Process::Indexer => Some(self.indexer.hand_over()),
            _ => self.timed(process).map(Timed::hand_over),
        }
    }

    /// Counts `process`, started at `now`, silent from then.
    pub fn started(&mut self, process: Process, now: Instant) {
        if process == Process::Indexer {
            self.indexer.started(now);
        } else if let Some((_, timed)) = self.timed.iter_mut().find(|(of, _)| *of == process) {
            timed.started(now);
        }
    }

    /// Returns each process `watched` holds, with when it counts as hung
    /// unless it beats again, noting the beats each made by `now`.
    fn deadlines(
        &mut self,
        now: Instant,
        watched: &dyn Fn(Process) -> bool,
        starter: &StarterSection,
    ) -> Vec<(Process, Option<Instant>)> {
        let mut deadlines = Vec::new();
        if watched(Process::Indexer) {
            deadlines.push((Process::Indexer, self.indexer.deadline(now, starter)));
        }
        for (process, timed) in &mut self.timed {
            if watched(*process) {
                deadlines.push((*process, timed.deadline(now, starter.heartbeat_timeout)));
            }
        }
        deadlines
    }

    /// Returns the earliest time a process `watched` holds counts as hung
    /// unless it beats again, noting the beats each made by `now`. `watched`
    /// holds the processes that run and that the starter is not killing.
    pub fn deadline(
        &mut self,
        now: Instant,
        watched: &dyn Fn(Process) -> bool,
        starter: &StarterSection,
    ) -> Option<Instant> {
        self.deadlines(now, watched, starter)
            .into_iter()
            .filter_map(|(_, deadline)| deadline)
            .min()
    }

    /// Returns the processes `watched` holds that count as hung at `now`.
    pub fn stalled(
        &mut self,
        now: Instant,
        watched: &dyn Fn(Process) -> bool,
        starter: &StarterSection,
    ) -> Vec<Process> {
        self.deadlines(now, watched, starter)
            .into_iter()
            .filter(|(_, deadline)| deadline.is_some_and(|deadline| deadline <= now))
            .map(|(process, _)| process)
            .collect()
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
            Some(start + otherwise)
        );
        indexer.beat(Some((A, Suspect::Entry(Lsn(1)))));
        let later = start + parsing;
        assert_eq!(
            supervisor.deadline(later, &timeouts(parsing, otherwise)),
            Some(later + parsing)
        );
        assert_eq!(
            supervisor.deadline(later + parsing, &timeouts(parsing, otherwise)),
            Some(later + parsing)
        );
        indexer.beat(None);
        let applying = later + parsing / 2;
        assert_eq!(
            supervisor.deadline(applying, &timeouts(parsing, otherwise)),
            Some(applying + otherwise)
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
                let named = supervisor.timed.seen.0 % 2 == 1;
                let timeout = if named { parsing } else { otherwise };
                if deadline != Some(supervisor.timed.seen.1 + timeout) {
                    stop.store(true, Ordering::Relaxed);
                    panic!("beat {} given the other timeout", supervisor.timed.seen.0);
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
            Some(start + suspect)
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

        fn serving(&self) {
            self.0.serving();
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

    const AT: Instant = Instant::from_nanos(1_000_000_000_000);
    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn a_process_is_hung_its_timeout_after_its_start_or_its_last_beat_seen() {
        let mut timed = Timed::new(AT).unwrap();
        let process = Page::map(timed.hand_over()).unwrap();
        timed.started(AT);
        assert_eq!(timed.deadline(AT + MINUTE / 2, MINUTE), Some(AT + MINUTE));
        process.beat(None);
        let seen = AT + MINUTE / 2;
        assert_eq!(timed.deadline(seen, MINUTE), Some(seen + MINUTE));
        assert_eq!(timed.deadline(seen + MINUTE, MINUTE), Some(seen + MINUTE));
    }

    #[test]
    fn a_deadline_past_the_last_time_there_is_is_none() {
        let end = Instant::from_nanos(u64::MAX - 1);
        let mut timed = Timed::new(end).unwrap();
        timed.started(end);
        assert_eq!(timed.deadline(end, MINUTE), None);
        let mut supervisor = Supervisor::new(end).unwrap();
        supervisor.started(end);
        assert_eq!(supervisor.deadline(end, &timeouts(MINUTE, MINUTE)), None);
    }

    #[test]
    fn a_hand_over_zeroes_the_beats_and_keeps_what_the_last_beat_named() {
        let timed = Timed::new(AT).unwrap();
        let process = Page::map(timed.hand_over()).unwrap();
        process.beat(None);
        process.beat(Some((A, Suspect::Entry(Lsn(7)))));
        let _ = timed.hand_over();
        assert_eq!(process.beats(), (0, true));
        assert_eq!(process.suspect(), Some((A, Suspect::Entry(Lsn(7)))));
    }

    #[test]
    fn a_hand_over_of_the_indexers_page_also_forgets_what_its_last_beat_named() {
        let supervisor = Supervisor::new(AT).unwrap();
        let indexer = Page::map(supervisor.hand_over()).unwrap();
        indexer.beat(Some((A, Suspect::Entry(Lsn(7)))));
        let _ = supervisor.hand_over();
        assert_eq!(indexer.beats(), (0, false));
    }

    fn watch() -> HeartbeatPages {
        HeartbeatPages::new(
            <Process as strum::VariantArray>::VARIANTS.iter().copied(),
            AT,
        )
        .unwrap()
    }

    #[test]
    fn the_watch_finds_the_indexer_hung_at_its_timeout_and_not_before() {
        let mut watch = watch();
        let indexer = Page::map(watch.hand_over(Process::Indexer).unwrap()).unwrap();
        watch.started(Process::Indexer, AT);
        let starter = timeouts(MINUTE / 2, MINUTE);
        let all = |process: Process| process == Process::Indexer;
        assert_eq!(watch.deadline(AT, &all, &starter), Some(AT + MINUTE));
        assert_eq!(watch.stalled(AT + MINUTE / 2, &all, &starter), []);
        indexer.beat(Some((A, Suspect::Entry(Lsn(1)))));
        let seen = AT + MINUTE / 2;
        assert_eq!(watch.stalled(seen, &all, &starter), []);
        assert_eq!(
            watch.deadline(seen, &all, &starter),
            Some(seen + MINUTE / 2)
        );
        assert_eq!(
            watch.stalled(seen + MINUTE / 2 - Duration::from_nanos(1), &all, &starter),
            []
        );
        assert_eq!(
            watch.stalled(seen + MINUTE / 2, &all, &starter),
            [Process::Indexer]
        );
        let killing = |_: Process| false;
        assert_eq!(watch.stalled(seen + MINUTE, &killing, &starter), []);
        assert_eq!(watch.deadline(seen + MINUTE, &killing, &starter), None);
    }

    #[test]
    fn the_watch_finds_a_silent_process_hung_at_the_heartbeat_timeout_alone() {
        let mut watch = watch();
        let (silent, beating) = (Process::IngestKeyHolder, Process::QueryKeyHolder);
        let beats = Beats(Page::map(watch.hand_over(beating).unwrap()).unwrap());
        watch.started(silent, AT);
        watch.started(beating, AT);
        let starter = timeouts(MINUTE / 2, MINUTE);
        let all = |process: Process| process == silent || process == beating;
        assert_eq!(watch.stalled(AT + MINUTE / 2, &all, &starter), []);
        beats.beat();
        let mut stalled = watch.stalled(AT + MINUTE / 2, &all, &starter);
        assert_eq!(stalled, []);
        stalled = watch.stalled(AT + MINUTE, &all, &starter);
        assert_eq!(stalled, [silent]);
        let killing = |process: Process| process == beating;
        assert_eq!(watch.stalled(AT + MINUTE, &killing, &starter), []);
        assert_eq!(
            watch.deadline(AT + MINUTE, &killing, &starter),
            Some(AT + MINUTE / 2 + MINUTE)
        );
    }

    #[test]
    fn a_process_serves_once_it_says_so_until_its_page_is_handed_over_again() {
        let watch = watch();
        let process = Process::QueryKeyHolder;
        let beats = Beats(Page::map(watch.hand_over(process).unwrap()).unwrap());
        let all = |_: Process| true;
        assert!(!watch.serving(process, &all));
        beats.serving();
        assert!(watch.serving(process, &all));
        assert!(!watch.serving(process, &|other| other != process));
        let _ = watch.hand_over(process);
        assert!(!watch.serving(process, &all));
    }

    #[test]
    fn the_verifiers_place_outlives_a_hand_over_and_a_cleared_suspect() {
        let timed = Timed::new(AT).unwrap();
        let verifier = Watched::new(Page::map(timed.hand_over()).unwrap());
        assert_eq!(Place::place(&verifier), None);
        verifier.begin(B, 2);
        let _ = timed.hand_over();
        timed.page().clear();
        let next = Watched::new(Page::map(timed.hand_over()).unwrap());
        assert_eq!(Place::place(&next), Some((B, 2)));
        next.end();
        assert_eq!(Place::place(&verifier), None);
    }

    #[test]
    fn a_place_half_written_leaves_the_current_one_whole_until_it_is_committed() {
        let fd = Page::create().unwrap();
        let page = Page::map(&fd).unwrap();
        page.set_place(Some((A, 1)));
        let next = Page::place_at(1 - page.current());
        page.store_topic(next, B);
        page.0[next + KIND].store(2, Ordering::Relaxed);
        assert_eq!(page.place(), Some((A, 1)));
        page.0[CURRENT].store((1 - page.current()) as u64, Ordering::Release);
        assert_eq!(page.place(), Some((B, 2)));
        page.set_place(None);
        assert_eq!(page.place(), None);
    }

    #[test]
    fn a_new_place_is_written_beside_the_current_one_which_it_then_replaces() {
        let fd = Page::create().unwrap();
        let page = Page::map(&fd).unwrap();
        page.set_place(Some((A, 1)));
        let first = page.current();
        page.set_place(Some((B, 2)));
        assert_eq!(page.current(), 1 - first);
        assert_eq!(page.place(), Some((B, 2)));
        let left = Page::place_at(first);
        assert_eq!(
            (
                page.load_topic(left),
                page.0[left + KIND].load(Ordering::Relaxed)
            ),
            (A, 1)
        );
    }

    #[test]
    fn the_watch_never_finds_hung_a_process_that_keeps_beating_across_timeouts() {
        let mut watch = watch();
        let process = Process::QueryKeyHolder;
        let beats = Beats(Page::map(watch.hand_over(process).unwrap()).unwrap());
        watch.started(process, AT);
        let starter = timeouts(MINUTE / 2, MINUTE);
        let only = |other: Process| other == process;
        let mut now = AT;
        for _ in 0..10 {
            now += MINUTE / 2;
            beats.beat();
            assert_eq!(watch.stalled(now, &only, &starter), [], "at {now:?}");
            assert_eq!(watch.deadline(now, &only, &starter), Some(now + MINUTE));
        }
        assert_eq!(watch.stalled(now + MINUTE, &only, &starter), [process]);
    }
}
