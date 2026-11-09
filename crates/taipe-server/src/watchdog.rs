//! The indexer's watchdog: a page of memory the starter keeps and the indexer
//! beats, and the starter's account of the entries that crashed it.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::atomic::Ordering;

use taipe_core::index::Skips;
use taipe_core::log::{Lsn, TopicId};
use taipe_roles::indexer::Watchdog;
use taipe_sys::SharedTable;

/// Slots of the page, each an `AtomicU64`: a count of beats, whether the
/// indexer is parsing an entry and which, then the entries to skip.
const BEATS: usize = 0;
const PARSING: usize = 1;
const PARSED: usize = 2;
const SKIP_COUNT: usize = PARSED + ENTRY;
const SKIPS: usize = SKIP_COUNT + 1;
/// Slots of one entry: its topic, then its LSN.
const ENTRY: usize = 3;
/// Entries to skip the page holds; past them the oldest is forgotten, which
/// costs one more failure if the indexer has not stored its skip yet.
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
        self.0[PARSING].store(u64::from(parsing.is_some()), Ordering::Relaxed);
        self.0[BEATS].fetch_add(1, Ordering::Release);
    }

    /// Returns how many beats the indexer counted.
    pub fn beats(&self) -> u64 {
        self.0[BEATS].load(Ordering::Acquire)
    }

    /// Returns the entry the indexer last said it was parsing, if its last
    /// beat named one.
    pub fn parsing(&self) -> Option<Entry> {
        (self.0[PARSING].load(Ordering::Relaxed) == 1).then(|| self.load_entry(PARSED))
    }

    /// Forgets the last beat's entry, before an indexer starts.
    pub fn clear(&self) {
        self.0[PARSING].store(0, Ordering::Relaxed);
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
        if !self.skips.contains(&entry) {
            self.skips.push(entry);
        }
        Some(entry)
    }

    /// Returns the entries to skip, the newest last.
    pub fn skips(&self) -> &[Entry] {
        &self.skips
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([0xb2; 16]);

    fn shared() -> (Page, Page) {
        let fd = Page::create().unwrap();
        (Page::map(&fd).unwrap(), Page::map(&fd).unwrap())
    }

    #[test]
    fn the_starter_sees_the_indexers_beats_and_last_entry() {
        let (indexer, starter) = shared();
        assert_eq!((starter.beats(), starter.parsing()), (0, None));
        indexer.beat(Some((B, Lsn(7))));
        assert_eq!((starter.beats(), starter.parsing()), (1, Some((B, Lsn(7)))));
        indexer.beat(None);
        assert_eq!((starter.beats(), starter.parsing()), (2, None));
        indexer.beat(Some((A, Lsn(u64::MAX))));
        starter.clear();
        assert_eq!(starter.parsing(), None);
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
