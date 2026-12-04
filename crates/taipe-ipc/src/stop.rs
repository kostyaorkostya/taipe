use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use taipe_core::clock::Instant;

use serde::{Deserialize, Serialize};

/// Slots in a [`Cancels`] table of [`Cancels::local`], and those the
/// server's processes share.
pub const CANCEL_SLOTS: usize = 1024;

/// Why a server answered a request without running it to its end.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Unanswered {
    #[error("its deadline passed")]
    Expired,
    #[error("it was cancelled")]
    Cancelled,
}

/// The table of cancelled calls that a client marks and its server reads,
/// one channel's alone: a table that outlived its channel would cancel the
/// new channel's calls of the same ids.
///
/// A call is cancelled when the slot of its id, modulo the table's length,
/// holds one more than its id, so that an empty slot or a stale cancel
/// matches no call. A cancel is lost once a call as many ids later as the
/// table has slots is cancelled while it is in flight.
#[derive(Clone)]
pub struct Cancels(Arc<dyn Deref<Target = [AtomicU64]> + Send + Sync>);

impl Cancels {
    /// Reads and marks cancels in `slots`, such as a table shared between
    /// processes, zeroed at first.
    ///
    /// # Panics
    ///
    /// Panics if `slots` is empty.
    pub fn new(slots: impl Deref<Target = [AtomicU64]> + Send + Sync + 'static) -> Self {
        assert!(!slots.is_empty(), "a cancels table without slots");
        Self(Arc::new(slots))
    }

    /// Returns a table of [`CANCEL_SLOTS`] in this process's memory, for a
    /// client and a server in one process.
    #[must_use]
    pub fn local() -> Self {
        Self::new(
            (0..CANCEL_SLOTS)
                .map(|_| AtomicU64::new(0))
                .collect::<Box<[_]>>(),
        )
    }

    fn slot(&self, id: u64) -> &AtomicU64 {
        let slots = &**self.0;
        let len = u64::try_from(slots.len()).unwrap_or(u64::MAX);
        &slots[usize::try_from(id % len).unwrap_or_default()]
    }

    pub(crate) fn cancel(&self, id: u64) {
        if let Some(mark) = id.checked_add(1) {
            self.slot(id).store(mark, Ordering::Relaxed);
        }
    }

    fn cancelled(&self, id: u64) -> bool {
        id.checked_add(1)
            .is_some_and(|mark| self.slot(id).load(Ordering::Relaxed) == mark)
    }
}

/// Whether the request being answered should stop: its deadline passed, or
/// its caller cancelled it. Cheap to clone and to ask, so that a handler can
/// hand it to work that checks it often.
#[derive(Clone)]
pub struct Stop {
    id: u64,
    deadline: Option<Instant>,
    cancels: Option<Cancels>,
}

impl Stop {
    pub(crate) fn new(id: u64, deadline: Option<Instant>, cancels: Option<Cancels>) -> Self {
        Self {
            id,
            deadline,
            cancels,
        }
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn cancelled(&self) -> bool {
        self.cancels
            .as_ref()
            .is_some_and(|cancels| cancels.cancelled(self.id))
    }

    /// Returns why the request should stop at `now`, if it should.
    pub fn reason(&self, now: Instant) -> Option<Unanswered> {
        if self.cancelled() {
            Some(Unanswered::Cancelled)
        } else if self.deadline.is_some_and(|deadline| now >= deadline) {
            Some(Unanswered::Expired)
        } else {
            None
        }
    }
}

impl std::fmt::Debug for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stop")
            .field("id", &self.id)
            .field("deadline", &self.deadline)
            .field("cancellable", &self.cancels.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    use taipe_core::clock::{Clock as _, SystemClock};

    const SLOTS: u64 = CANCEL_SLOTS as u64;

    #[test]
    fn a_cancel_stops_its_own_id_alone() {
        let cancels = Cancels::local();
        let stop = |id| Stop::new(id, None, Some(cancels.clone()));
        cancels.cancel(5);
        assert!(stop(5).cancelled());
        assert!(!stop(4).cancelled());
        assert!(!stop(5 + SLOTS).cancelled());
    }

    #[test]
    fn a_later_id_in_the_same_slot_takes_it_over() {
        let cancels = Cancels::local();
        cancels.cancel(3);
        cancels.cancel(3 + SLOTS);
        assert!(!cancels.cancelled(3));
        assert!(cancels.cancelled(3 + SLOTS));
    }

    #[test]
    fn the_last_id_cannot_be_cancelled_nor_match_an_empty_slot() {
        let cancels = Cancels::local();
        assert!(!cancels.cancelled(u64::MAX));
        cancels.cancel(u64::MAX);
        assert!(!cancels.cancelled(u64::MAX));
    }

    #[test]
    fn a_table_of_any_length_wraps_ids_around_it() {
        let cancels = Cancels::new(
            vec![AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)].into_boxed_slice(),
        );
        cancels.cancel(7);
        assert!(cancels.cancelled(7));
        assert!(!cancels.cancelled(4));
    }

    #[test]
    fn a_passed_deadline_expires_and_a_cancel_wins_over_it() {
        let cancels = Cancels::local();
        let now = SystemClock.now();
        let stop = Stop::new(1, Some(now), Some(cancels.clone()));
        let before = now.checked_sub(Duration::from_nanos(1)).unwrap();
        assert_eq!(stop.reason(before), None);
        assert_eq!(stop.reason(now), Some(Unanswered::Expired));
        cancels.cancel(1);
        assert_eq!(stop.reason(before), Some(Unanswered::Cancelled));
        assert_eq!(stop.reason(now), Some(Unanswered::Cancelled));
        assert_eq!(Stop::new(2, None, None).reason(now), None);
    }
}
