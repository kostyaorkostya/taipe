//! Shares the ingest worker fairly: between topics, and within a topic
//! between identities, by start-time fair queuing over the bytes each has
//! had the worker take.

use std::num::NonZeroUsize;

use taipe_core::log::{IdentityId, TopicId};

pub use crate::fair::Ticket;
use crate::fair::Tiers;

/// Requests waiting for the worker, of which a window is in flight.
///
/// A request costs what it counts against the front's memory budget, its
/// bytes and the per-line allowance, known before it runs: the worker's
/// time for an append grows with its bytes, and the time the front sees an
/// answer take would include the requests ahead of it in the window. Each
/// identity's requests run in the order queued, so a stream's appends reach
/// the log in the order its collector sent them.
pub struct Scheduler<T> {
    tiers: Tiers<Job<T>>,
    window: NonZeroUsize,
    running: usize,
}

struct Job<T> {
    cost: u64,
    item: T,
}

impl<T> Scheduler<T> {
    /// How many bytes behind the others a topic or identity that becomes
    /// busy again starts at most: a few appends at the ceiling, so a burst
    /// after a quiet spell runs next without banking more.
    pub const LAG: u64 = 4 << 20;

    /// Returns a scheduler that keeps up to `window` requests in flight.
    #[must_use]
    pub fn new(window: NonZeroUsize) -> Self {
        Self {
            tiers: Tiers::new(Self::LAG),
            window,
            running: 0,
        }
    }

    /// Queues `item` from `identity` of `topic`, costing `cost` bytes.
    pub fn push(&mut self, topic: TopicId, identity: IdentityId, cost: u64, item: T) -> Ticket {
        self.tiers.push(topic, identity, Job { cost, item })
    }

    /// Returns the request to send next, while the window has room.
    pub fn next(&mut self) -> Option<(Ticket, T)> {
        if self.running >= self.window.get() {
            return None;
        }
        let (ticket, Job { item, .. }) = self.tiers.pop(|(), job| job.cost)?;
        self.running += 1;
        Some((ticket, item))
    }

    /// Frees the place of `ticket` in the window once the worker answered
    /// it.
    pub fn done(&mut self, ticket: Ticket) {
        if self.tiers.finish(ticket, |charged, ()| charged) {
            self.running -= 1;
        }
    }

    /// Frees the place of `ticket`, which was not sent after all, as no one
    /// waits for its answer, and gives back what it was charged.
    pub fn skipped(&mut self, ticket: Ticket) {
        if self.tiers.finish(ticket, |_, ()| 0) {
            self.running -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([2; 16]);
    const X: IdentityId = IdentityId([7; 16]);
    const Y: IdentityId = IdentityId([8; 16]);
    const MIB: u64 = 1 << 20;

    fn window(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    /// Sends one request at a time until none is queued, and returns them in
    /// the order sent.
    fn drain(scheduler: &mut Scheduler<(TopicId, u32)>) -> Vec<(TopicId, u32)> {
        let mut sent = Vec::new();
        while let Some((ticket, item)) = scheduler.next() {
            sent.push(item);
            scheduler.done(ticket);
        }
        sent
    }

    #[test]
    fn a_window_of_requests_is_in_flight_at_most() {
        let mut scheduler = Scheduler::new(window(2));
        for i in 0..3 {
            scheduler.push(A, X, MIB, i);
        }
        let (first, _) = scheduler.next().unwrap();
        assert!(scheduler.next().is_some());
        assert!(scheduler.next().is_none(), "the window is full");
        scheduler.done(first);
        assert_eq!(scheduler.next().map(|(_, item)| item), Some(2));
    }

    #[test]
    fn a_live_line_runs_ahead_of_a_backfill_queued_before_it() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..32 {
            scheduler.push(A, X, MIB, (A, i));
        }
        scheduler.push(B, Y, 300, (B, 0));
        let sent = drain(&mut scheduler);
        let live = sent.iter().position(|&(topic, _)| topic == B).unwrap();
        assert!(live <= 1, "the live line waited behind {live} appends");
    }

    #[test]
    fn topics_sending_alike_take_turns() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..3 {
            scheduler.push(A, X, MIB, (A, i));
            scheduler.push(B, Y, MIB, (B, i));
        }
        let topics: Vec<_> = drain(&mut scheduler)
            .into_iter()
            .map(|(topic, _)| topic)
            .collect();
        assert_eq!(topics, [A, B, A, B, A, B]);
    }

    #[test]
    fn small_requests_get_bytes_not_turns_alike() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..4 {
            scheduler.push(A, X, MIB, (A, i));
        }
        for i in 0..64 {
            scheduler.push(B, Y, 64 << 10, (B, i));
        }
        let sent = drain(&mut scheduler);
        let first_four_mib = &sent[..sent.iter().position(|&(t, i)| t == A && i == 1).unwrap()];
        let small = first_four_mib.iter().filter(|&&(t, _)| t == B).count();
        assert!(
            small >= 15,
            "only {small} small appends shared the first MiB"
        );
    }

    #[test]
    fn an_identitys_requests_keep_their_order() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..5 {
            scheduler.push(A, X, MIB, (A, i));
            scheduler.push(A, Y, 10, (B, 100 + i));
        }
        let x: Vec<u32> = drain(&mut scheduler)
            .into_iter()
            .filter(|&(topic, _)| topic == A)
            .map(|(_, i)| i)
            .collect();
        assert_eq!(x, [0, 1, 2, 3, 4]);
    }

    #[test]
    fn a_skipped_request_frees_its_place_and_is_charged_nothing() {
        let mut scheduler = Scheduler::new(window(1));
        scheduler.push(A, X, 8 * MIB, (A, 0));
        scheduler.push(A, X, MIB, (A, 1));
        scheduler.push(B, Y, MIB, (B, 0));
        let (ticket, _) = scheduler.next().unwrap();
        scheduler.skipped(ticket);
        assert_eq!(drain(&mut scheduler)[0], (A, 1), "A was charged nothing");
    }
}
