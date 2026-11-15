use std::num::NonZeroUsize;

use taipe_core::log::{IdentityId, TopicId};

pub use crate::fair::Ticket;
use crate::fair::Tiers;

/// A request costs what it counts against the front's memory budget, its
/// bytes and the per-line allowance, and a base that every request costs
/// the worker whatever its size, known before it runs: the time the front
/// sees an answer take would include the requests ahead of it in the window.
/// Each stream's requests run in the order queued, so its appends reach the
/// log in the order its collector sent them, while a live stream passes its
/// own collector's backfill. Training is queued under no identity: the topic
/// pays for it and takes turns with its identities.
pub struct Scheduler<T> {
    tiers: Tiers<Job<T>, (), u64, Option<IdentityId>>,
    window: NonZeroUsize,
}

struct Job<T> {
    cost: u64,
    item: T,
}

impl<T> Scheduler<T> {
    const LAG: u64 = 4 << 20;
    const BASE: u64 = 8 << 10;
    const OWN_WORK: u64 = 0;

    #[must_use]
    pub fn new(window: NonZeroUsize) -> Self {
        Self {
            tiers: Tiers::new(Self::LAG),
            window,
        }
    }

    pub fn push(
        &mut self,
        topic: TopicId,
        identity: IdentityId,
        stream: u64,
        cost: u64,
        item: T,
    ) -> Ticket {
        self.queue(topic, Some(identity), stream, cost, item)
    }

    pub fn push_own(&mut self, topic: TopicId, cost: u64, item: T) -> Ticket {
        self.queue(topic, None, Self::OWN_WORK, cost, item)
    }

    fn queue(
        &mut self,
        topic: TopicId,
        identity: Option<IdentityId>,
        stream: u64,
        cost: u64,
        item: T,
    ) -> Ticket {
        let cost = cost.saturating_add(Self::BASE);
        self.tiers
            .push_keyed(topic, identity, stream, Job { cost, item })
    }

    pub fn next(&mut self) -> Option<(Ticket, T)> {
        if self.tiers.running() >= self.window.get() {
            return None;
        }
        let (ticket, Job { item, .. }) = self.tiers.pop(|(), job| job.cost)?;
        Some((ticket, item))
    }

    pub fn done(&mut self, ticket: Ticket) {
        self.tiers.finish(ticket, |charged, ()| charged);
    }

    pub fn skipped(&mut self, ticket: Ticket) {
        self.tiers.finish(ticket, |_, ()| 0);
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::log::conformance::MIB;

    use super::*;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([2; 16]);
    const X: IdentityId = IdentityId([7; 16]);
    const Y: IdentityId = IdentityId([8; 16]);
    const OLD: u64 = 1;
    const NEW: u64 = 2;

    fn window(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    fn drain<I>(scheduler: &mut Scheduler<I>) -> Vec<I> {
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
            scheduler.push(A, X, OLD, MIB, i);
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
            scheduler.push(A, X, OLD, MIB, (A, i));
        }
        scheduler.push(B, Y, NEW, 300, (B, 0));
        let sent = drain(&mut scheduler);
        let live = sent.iter().position(|&(topic, _)| topic == B).unwrap();
        assert!(live <= 1, "the live line waited behind {live} appends");
    }

    #[test]
    fn a_live_stream_passes_its_own_collectors_backfill_in_order() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..16 {
            scheduler.push(A, X, OLD, MIB, (OLD, i));
        }
        scheduler.push(A, X, NEW, 300, (NEW, 0));
        let sent = drain(&mut scheduler);
        let live = sent.iter().position(|&(stream, _)| stream == NEW).unwrap();
        assert!(live <= 1, "the live stream waited behind {live} appends");
        let old: Vec<u32> = sent
            .iter()
            .filter(|&&(stream, _)| stream == OLD)
            .map(|&(_, i)| i)
            .collect();
        assert_eq!(old, (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn topics_sending_alike_take_turns() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..3 {
            scheduler.push(A, X, OLD, MIB, (A, i));
            scheduler.push(B, Y, OLD, MIB, (B, i));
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
            scheduler.push(A, X, OLD, MIB, (A, i));
        }
        for i in 0..64 {
            scheduler.push(B, Y, OLD, 64 << 10, (B, i));
        }
        let sent = drain(&mut scheduler);
        let first_mib = &sent[..sent.iter().position(|&(t, i)| t == A && i == 1).unwrap()];
        let small = first_mib.iter().filter(|&&(t, _)| t == B).count();
        assert!(
            small >= 12,
            "only {small} small appends shared the first MiB"
        );
    }

    #[test]
    fn a_tiny_request_costs_at_least_the_base() {
        let mut scheduler = Scheduler::new(window(1));
        for i in 0..200 {
            scheduler.push(A, X, OLD, 100, (A, i));
            scheduler.push(B, Y, OLD, 8 << 10, (B, i));
        }
        let sent = drain(&mut scheduler);
        let tenth = sent.iter().position(|&(t, i)| t == B && i == 10).unwrap();
        let tiny = sent[..tenth].iter().filter(|&&(t, _)| t == A).count();
        assert!(tiny <= 25, "{tiny} tiny appends ran beside ten of 8 KiB");
    }

    #[test]
    fn a_topics_own_work_is_charged_to_the_topic() {
        let mut scheduler = Scheduler::new(window(1));
        scheduler.push_own(A, 8 * MIB, (A, 0));
        for i in 1..=4 {
            scheduler.push(A, X, OLD, MIB, (A, i));
            scheduler.push(B, Y, OLD, MIB, (B, i));
        }
        let sent = drain(&mut scheduler);
        assert_eq!(sent[0], (A, 0));
        assert!(sent[1..5].iter().all(|&(topic, _)| topic == B), "{sent:?}");
    }

    #[test]
    fn a_topics_own_work_is_charged_to_none_of_its_identities() {
        let mut scheduler = Scheduler::new(window(1));
        scheduler.push_own(A, 8 * MIB, None);
        for _ in 0..4 {
            scheduler.push(A, X, OLD, MIB, Some(X));
            scheduler.push(A, Y, OLD, MIB, Some(Y));
        }
        let sent = drain(&mut scheduler);
        assert_eq!(sent[0], None);
        let x = sent[1..5].iter().filter(|&&sent| sent == Some(X)).count();
        assert_eq!(x, 2, "{sent:?}");
    }

    #[test]
    fn a_skipped_request_frees_its_place_and_is_charged_nothing() {
        let mut scheduler = Scheduler::new(window(1));
        scheduler.push(A, X, OLD, 8 * MIB, (A, 0));
        scheduler.push(A, X, OLD, MIB, (A, 1));
        scheduler.push(B, Y, OLD, MIB, (B, 0));
        let (ticket, _) = scheduler.next().unwrap();
        scheduler.skipped(ticket);
        assert_eq!(drain(&mut scheduler)[0], (A, 1), "A was charged nothing");
    }
}
