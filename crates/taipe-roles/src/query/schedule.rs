//! Shares the query worker's time fairly: between topics, and within a topic
//! between identities, by start-time fair queuing over the worker time each
//! has used.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use taipe_core::log::{IdentityId, TopicId};

pub use crate::fair::Ticket;
use crate::fair::Tiers;

/// The least a request is assumed to cost, in nanoseconds.
const MIN_ESTIMATE: u64 = 1_000_000;

#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Requests the worker runs at once, one per channel.
    pub lanes: usize,
    /// How far behind the others a topic or identity that becomes busy again
    /// starts: the most worker time it gets ahead of them for having been
    /// idle.
    pub lag: Duration,
    pub max_queued_per_identity: usize,
    pub max_queued_per_topic: usize,
    /// The least time a request must have left when its turn comes; one with
    /// less is answered without running.
    pub min_run: Duration,
    /// What a request is first assumed to cost, before an identity's requests
    /// were measured.
    pub first_estimate: Duration,
    /// The most a request is assumed to cost, as long as the longest budget.
    pub max_estimate: Duration,
}

/// What the scheduler says to do next.
#[derive(Debug, PartialEq)]
pub enum Next<T> {
    /// Run `item` on `lane` by `deadline`, then say [`Scheduler::done`] with
    /// its cost.
    Run {
        ticket: Ticket,
        lane: usize,
        deadline: Instant,
        item: T,
    },
    /// Answer `item` without running it: its time ran out, or would have
    /// before it could do any work.
    Late(T),
    /// Nothing to do until a request arrives, one is done, or `until`.
    Wait { until: Option<Instant> },
}

/// Requests waiting for the worker, and the share of its time each topic
/// and identity has had.
///
/// Each topic, and each identity within a topic, has a virtual time: the
/// worker time it has used, in nanoseconds, from where it last became busy.
/// A free lane goes to the topic with the least, then to the identity with
/// the least within it, whose oldest request runs. A request is charged an
/// estimate of its cost when it starts, so that one topic cannot take every
/// free lane before its first charge lands, and the estimate is corrected by
/// the cost measured once it is done. With one topic busy, it gets every
/// lane.
pub struct Scheduler<T> {
    config: Config,
    tiers: Tiers<Queued<T>, Estimate>,
    /// Whose each queued request is, to take it out when its time runs out.
    queued: HashMap<Ticket, (TopicId, IdentityId)>,
    by_deadline: BTreeSet<(Instant, Ticket)>,
    /// The lane of each request running.
    running: HashMap<Ticket, usize>,
    free_lanes: Vec<usize>,
}

struct Queued<T> {
    deadline: Instant,
    item: T,
}

/// What a request of an identity is assumed to cost before it runs, once
/// one of its requests was measured.
type Estimate = Option<u64>;

impl<T> Scheduler<T> {
    /// # Panics
    ///
    /// Panics if `config` has no lanes.
    #[must_use]
    pub fn new(config: Config) -> Self {
        assert!(config.lanes > 0);
        Self {
            config,
            tiers: Tiers::new(nanos(config.lag)),
            queued: HashMap::new(),
            by_deadline: BTreeSet::new(),
            running: HashMap::new(),
            free_lanes: (0..config.lanes).rev().collect(),
        }
    }

    /// Queues `item` from `identity` of `topic`, to run by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns `item` if its identity or its topic has as many requests
    /// queued as it may.
    pub fn push(
        &mut self,
        topic: TopicId,
        identity: IdentityId,
        deadline: Instant,
        item: T,
    ) -> Result<Ticket, T> {
        let (topic_queued, identity_queued) = self.tiers.queued(topic, identity);
        if topic_queued >= self.config.max_queued_per_topic
            || identity_queued >= self.config.max_queued_per_identity
        {
            return Err(item);
        }
        let ticket = self.tiers.push(topic, identity, Queued { deadline, item });
        self.queued.insert(ticket, (topic, identity));
        self.by_deadline.insert((deadline, ticket));
        Ok(ticket)
    }

    /// Returns what to do at `now`: answer a request whose time ran out, run
    /// one on a free lane, or wait.
    pub fn next(&mut self, now: Instant) -> Next<T> {
        if let Some(&(deadline, ticket)) = self.by_deadline.first()
            && deadline.saturating_duration_since(now) < self.config.min_run
        {
            return Next::Late(self.remove(ticket).expect("a ticket by deadline is queued"));
        }
        let Some(&lane) = self.free_lanes.last() else {
            return self.wait();
        };
        let first_estimate = nanos(self.config.first_estimate);
        let Some((ticket, Queued { deadline, item })) = self
            .tiers
            .pop(|estimate, _| estimate.unwrap_or(first_estimate))
        else {
            return self.wait();
        };
        self.queued.remove(&ticket);
        self.by_deadline.remove(&(deadline, ticket));
        self.free_lanes.pop();
        self.running.insert(ticket, lane);
        Next::Run {
            ticket,
            lane,
            deadline,
            item,
        }
    }

    /// Frees the lane of `ticket`, which the worker answered after `cost`, and
    /// charges its topic and identity what it cost beyond its estimate.
    pub fn done(&mut self, ticket: Ticket, cost: Duration) {
        self.finish(ticket, Some(nanos(cost)));
    }

    /// Frees the lane of `ticket`, which did not run after all, as its client
    /// went away, and gives back what it was charged; what it would have cost
    /// says nothing of its identity's other requests.
    pub fn skipped(&mut self, ticket: Ticket) {
        self.finish(ticket, None);
    }

    fn finish(&mut self, ticket: Ticket, cost: Option<u64>) {
        let Some(lane) = self.running.remove(&ticket) else {
            return;
        };
        let max = nanos(self.config.max_estimate).max(MIN_ESTIMATE);
        self.tiers.finish(ticket, |_, estimate| {
            let Some(cost) = cost else {
                return 0;
            };
            let before = estimate.unwrap_or(cost);
            *estimate = Some((before - before / 4 + cost / 4).clamp(MIN_ESTIMATE, max));
            cost
        });
        self.free_lanes.push(lane);
    }

    #[cfg(test)]
    fn queued(&self) -> usize {
        self.queued.len()
    }

    #[cfg(test)]
    fn running(&self) -> usize {
        self.running.len()
    }

    fn wait(&self) -> Next<T> {
        Next::Wait {
            until: self.by_deadline.first().map(|&(deadline, _)| {
                deadline
                    .checked_sub(self.config.min_run)
                    .unwrap_or(deadline)
            }),
        }
    }

    fn remove(&mut self, ticket: Ticket) -> Option<T> {
        let (topic, identity) = self.queued.remove(&ticket)?;
        let Queued { deadline, item } = self.tiers.remove(topic, identity, ticket)?;
        self.by_deadline.remove(&(deadline, ticket));
        Some(item)
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([2; 16]);
    const X: IdentityId = IdentityId([7; 16]);
    const Y: IdentityId = IdentityId([8; 16]);

    fn config(lanes: usize) -> Config {
        Config {
            lanes,
            lag: Duration::from_millis(250),
            max_queued_per_identity: 64,
            max_queued_per_topic: 256,
            min_run: Duration::from_millis(50),
            first_estimate: Duration::from_millis(20),
            max_estimate: Duration::from_secs(5),
        }
    }

    fn far(now: Instant) -> Instant {
        now + Duration::from_secs(3600)
    }

    /// Runs `scheduler` on a virtual clock until nothing is queued, each
    /// request taking what `cost` says, and returns the items in the order
    /// they started.
    fn simulate(
        scheduler: &mut Scheduler<(TopicId, u32)>,
        start: Instant,
        cost: impl Fn(TopicId) -> Duration,
    ) -> Vec<(TopicId, u32)> {
        let mut now = start;
        let mut running: Vec<(Instant, Ticket, TopicId)> = Vec::new();
        let mut started = Vec::new();
        loop {
            match scheduler.next(now) {
                Next::Run { ticket, item, .. } => {
                    running.push((now + cost(item.0), ticket, item.0));
                    started.push(item);
                }
                Next::Late(item) => panic!("{item:?} ran late"),
                Next::Wait { .. } => {
                    running.sort();
                    let Some((at, ticket, topic)) =
                        (!running.is_empty()).then(|| running.remove(0))
                    else {
                        return started;
                    };
                    now = at;
                    scheduler.done(ticket, cost(topic));
                }
            }
        }
    }

    #[test]
    fn a_lone_topic_gets_every_lane() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(3));
        for i in 0..5 {
            scheduler.push(A, X, far(now), i).unwrap();
        }
        let lanes: Vec<_> = (0..3)
            .map(|_| match scheduler.next(now) {
                Next::Run { lane, .. } => lane,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(lanes.len(), 3);
        assert!(matches!(scheduler.next(now), Next::Wait { .. }));
        assert_eq!(scheduler.running(), 3);
    }

    #[test]
    fn a_cheap_topic_is_not_starved_by_an_expensive_one() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        for i in 0..20 {
            scheduler.push(A, X, far(now), (A, i)).unwrap();
        }
        for i in 0..20 {
            scheduler.push(B, Y, far(now), (B, i)).unwrap();
        }
        let cost = |topic| {
            if topic == A {
                Duration::from_millis(500)
            } else {
                Duration::from_millis(5)
            }
        };
        let order = simulate(&mut scheduler, now, cost);
        let b_done_at = order.iter().rposition(|&(topic, _)| topic == B).unwrap();
        let a_before = order[..b_done_at]
            .iter()
            .filter(|&&(topic, _)| topic == A)
            .count();
        assert!(a_before <= 2, "{a_before} expensive requests ran first");
    }

    #[test]
    fn equal_costs_alternate() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        for i in 0..4 {
            scheduler.push(A, X, far(now), (A, i)).unwrap();
            scheduler.push(B, Y, far(now), (B, i)).unwrap();
        }
        let order = simulate(&mut scheduler, now, |_| Duration::from_millis(10));
        let topics: Vec<_> = order.iter().map(|&(topic, _)| topic).collect();
        assert_eq!(topics, [A, B, A, B, A, B, A, B]);
    }

    #[test]
    fn a_topic_back_from_idle_runs_next_but_banks_no_more_than_the_lag() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        for i in 0..60 {
            scheduler.push(A, X, far(now), (A, i)).unwrap();
        }
        let mut clock = now;
        for _ in 0..50 {
            let Next::Run { ticket, .. } = scheduler.next(clock) else {
                panic!("nothing ran");
            };
            clock += Duration::from_millis(100);
            scheduler.done(ticket, Duration::from_millis(100));
        }
        for i in 0..10 {
            scheduler.push(B, Y, far(clock), (B, i)).unwrap();
        }
        let order = simulate(&mut scheduler, clock, |_| Duration::from_millis(100));
        let ahead = order.iter().take_while(|&&(topic, _)| topic == B).count();
        // 250 ms of lag at 100 ms a request, and A's last charge.
        assert!((1..=4).contains(&ahead), "{ahead} ran before A had a turn");
    }

    #[test]
    fn identities_share_their_topic_fairly() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        for i in 0..10 {
            scheduler.push(A, X, far(now), (A, i)).unwrap();
        }
        scheduler.push(A, Y, far(now), (A, 100)).unwrap();
        let order = simulate(&mut scheduler, now, |_| Duration::from_millis(10));
        let y_at = order.iter().position(|&(_, i)| i == 100).unwrap();
        assert!(y_at <= 1, "the second identity waited behind {y_at}");
    }

    #[test]
    fn queues_are_capped_by_identity_and_by_topic() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(Config {
            max_queued_per_identity: 2,
            max_queued_per_topic: 3,
            ..config(1)
        });
        assert!(scheduler.push(A, X, far(now), 0).is_ok());
        assert!(scheduler.push(A, X, far(now), 1).is_ok());
        assert_eq!(scheduler.push(A, X, far(now), 2), Err(2));
        assert!(scheduler.push(A, Y, far(now), 3).is_ok());
        assert_eq!(scheduler.push(A, Y, far(now), 4), Err(4));
        assert!(scheduler.push(B, Y, far(now), 5).is_ok());
    }

    #[test]
    fn a_request_whose_time_runs_out_in_the_queue_is_late() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        scheduler.push(A, X, far(now), 0).unwrap();
        let Next::Run { .. } = scheduler.next(now) else {
            panic!("nothing ran");
        };
        scheduler
            .push(B, Y, now + Duration::from_millis(80), 1)
            .unwrap();
        assert_eq!(
            scheduler.next(now),
            Next::Wait {
                until: Some(now + Duration::from_millis(30))
            }
        );
        assert_eq!(
            scheduler.next(now + Duration::from_millis(31)),
            Next::Late(1)
        );
        assert_eq!(scheduler.queued(), 0);
    }

    #[test]
    fn a_skipped_request_is_charged_nothing_and_teaches_nothing() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        scheduler.push(A, X, far(now), 0).unwrap();
        let Next::Run { ticket, .. } = scheduler.next(now) else {
            panic!("nothing ran");
        };
        scheduler.done(ticket, Duration::from_millis(400));
        scheduler.push(A, X, far(now), 1).unwrap();
        let Next::Run { ticket, .. } = scheduler.next(now) else {
            panic!("nothing ran");
        };
        let estimate = |scheduler: &Scheduler<_>| *scheduler.tiers.state(A, X).unwrap();
        let before = estimate(&scheduler);
        let vt = scheduler.tiers.virtual_time(A).unwrap();
        scheduler.skipped(ticket);
        assert_eq!(estimate(&scheduler), before);
        assert!(scheduler.tiers.virtual_time(A).unwrap() < vt);
    }

    #[test]
    fn a_lane_is_freed_only_when_its_request_is_done() {
        let now = Instant::now();
        let mut scheduler = Scheduler::new(config(1));
        scheduler.push(A, X, far(now), 0).unwrap();
        scheduler.push(A, X, far(now), 1).unwrap();
        let Next::Run { ticket, lane, .. } = scheduler.next(now) else {
            panic!("nothing ran");
        };
        assert!(matches!(scheduler.next(now), Next::Wait { .. }));
        scheduler.done(ticket, Duration::from_secs(9));
        assert!(
            matches!(scheduler.next(now), Next::Run { lane: again, item: 1, .. } if again == lane)
        );
    }
}
