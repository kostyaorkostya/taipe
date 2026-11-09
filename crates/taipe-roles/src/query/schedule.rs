//! Shares the query worker's time fairly: between topics, and within a topic
//! between identities, by start-time fair queuing over the worker time each
//! has used.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::hash::Hash;
use std::time::{Duration, Instant};

use taipe_core::log::{IdentityId, TopicId};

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

/// Names a request from when it is queued until it is done.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Ticket(u64);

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
    topics: Fair<TopicId, Fair<IdentityId, VecDeque<Ticket>>>,
    queued: HashMap<Ticket, Queued<T>>,
    by_deadline: BTreeSet<(Instant, Ticket)>,
    running: HashMap<Ticket, Running>,
    free_lanes: Vec<usize>,
    next_ticket: u64,
}

struct Queued<T> {
    topic: TopicId,
    identity: IdentityId,
    deadline: Instant,
    item: T,
}

struct Running {
    topic: TopicId,
    identity: IdentityId,
    lane: usize,
    charged: u64,
}

impl<T> Scheduler<T> {
    /// # Panics
    ///
    /// Panics if `config` has no lanes.
    #[must_use]
    pub fn new(config: Config) -> Self {
        assert!(config.lanes > 0);
        let lag = nanos(config.lag);
        Self {
            config,
            topics: Fair::new(lag),
            queued: HashMap::new(),
            by_deadline: BTreeSet::new(),
            running: HashMap::new(),
            free_lanes: (0..config.lanes).rev().collect(),
            next_ticket: 0,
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
        let topic_flow = self.topics.flows.get(&topic);
        let topic_queued = topic_flow.map_or(0, |flow| flow.queued);
        let identity_queued = topic_flow
            .and_then(|flow| flow.child.flows.get(&identity))
            .map_or(0, |flow| flow.queued);
        if topic_queued >= self.config.max_queued_per_topic
            || identity_queued >= self.config.max_queued_per_identity
        {
            return Err(item);
        }
        let ticket = Ticket(self.next_ticket);
        self.next_ticket += 1;
        let lag = self.topics.lag;
        let identities = &mut self.topics.enter(topic, || Fair::new(lag)).child;
        identities
            .enter(identity, VecDeque::new)
            .child
            .push_back(ticket);
        self.queued.insert(
            ticket,
            Queued {
                topic,
                identity,
                deadline,
                item,
            },
        );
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
        let Some(topic) = self.topics.first() else {
            return self.wait();
        };
        let identities = &self.topics.flows[&topic].child;
        let identity = identities
            .first()
            .expect("a busy topic has a busy identity");
        let flow = &identities.flows[&identity];
        let ticket = *flow.child.front().expect("a busy identity has a request");
        let charged = flow
            .estimate
            .unwrap_or_else(|| nanos(self.config.first_estimate));
        let identities = &mut self.topics.start(topic, charged).child;
        identities.start(identity, charged).child.pop_front();
        let Queued { item, deadline, .. } = self.queued.remove(&ticket).expect("queued");
        self.by_deadline.remove(&(deadline, ticket));
        self.free_lanes.pop();
        self.running.insert(
            ticket,
            Running {
                topic,
                identity,
                lane,
                charged,
            },
        );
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
        let Some(running) = self.running.remove(&ticket) else {
            return;
        };
        let max = nanos(self.config.max_estimate).max(MIN_ESTIMATE);
        let charged = cost.unwrap_or(0);
        let identities = &mut self
            .topics
            .settle(running.topic, running.charged, charged)
            .child;
        let flow = identities.settle(running.identity, running.charged, charged);
        if let Some(cost) = cost {
            let estimate = flow.estimate.unwrap_or(cost);
            flow.estimate = Some((estimate - estimate / 4 + cost / 4).clamp(MIN_ESTIMATE, max));
        }
        identities.forget(running.identity);
        self.topics.forget(running.topic);
        self.free_lanes.push(running.lane);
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
        let Queued {
            topic,
            identity,
            deadline,
            item,
        } = self.queued.remove(&ticket)?;
        self.by_deadline.remove(&(deadline, ticket));
        let identities = &mut self.topics.leave(topic).child;
        let requests = &mut identities.leave(identity).child;
        requests.retain(|&queued| queued != ticket);
        identities.forget(identity);
        self.topics.forget(topic);
        Some(item)
    }
}

/// Start-time fair queuing between flows of one level.
struct Fair<K, C> {
    flows: HashMap<K, Flow<C>>,
    /// The flows with requests queued, by virtual time, then by when each
    /// became busy.
    ready: BTreeSet<(u64, u64, K)>,
    /// The virtual time of the latest start.
    now: u64,
    lag: u64,
    activations: u64,
}

struct Flow<C> {
    vt: u64,
    activation: u64,
    queued: usize,
    running: usize,
    /// What a request of this flow is assumed to cost before it runs; set at
    /// the identity level only.
    estimate: Option<u64>,
    child: C,
}

impl<K: Copy + Eq + Hash + Ord, C> Fair<K, C> {
    fn new(lag: u64) -> Self {
        Self {
            flows: HashMap::new(),
            ready: BTreeSet::new(),
            now: 0,
            lag,
            activations: 0,
        }
    }

    fn first(&self) -> Option<K> {
        self.ready.first().map(|&(_, _, key)| key)
    }

    /// Counts a request queued for `key`. A flow that was idle starts no
    /// earlier than the lag behind the latest start, so it runs next without
    /// having banked the time it was idle; one that ran over its share keeps
    /// that debt.
    fn enter(&mut self, key: K, child: impl FnOnce() -> C) -> &mut Flow<C> {
        let floor = self.now.saturating_sub(self.lag);
        let flow = self.flows.entry(key).or_insert_with(|| Flow {
            vt: floor,
            activation: 0,
            queued: 0,
            running: 0,
            estimate: None,
            child: child(),
        });
        if flow.queued == 0 {
            if flow.running == 0 {
                flow.vt = flow.vt.max(floor);
            }
            self.activations += 1;
            flow.activation = self.activations;
            self.ready.insert((flow.vt, flow.activation, key));
        }
        flow.queued += 1;
        flow
    }

    /// Starts a request of `key`, charging it `charged`.
    fn start(&mut self, key: K, charged: u64) -> &mut Flow<C> {
        let flow = self.flows.get_mut(&key).expect("a ready flow");
        self.ready.remove(&(flow.vt, flow.activation, key));
        self.now = self.now.max(flow.vt);
        flow.vt = flow.vt.saturating_add(charged);
        flow.queued -= 1;
        flow.running += 1;
        if flow.queued > 0 {
            self.ready.insert((flow.vt, flow.activation, key));
        }
        flow
    }

    /// Ends a request of `key` that was charged `charged` and cost `cost`.
    fn settle(&mut self, key: K, charged: u64, cost: u64) -> &mut Flow<C> {
        let flow = self.flows.get_mut(&key).expect("a running flow");
        let queued = flow.queued > 0;
        if queued {
            self.ready.remove(&(flow.vt, flow.activation, key));
        }
        flow.vt = flow.vt.saturating_sub(charged).saturating_add(cost);
        flow.running -= 1;
        if queued {
            self.ready.insert((flow.vt, flow.activation, key));
        }
        flow
    }

    /// Takes a queued request of `key` out without running it.
    fn leave(&mut self, key: K) -> &mut Flow<C> {
        let flow = self.flows.get_mut(&key).expect("a ready flow");
        flow.queued -= 1;
        if flow.queued == 0 {
            self.ready.remove(&(flow.vt, flow.activation, key));
        }
        flow
    }

    /// Drops `key` once it is idle and holds neither debt nor credit worth
    /// keeping.
    fn forget(&mut self, key: K) {
        let floor = self.now.saturating_sub(self.lag);
        if self
            .flows
            .get(&key)
            .is_some_and(|flow| flow.queued == 0 && flow.running == 0 && flow.vt <= floor)
        {
            self.flows.remove(&key);
        }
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
        let mut running: Vec<(Instant, Ticket)> = Vec::new();
        let mut started = Vec::new();
        loop {
            match scheduler.next(now) {
                Next::Run { ticket, item, .. } => {
                    running.push((now + cost(item.0), ticket));
                    started.push(item);
                }
                Next::Late(item) => panic!("{item:?} ran late"),
                Next::Wait { .. } => {
                    running.sort();
                    let Some((at, ticket)) = (!running.is_empty()).then(|| running.remove(0))
                    else {
                        return started;
                    };
                    now = at;
                    let topic = scheduler.running[&ticket].topic;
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
        let estimate =
            |scheduler: &Scheduler<_>| scheduler.topics.flows[&A].child.flows[&X].estimate;
        let before = estimate(&scheduler);
        let vt = scheduler.topics.flows[&A].vt;
        scheduler.skipped(ticket);
        assert_eq!(estimate(&scheduler), before);
        assert!(scheduler.topics.flows[&A].vt < vt);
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
