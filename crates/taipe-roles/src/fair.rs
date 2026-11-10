use std::collections::{BTreeSet, HashMap, VecDeque};
use std::hash::Hash;
use std::time::Duration;

use taipe_core::log::{IdentityId, TopicId};

#[must_use]
pub fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Names a request from when it is queued until it is done.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Ticket(u64);

pub struct Tiers<T, S = ()> {
    topics: Fair<TopicId, Fair<IdentityId, Queue<T, S>>>,
    places: HashMap<Ticket, Place>,
    running: usize,
    next_ticket: u64,
}

struct Queue<T, S> {
    requests: VecDeque<(Ticket, T)>,
    state: S,
}

#[derive(Clone, Copy)]
struct Place {
    topic: TopicId,
    identity: IdentityId,
    charged: Option<u64>,
}

impl<T, S: Default> Tiers<T, S> {
    #[must_use]
    pub fn new(lag: u64) -> Self {
        Self {
            topics: Fair::new(lag),
            places: HashMap::new(),
            running: 0,
            next_ticket: 0,
        }
    }

    #[must_use]
    pub fn queued(&self, topic: TopicId, identity: IdentityId) -> (usize, usize) {
        let flow = self.topics.flows.get(&topic);
        let identity = flow
            .and_then(|flow| flow.child.flows.get(&identity))
            .map_or(0, |flow| flow.queued);
        (flow.map_or(0, |flow| flow.queued), identity)
    }

    #[must_use]
    pub fn running(&self) -> usize {
        self.running
    }

    pub fn push(&mut self, topic: TopicId, identity: IdentityId, item: T) -> Ticket {
        let ticket = Ticket(self.next_ticket);
        self.next_ticket += 1;
        let lag = self.topics.lag;
        let identities = &mut self.topics.enter(topic, || Fair::new(lag)).child;
        identities
            .enter(identity, || Queue {
                requests: VecDeque::new(),
                state: S::default(),
            })
            .child
            .requests
            .push_back((ticket, item));
        self.places.insert(
            ticket,
            Place {
                topic,
                identity,
                charged: None,
            },
        );
        ticket
    }

    pub fn pop(&mut self, charge: impl FnOnce(&S, &T) -> u64) -> Option<(Ticket, T)> {
        let topic = self.topics.first()?;
        let identities = &self.topics.flows[&topic].child;
        let identity = identities
            .first()
            .expect("a busy topic has a busy identity");
        let queue = &identities.flows[&identity].child;
        let (_, item) = queue
            .requests
            .front()
            .expect("a busy identity has a request");
        let charged = charge(&queue.state, item);
        let identities = &mut self.topics.start(topic, charged).child;
        let (ticket, item) = identities
            .start(identity, charged)
            .child
            .requests
            .pop_front()
            .expect("a busy identity has a request");
        if let Some(place) = self.places.get_mut(&ticket) {
            place.charged = Some(charged);
        }
        self.running += 1;
        Some((ticket, item))
    }

    /// Settles `ticket`, if it is running, with what `cost` says it cost
    /// given what it was charged and its identity's state, which `cost` may
    /// change.
    pub fn finish(&mut self, ticket: Ticket, cost: impl FnOnce(u64, &mut S) -> u64) {
        let Some(&Place {
            topic,
            identity,
            charged: Some(charged),
        }) = self.places.get(&ticket)
        else {
            return;
        };
        self.places.remove(&ticket);
        self.running -= 1;
        let identities = &mut self
            .topics
            .flows
            .get_mut(&topic)
            .expect("a running topic")
            .child;
        let queue = &mut identities
            .flows
            .get_mut(&identity)
            .expect("a running identity")
            .child;
        let cost = cost(charged, &mut queue.state);
        identities.settle(identity, charged, cost);
        self.topics.settle(topic, charged, cost);
    }

    /// Takes `ticket` out without running it, if it is queued.
    pub fn remove(&mut self, ticket: Ticket) -> Option<T> {
        let &Place {
            topic,
            identity,
            charged: None,
        } = self.places.get(&ticket)?
        else {
            return None;
        };
        let identities = &mut self.topics.flows.get_mut(&topic)?.child;
        let requests = &mut identities.flows.get_mut(&identity)?.child.requests;
        let at = requests.iter().position(|&(queued, _)| queued == ticket)?;
        let (_, item) = requests.remove(at)?;
        identities.leave(identity);
        self.topics.leave(topic);
        self.places.remove(&ticket);
        Some(item)
    }

    #[cfg(test)]
    pub fn virtual_time(&self, topic: TopicId) -> Option<u64> {
        self.topics.flows.get(&topic).map(|flow| flow.vt)
    }

    #[cfg(test)]
    pub fn state(&self, topic: TopicId, identity: IdentityId) -> Option<&S> {
        let identities = &self.topics.flows.get(&topic)?.child;
        Some(&identities.flows.get(&identity)?.child.state)
    }
}

/// Start-time fair queuing between the flows of one level.
pub struct Fair<K, C> {
    flows: HashMap<K, Flow<C>>,
    /// The flows with requests queued, by virtual time, then by when each
    /// became busy.
    ready: BTreeSet<(u64, u64, K)>,
    /// The idle flows still ahead of the lag behind the latest start, whose
    /// debt is kept until it falls behind.
    idle: BTreeSet<(u64, K)>,
    /// The virtual time of the latest start.
    now: u64,
    lag: u64,
    activations: u64,
}

pub struct Flow<C> {
    vt: u64,
    activation: u64,
    queued: usize,
    running: usize,
    child: C,
}

impl<C> Flow<C> {
    fn is_idle(&self) -> bool {
        self.queued == 0 && self.running == 0
    }
}

impl<K: Copy + Eq + Hash + Ord, C> Fair<K, C> {
    #[must_use]
    pub fn new(lag: u64) -> Self {
        Self {
            flows: HashMap::new(),
            ready: BTreeSet::new(),
            idle: BTreeSet::new(),
            now: 0,
            lag,
            activations: 0,
        }
    }

    #[must_use]
    pub fn first(&self) -> Option<K> {
        self.ready.first().map(|&(_, _, key)| key)
    }

    #[must_use]
    pub fn ready(&self) -> usize {
        self.ready.len()
    }

    #[must_use]
    pub fn is_queued(&self, key: K) -> bool {
        self.flows.get(&key).is_some_and(|flow| flow.queued > 0)
    }

    /// Counts a request queued for `key`. A flow that was idle starts no
    /// earlier than the lag behind the latest start, so it runs next without
    /// having banked the time it was idle; one that ran over its share keeps
    /// that debt.
    pub fn enter(&mut self, key: K, child: impl FnOnce() -> C) -> &mut Flow<C> {
        let floor = self.floor();
        let flow = self.flows.entry(key).or_insert_with(|| Flow {
            vt: floor,
            activation: 0,
            queued: 0,
            running: 0,
            child: child(),
        });
        if flow.queued == 0 {
            if flow.running == 0 {
                self.idle.remove(&(flow.vt, key));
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
    pub fn start(&mut self, key: K, charged: u64) -> &mut Flow<C> {
        let flow = self.flows.get_mut(&key).expect("a ready flow");
        self.ready.remove(&(flow.vt, flow.activation, key));
        self.now = self.now.max(flow.vt);
        flow.vt = flow.vt.saturating_add(charged);
        flow.queued -= 1;
        flow.running += 1;
        if flow.queued > 0 {
            self.ready.insert((flow.vt, flow.activation, key));
        }
        let floor = self.floor();
        while let Some(&(vt, idle)) = self.idle.first()
            && vt <= floor
        {
            self.idle.pop_first();
            self.flows.remove(&idle);
        }
        self.flows.get_mut(&key).expect("a started flow")
    }

    /// Ends a request of `key` that was charged `charged` and cost `cost`.
    pub fn settle(&mut self, key: K, charged: u64, cost: u64) {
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
        if flow.is_idle() {
            self.rest(key);
        }
    }

    /// Takes a queued request of `key` out without running it.
    pub fn leave(&mut self, key: K) {
        let flow = self.flows.get_mut(&key).expect("a ready flow");
        flow.queued -= 1;
        if flow.queued == 0 {
            self.ready.remove(&(flow.vt, flow.activation, key));
        }
        if flow.is_idle() {
            self.rest(key);
        }
    }

    fn rest(&mut self, key: K) {
        let vt = self.flows[&key].vt;
        if vt <= self.floor() {
            self.flows.remove(&key);
        } else {
            self.idle.insert((vt, key));
        }
    }

    fn floor(&self) -> u64 {
        self.now.saturating_sub(self.lag)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAG: u64 = 10;

    fn run(fair: &mut Fair<char, ()>, key: char, cost: u64) {
        fair.enter(key, || ());
        fair.start(key, cost);
        fair.settle(key, cost, cost);
    }

    #[test]
    fn a_flow_back_from_idle_starts_no_more_than_the_lag_behind() {
        let mut fair = Fair::new(LAG);
        for _ in 0..100 {
            run(&mut fair, 'a', 1);
        }
        fair.enter('a', || ());
        fair.enter('b', || ());
        let mut ahead = 0;
        while fair.first() == Some('b') {
            fair.start('b', 1);
            fair.settle('b', 1, 1);
            fair.enter('b', || ());
            ahead += 1;
        }
        assert!((LAG..=LAG + 1).contains(&ahead), "{ahead}");
    }

    #[test]
    fn an_idle_flow_keeps_its_debt_until_the_others_pass_it() {
        let mut fair = Fair::new(LAG);
        run(&mut fair, 'a', 100);
        run(&mut fair, 'b', 1);
        assert!(fair.flows.contains_key(&'a'), "a's debt is kept");
        while fair.now <= 100 + LAG {
            run(&mut fair, 'b', 1);
        }
        assert!(!fair.flows.contains_key(&'a'));
        assert!(fair.idle.iter().all(|&(_, key)| key != 'a'));
    }

    #[test]
    fn a_flow_that_returns_in_debt_waits_its_turn() {
        let mut fair = Fair::new(LAG);
        run(&mut fair, 'a', 100);
        fair.enter('a', || ());
        fair.enter('b', || ());
        assert_eq!(fair.first(), Some('b'));
    }
}
