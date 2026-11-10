//! Start-time fair queuing, as the fronts and the indexer share their
//! workers: each flow has a virtual time, what it has used of the worker
//! since it last became busy, and the flow with the least goes next. What a
//! unit of cost is, worker time or bytes, is the user's.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::hash::Hash;
use std::time::Duration;

use taipe_core::log::{IdentityId, TopicId};

/// Returns `duration` in nanoseconds, the unit of cost where cost is time.
#[must_use]
pub fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Names a request from when it is queued until it is done.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Ticket(u64);

/// Requests queued by topic, then by identity within a topic, each
/// identity's in the order queued. The next request is the oldest of the
/// identity that has used the least within the topic that has used the
/// least. A request is charged when it starts, so that one flow cannot take
/// every free lane before its first charge lands, and settled with what it
/// cost once it is done. `S` is what a user keeps per identity, such as an
/// estimate of its requests' cost, and goes when the identity is forgotten.
pub struct Tiers<T, S = ()> {
    topics: Fair<TopicId, Fair<IdentityId, Queue<T, S>>>,
    running: HashMap<Ticket, Running>,
    next_ticket: u64,
}

struct Queue<T, S> {
    requests: VecDeque<(Ticket, T)>,
    state: S,
}

struct Running {
    topic: TopicId,
    identity: IdentityId,
    charged: u64,
}

impl<T, S: Default> Tiers<T, S> {
    /// Returns tiers in which a topic or identity that becomes busy again
    /// starts no more than `lag` behind the others.
    #[must_use]
    pub fn new(lag: u64) -> Self {
        Self {
            topics: Fair::new(lag),
            running: HashMap::new(),
            next_ticket: 0,
        }
    }

    /// Returns how many requests `topic` has queued, and `identity` within
    /// it.
    #[must_use]
    pub fn queued(&self, topic: TopicId, identity: IdentityId) -> (usize, usize) {
        let flow = self.topics.flows.get(&topic);
        let identity = flow
            .and_then(|flow| flow.child.flows.get(&identity))
            .map_or(0, |flow| flow.queued);
        (flow.map_or(0, |flow| flow.queued), identity)
    }

    /// Queues `item` from `identity` of `topic`.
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
        ticket
    }

    /// Starts the request whose turn it is, charging it what `charge` says
    /// of its identity's state and of the request; `None` if none is queued.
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
        self.running.insert(
            ticket,
            Running {
                topic,
                identity,
                charged,
            },
        );
        Some((ticket, item))
    }

    /// Settles `ticket` with what `cost` says it cost, given what it was
    /// charged and its identity's state, which `cost` may change. Returns
    /// whether it was running.
    pub fn finish(&mut self, ticket: Ticket, cost: impl FnOnce(u64, &mut S) -> u64) -> bool {
        let Some(running) = self.running.remove(&ticket) else {
            return false;
        };
        let identities = &mut self
            .topics
            .flows
            .get_mut(&running.topic)
            .expect("a running topic")
            .child;
        let queue = &mut identities
            .flows
            .get_mut(&running.identity)
            .expect("a running identity")
            .child;
        let cost = cost(running.charged, &mut queue.state);
        let identities = &mut self
            .topics
            .settle(running.topic, running.charged, cost)
            .child;
        identities.settle(running.identity, running.charged, cost);
        identities.forget(running.identity);
        self.topics.forget(running.topic);
        true
    }

    /// Takes `ticket`, queued for `identity` of `topic`, out without running
    /// it.
    pub fn remove(&mut self, topic: TopicId, identity: IdentityId, ticket: Ticket) -> Option<T> {
        let at = self
            .topics
            .flows
            .get(&topic)?
            .child
            .flows
            .get(&identity)?
            .child
            .requests
            .iter()
            .position(|&(queued, _)| queued == ticket)?;
        let identities = &mut self.topics.leave(topic).child;
        let (_, item) = identities
            .leave(identity)
            .child
            .requests
            .remove(at)
            .expect("found");
        identities.forget(identity);
        self.topics.forget(topic);
        Some(item)
    }

    /// Returns the virtual time of `topic`, while it is kept.
    #[cfg(test)]
    pub fn virtual_time(&self, topic: TopicId) -> Option<u64> {
        self.topics.flows.get(&topic).map(|flow| flow.vt)
    }

    /// Returns what is kept for `identity` of `topic`, while it is kept.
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

impl<K: Copy + Eq + Hash + Ord, C> Fair<K, C> {
    /// Returns flows of which one that becomes busy again starts no more
    /// than `lag` behind the others.
    #[must_use]
    pub fn new(lag: u64) -> Self {
        Self {
            flows: HashMap::new(),
            ready: BTreeSet::new(),
            now: 0,
            lag,
            activations: 0,
        }
    }

    /// Returns the flow whose turn it is, if any has a request queued.
    #[must_use]
    pub fn first(&self) -> Option<K> {
        self.ready.first().map(|&(_, _, key)| key)
    }

    /// Counts a request queued for `key`. A flow that was idle starts no
    /// earlier than the lag behind the latest start, so it runs next without
    /// having banked the time it was idle; one that ran over its share keeps
    /// that debt.
    pub fn enter(&mut self, key: K, child: impl FnOnce() -> C) -> &mut Flow<C> {
        let floor = self.now.saturating_sub(self.lag);
        let flow = self.flows.entry(key).or_insert_with(|| Flow {
            vt: floor,
            activation: 0,
            queued: 0,
            running: 0,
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
        flow
    }

    /// Ends a request of `key` that was charged `charged` and cost `cost`.
    pub fn settle(&mut self, key: K, charged: u64, cost: u64) -> &mut Flow<C> {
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
    pub fn leave(&mut self, key: K) -> &mut Flow<C> {
        let flow = self.flows.get_mut(&key).expect("a ready flow");
        flow.queued -= 1;
        if flow.queued == 0 {
            self.ready.remove(&(flow.vt, flow.activation, key));
        }
        flow
    }

    /// Drops `key` once it is idle and holds neither debt nor credit worth
    /// keeping.
    pub fn forget(&mut self, key: K) {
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
