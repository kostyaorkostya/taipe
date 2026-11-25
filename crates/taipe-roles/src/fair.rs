use std::collections::{BTreeSet, HashMap, VecDeque};
use std::hash::Hash;
use std::time::Duration;

use taipe_core::log::{IdentityId, TopicId};

#[must_use]
pub fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Names a request from when it is queued until it is done.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Turn(u64);

impl Turn {
    /// Returns this turn, and makes `self` the one after it.
    pub fn advance(&mut self) -> Self {
        let turn = *self;
        self.0 += 1;
        turn
    }
}

/// Requests by topic, then by `I`, such as an identity, then by `Q`, such as
/// a stream: requests of one `Q` run in the order queued, and those of
/// different `Q`s under one `I` may pass each other.
pub struct Tiers<T, S = (), Q = (), I = IdentityId> {
    topics: Fair<TopicId, Fair<I, Queues<T, S, Q>>>,
    places: HashMap<Turn, Place<Q, I>>,
    running: usize,
    next_turn: Turn,
}

struct Queues<T, S, Q> {
    queues: Fair<Q, VecDeque<(Turn, T)>>,
    state: S,
}

#[derive(Clone, Copy)]
struct Place<Q, I> {
    topic: TopicId,
    identity: I,
    key: Q,
    charged: Option<u64>,
}

impl<T, S: Default> Tiers<T, S> {
    pub fn push(&mut self, topic: TopicId, identity: IdentityId, item: T) -> Turn {
        self.push_keyed(topic, identity, (), item)
    }
}

impl<T, S: Default, Q: Copy + Eq + Hash + Ord, I: Copy + Eq + Hash + Ord> Tiers<T, S, Q, I> {
    #[must_use]
    pub fn new(lag: u64) -> Self {
        Self {
            topics: Fair::new(lag),
            places: HashMap::new(),
            running: 0,
            next_turn: Turn::default(),
        }
    }

    #[must_use]
    pub fn queued(&self, topic: TopicId, identity: I) -> (usize, usize) {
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

    pub fn push_keyed(&mut self, topic: TopicId, identity: I, key: Q, item: T) -> Turn {
        let turn = self.next_turn.advance();
        let lag = self.topics.lag;
        let identities = self.topics.enter(topic, || Fair::new(lag));
        identities
            .enter(identity, || Queues {
                queues: Fair::new(lag),
                state: S::default(),
            })
            .queues
            .enter(key, VecDeque::new)
            .push_back((turn, item));
        self.places.insert(
            turn,
            Place {
                topic,
                identity,
                key,
                charged: None,
            },
        );
        turn
    }

    pub fn pop(&mut self, charge: impl FnOnce(&S, &T) -> u64) -> Option<(Turn, T)> {
        let topic = self.topics.first()?;
        let identities = &self.topics.flows[&topic].child;
        let identity = identities
            .first()
            .expect("a busy topic has a busy identity");
        let queues = &identities.flows[&identity].child;
        let key = queues
            .queues
            .first()
            .expect("a busy identity has a busy key");
        let (_, item) = queues.queues.flows[&key]
            .child
            .front()
            .expect("a busy key has a request");
        let charged = charge(&queues.state, item);
        let identities = self.topics.start(topic, charged);
        let (turn, item) = identities
            .start(identity, charged)
            .queues
            .start(key, charged)
            .pop_front()
            .expect("a busy key has a request");
        if let Some(place) = self.places.get_mut(&turn) {
            place.charged = Some(charged);
        }
        self.running += 1;
        Some((turn, item))
    }

    /// Settles `turn`, if it is running, with what `cost` says it cost
    /// given what it was charged and its identity's state, which `cost` may
    /// change.
    pub fn finish(&mut self, turn: Turn, cost: impl FnOnce(u64, &mut S) -> u64) {
        let Some(&Place {
            topic,
            identity,
            key,
            charged: Some(charged),
        }) = self.places.get(&turn)
        else {
            return;
        };
        self.places.remove(&turn);
        self.running -= 1;
        let identities = &mut self
            .topics
            .flows
            .get_mut(&topic)
            .expect("a running topic")
            .child;
        let queues = &mut identities
            .flows
            .get_mut(&identity)
            .expect("a running identity")
            .child;
        let cost = cost(charged, &mut queues.state);
        queues.queues.settle(key, charged, cost);
        identities.settle(identity, charged, cost);
        self.topics.settle(topic, charged, cost);
    }

    pub fn remove(&mut self, turn: Turn) -> Option<T> {
        let &Place {
            topic,
            identity,
            key,
            charged: None,
        } = self.places.get(&turn)?
        else {
            return None;
        };
        let identities = &mut self.topics.flows.get_mut(&topic)?.child;
        let queues = &mut identities.flows.get_mut(&identity)?.child.queues;
        let requests = &mut queues.flows.get_mut(&key)?.child;
        let at = requests.iter().position(|&(queued, _)| queued == turn)?;
        let (_, item) = requests.remove(at)?;
        queues.leave(key);
        identities.leave(identity);
        self.topics.leave(topic);
        self.places.remove(&turn);
        Some(item)
    }

    #[cfg(test)]
    pub fn virtual_time(&self, topic: TopicId) -> Option<u64> {
        self.topics.flows.get(&topic).map(|flow| flow.vt)
    }

    #[cfg(test)]
    pub fn state(&self, topic: TopicId, identity: I) -> Option<&S> {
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
    /// The highest virtual time of a flow evicted.
    watermark: u64,
}

struct Flow<C> {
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
            watermark: 0,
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
    pub fn child(&self, key: K) -> Option<&C> {
        self.flows.get(&key).map(|flow| &flow.child)
    }

    pub fn child_mut(&mut self, key: K) -> Option<&mut C> {
        self.flows.get_mut(&key).map(|flow| &mut flow.child)
    }

    pub fn children(&self) -> impl Iterator<Item = (K, &C)> {
        self.flows.iter().map(|(&key, flow)| (key, &flow.child))
    }

    #[must_use]
    pub fn is_queued(&self, key: K) -> bool {
        self.flows.get(&key).is_some_and(|flow| flow.queued > 0)
    }

    /// Counts a request queued for `key`. A flow that was idle starts no
    /// earlier than the lag behind the latest start, so it runs next without
    /// having banked the time it was idle; one that ran over its share keeps
    /// that debt, and a new one starts no earlier than any flow evicted.
    pub fn enter(&mut self, key: K, child: impl FnOnce() -> C) -> &mut C {
        let floor = self.floor();
        let flow = self.flows.entry(key).or_insert_with(|| Flow {
            vt: floor.max(self.watermark),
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
        &mut flow.child
    }

    /// Starts a request of `key`, charging it `charged`.
    pub fn start(&mut self, key: K, charged: u64) -> &mut C {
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
            self.drop_flow(idle);
        }
        &mut self.flows.get_mut(&key).expect("a started flow").child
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

    /// Returns how many idle flows keep their debt.
    #[must_use]
    pub fn idle(&self) -> usize {
        self.idle.len()
    }

    /// Drops the idle flow that keeps the least debt, debt and all, with
    /// what it holds. Since a new flow starts no earlier than any flow
    /// evicted, the flow gains nothing when it comes back.
    pub fn evict(&mut self) {
        let (vt, key) = self.idle.pop_first().expect("an idle flow keeps its debt");
        self.drop_flow(key);
        self.watermark = self.watermark.max(vt);
    }

    fn rest(&mut self, key: K) {
        let vt = self.flows[&key].vt;
        if vt <= self.floor() {
            self.drop_flow(key);
        } else {
            self.idle.insert((vt, key));
        }
    }

    /// Drops the flow of `key`, and gives back the room of the flows dropped
    /// once it is under a quarter full, so that a fair holds memory in
    /// proportion to the flows it keeps, whatever it held before.
    fn drop_flow(&mut self, key: K) {
        self.flows.remove(&key);
        if self.flows.capacity() / 4 > self.flows.len() {
            self.flows.shrink_to_fit();
        }
    }

    fn floor(&self) -> u64 {
        self.now.saturating_sub(self.lag)
    }

    #[cfg(test)]
    pub fn now(&self) -> u64 {
        self.now
    }

    #[cfg(test)]
    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.flows.capacity()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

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

    /// Returns a fair whose floor has risen to 19, with `z` idle at 30, `a`
    /// at 24 and `b` at 27.
    fn idle_three() -> Fair<char, ()> {
        let mut fair = Fair::new(LAG);
        for _ in 0..30 {
            run(&mut fair, 'z', 1);
        }
        run(&mut fair, 'a', 5);
        run(&mut fair, 'b', 8);
        assert_eq!(fair.floor(), 19);
        fair
    }

    #[test]
    fn the_idle_flow_with_the_least_debt_is_evicted_and_a_new_flow_starts_no_earlier() {
        let mut fair = idle_three();
        assert_eq!(fair.idle(), 3);
        fair.evict();
        assert!(fair.child('a').is_none());
        assert_eq!(fair.idle(), 2);
        fair.enter('a', || ());
        fair.enter('c', || ());
        assert_eq!(fair.flows[&'a'].vt, 24);
        assert_eq!(fair.flows[&'c'].vt, 24);
        fair.evict();
        assert!(fair.child('b').is_none());
        fair.enter('b', || ());
        assert_eq!(fair.flows[&'b'].vt, 27);
        assert_eq!(fair.flows[&'z'].vt, 30);
        let order: Vec<_> = (0..3)
            .map(|_| {
                let first = fair.first().unwrap();
                fair.start(first, 10);
                first
            })
            .collect();
        assert_eq!(order, ['a', 'c', 'b']);
    }

    #[test]
    fn a_new_flow_starts_at_the_lag_behind_once_the_latest_start_passes_the_evicted_debts() {
        let mut fair = idle_three();
        fair.evict();
        fair.evict();
        for _ in 0..20 {
            run(&mut fair, 'y', 1);
        }
        assert!(fair.floor() > 27);
        fair.enter('n', || ());
        assert_eq!(fair.flows[&'n'].vt, fair.floor());
    }

    #[test]
    fn evicting_the_last_idle_flow_leaves_the_busy_ones() {
        let mut fair = idle_three();
        fair.enter('q', || ());
        fair.evict();
        fair.evict();
        fair.evict();
        assert_eq!(fair.idle(), 0);
        assert_eq!(fair.first(), Some('q'));
        assert!(fair.child('z').is_none());
    }

    /// `HashMap::capacity` counts the slots a removal leaves behind as taken
    /// until the map is rebuilt, so a removal that does not shrink the map
    /// lowers it by at most one.
    #[test]
    fn a_fair_gives_back_its_room_only_once_under_a_quarter_full() {
        let mut fair = Fair::new(LAG);
        for key in 0..1000_u32 {
            fair.enter(key, || ());
        }
        let mut shrunk = 0;
        for key in 0..1000 {
            let before = fair.flows.capacity();
            fair.leave(key);
            let (after, len) = (fair.flows.capacity(), fair.flows.len());
            if after + 1 < before {
                shrunk += 1;
                assert!(before / 4 > len, "{before} {after} {len}");
            } else {
                assert!(after / 4 <= len, "{before} {after} {len}");
            }
        }
        assert!(shrunk > 0);
        assert!(fair.flows.capacity() <= 3, "{}", fair.flows.capacity());
    }

    #[derive(Clone, Debug)]
    enum Step {
        Enter(char),
        Start(u64),
        Settle,
        Leave(char),
        Evict,
    }

    const KEYS: [char; 6] = ['a', 'b', 'c', 'd', 'e', 'f'];
    const MAX_CHARGE: u64 = 4;

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            proptest::sample::select(&KEYS[..]).prop_map(Step::Enter),
            (1..=MAX_CHARGE).prop_map(Step::Start),
            Just(Step::Settle),
            proptest::sample::select(&KEYS[..]).prop_map(Step::Leave),
            Just(Step::Evict),
        ]
    }

    proptest! {
        #[test]
        fn an_evicted_flow_never_comes_back_ahead_of_its_debt(
            steps in proptest::collection::vec(step(), 1..300),
        ) {
            let mut fair = Fair::new(1);
            let mut running = Vec::new();
            let mut evicted = HashMap::new();
            for step in steps {
                match step {
                    Step::Enter(key) => {
                        let new = !fair.flows.contains_key(&key);
                        fair.enter(key, || ());
                        if new && let Some(&vt) = evicted.get(&key) {
                            prop_assert!(fair.flows[&key].vt >= vt);
                        }
                    }
                    Step::Start(charge) => {
                        if let Some(key) = fair.first() {
                            fair.start(key, charge);
                            running.push((key, charge));
                        }
                    }
                    Step::Settle => {
                        if let Some((key, charge)) = running.pop() {
                            fair.settle(key, charge, charge);
                        }
                    }
                    Step::Leave(key) => {
                        if fair.is_queued(key) {
                            fair.leave(key);
                        }
                    }
                    Step::Evict => {
                        if let Some(&(vt, key)) = fair.idle.first() {
                            fair.evict();
                            prop_assert!(!fair.flows.contains_key(&key));
                            evicted.insert(key, vt);
                        }
                    }
                }
                prop_assert!(fair.watermark.saturating_sub(fair.floor()) <= fair.lag + MAX_CHARGE);
                prop_assert!(fair.flows.capacity() <= 4 * fair.flows.len() + 3);
            }
        }
    }
}
