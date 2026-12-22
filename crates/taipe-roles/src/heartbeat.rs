//! How a process's loops beat its heartbeat and say that it serves.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use taipe_core::Beat;
use taipe_core::clock::Instant;
use taipe_ipc::Error;
use taipe_ipc::Tick;

/// A process's heartbeat: each beat says its work goes on, and
/// [`serving`](Self::serving) that it can do its job.
pub trait Heartbeat: Beat + Sync {
    fn serving(&self);
}

impl Heartbeat for () {
    fn serving(&self) {}
}

/// The ticks of a loop that waits for work: a beat at each tick, and a tick
/// due `every` after the last, so that the loop beats while it waits.
pub struct Beating<'a> {
    heartbeat: &'a dyn Heartbeat,
    every: Duration,
    last: Option<Instant>,
    /// Whether the first tick says the process serves.
    serves: bool,
}

impl<'a> Beating<'a> {
    /// Returns the ticks of a loop that says itself when it serves.
    pub fn new(heartbeat: &'a dyn Heartbeat, every: Duration) -> Self {
        Self {
            heartbeat,
            every,
            last: None,
            serves: false,
        }
    }

    /// Returns the ticks of a loop that serves once it ticks.
    pub fn serving(heartbeat: &'a dyn Heartbeat, every: Duration) -> Self {
        Self {
            serves: true,
            ..Self::new(heartbeat, every)
        }
    }

    /// Says that the process serves.
    pub fn serve(&self) {
        self.heartbeat.serving();
    }

    /// Ticks if a tick is due at `now`, and returns how long the loop may
    /// wait before the next is due, as [`Tick::next_tick`] does.
    pub fn due(&mut self, now: Instant) -> Option<Duration> {
        if self.next_tick(now) == Some(Duration::ZERO) {
            self.ticked(now);
        }
        self.next_tick(now)
    }

    fn ticked(&mut self, now: Instant) {
        self.heartbeat.beat();
        if self.last.is_none() && self.serves {
            self.heartbeat.serving();
        }
        self.last = Some(now);
    }
}

/// A beat from within the loop's work, which puts off no tick.
impl Beat for Beating<'_> {
    fn beat(&self) {
        self.heartbeat.beat();
    }
}

impl Tick for Beating<'_> {
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        self.ticked(now);
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        match self.last {
            None => Some(Duration::ZERO),
            Some(last) => last
                .checked_add(self.every)
                .map(|due| due.saturating_duration_since(now)),
        }
    }
}

/// The loops of one process that beat one heartbeat together: a beat counts
/// once every loop has beaten since the last one counted, and the process
/// serves once every loop says it serves.
pub struct Lanes {
    heartbeat: Arc<dyn Heartbeat + Send + Sync>,
    round: Mutex<Round>,
}

/// Which loops beat since the last beat counted, and which serve.
struct Round {
    beaten: Vec<bool>,
    serving: Vec<bool>,
}

/// One loop of [`Lanes`], as a heartbeat of its own.
#[derive(Clone)]
pub struct Lane {
    lanes: Arc<Lanes>,
    at: usize,
}

impl Lanes {
    /// Returns `count` loops that beat `heartbeat` together.
    pub fn of(heartbeat: Arc<dyn Heartbeat + Send + Sync>, count: usize) -> Vec<Lane> {
        let lanes = Arc::new(Self {
            heartbeat,
            round: Mutex::new(Round {
                beaten: vec![false; count],
                serving: vec![false; count],
            }),
        });
        (0..count)
            .map(|at| Lane {
                lanes: Arc::clone(&lanes),
                at,
            })
            .collect()
    }

    fn round(&self) -> MutexGuard<'_, Round> {
        self.round.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Beat for Lane {
    fn beat(&self) {
        let mut round = self.lanes.round();
        round.beaten[self.at] = true;
        if round.beaten.iter().all(|&beaten| beaten) {
            round.beaten.fill(false);
            self.lanes.heartbeat.beat();
        }
    }
}

impl Heartbeat for Lane {
    fn serving(&self) {
        let mut round = self.lanes.round();
        if round.serving[self.at] {
            return;
        }
        round.serving[self.at] = true;
        if round.serving.iter().all(|&serving| serving) {
            self.lanes.heartbeat.serving();
        }
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};

    use taipe_core::Beat;

    use super::Heartbeat;

    /// What a [`Counted`] heartbeat was told.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Told {
        Beat,
        Serving,
    }

    /// A heartbeat that sends what it is told to its receiver.
    pub(crate) struct Counted(Mutex<Sender<Told>>);

    impl Counted {
        pub(crate) fn new() -> (Self, Receiver<Told>) {
            let (told, receiver) = channel();
            (Self(Mutex::new(told)), receiver)
        }

        fn tell(&self, told: Told) {
            let _ = self.0.lock().unwrap().send(told);
        }
    }

    impl Beat for Counted {
        fn beat(&self) {
            self.tell(Told::Beat);
        }
    }

    impl Heartbeat for Counted {
        fn serving(&self) {
            self.tell(Told::Serving);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{Counted, Told};
    use super::*;

    const AT: Instant = Instant::from_nanos(1_000_000_000);
    const EVERY: Duration = Duration::from_secs(150);

    #[test]
    fn a_loop_ticks_at_once_then_every_period_after_its_last_tick() {
        let (heartbeat, told) = Counted::new();
        let mut beating = Beating::new(&heartbeat, EVERY);
        assert_eq!(beating.next_tick(AT), Some(Duration::ZERO));
        beating.tick(AT).unwrap();
        assert_eq!(beating.next_tick(AT), Some(EVERY));
        assert_eq!(beating.next_tick(AT + EVERY / 3), Some(EVERY * 2 / 3));
        assert_eq!(beating.next_tick(AT + EVERY * 2), Some(Duration::ZERO));
        beating.tick(AT + EVERY / 2).unwrap();
        assert_eq!(beating.next_tick(AT + EVERY / 2), Some(EVERY));
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Beat]
        );
    }

    #[test]
    fn a_beat_between_ticks_puts_off_no_tick() {
        let (heartbeat, told) = Counted::new();
        let mut beating = Beating::new(&heartbeat, EVERY);
        beating.tick(AT).unwrap();
        beating.beat();
        assert_eq!(beating.next_tick(AT + EVERY / 2), Some(EVERY / 2));
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Beat]
        );
    }

    #[test]
    fn a_tick_due_past_the_last_time_there_is_never_comes() {
        let (heartbeat, _told) = Counted::new();
        let mut beating = Beating::new(&heartbeat, Duration::MAX);
        beating.tick(AT).unwrap();
        assert_eq!(beating.next_tick(AT), None);
    }

    #[test]
    fn a_loop_that_serves_once_it_ticks_says_so_at_its_first_tick_alone() {
        let (heartbeat, told) = Counted::new();
        let mut beating = Beating::serving(&heartbeat, EVERY);
        assert_eq!(told.try_iter().count(), 0);
        beating.tick(AT).unwrap();
        beating.tick(AT + EVERY).unwrap();
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Serving, Told::Beat]
        );
    }

    #[test]
    fn a_loop_that_says_itself_when_it_serves_does_not_at_a_tick() {
        let (heartbeat, told) = Counted::new();
        let mut beating = Beating::new(&heartbeat, EVERY);
        beating.tick(AT).unwrap();
        beating.serve();
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Serving]
        );
    }

    #[test]
    fn lanes_count_a_beat_once_every_lane_beat_since_the_last() {
        let (heartbeat, told) = Counted::new();
        let lanes = Lanes::of(Arc::new(heartbeat), 2);
        lanes[0].beat();
        lanes[0].beat();
        assert_eq!(told.try_iter().count(), 0);
        lanes[1].beat();
        assert_eq!(told.try_iter().collect::<Vec<_>>(), [Told::Beat]);
        lanes[1].beat();
        assert_eq!(told.try_iter().count(), 0);
        lanes[0].beat();
        assert_eq!(told.try_iter().collect::<Vec<_>>(), [Told::Beat]);
    }

    #[test]
    fn lanes_serve_once_every_lane_serves() {
        let (heartbeat, told) = Counted::new();
        let lanes = Lanes::of(Arc::new(heartbeat), 2);
        lanes[0].serving();
        lanes[0].serving();
        assert_eq!(told.try_iter().count(), 0);
        lanes[1].serving();
        lanes[1].serving();
        assert_eq!(told.try_iter().collect::<Vec<_>>(), [Told::Serving]);
    }

    #[test]
    fn a_loop_that_asks_what_is_due_ticks_only_once_a_tick_is_due() {
        let (heartbeat, told) = Counted::new();
        let mut beating = Beating::serving(&heartbeat, EVERY);
        assert_eq!(beating.due(AT), Some(EVERY));
        assert_eq!(beating.due(AT + EVERY / 2), Some(EVERY / 2));
        assert_eq!(beating.due(AT + EVERY), Some(EVERY));
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Serving, Told::Beat]
        );
    }
}
