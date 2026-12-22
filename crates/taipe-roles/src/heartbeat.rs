//! How a process's loops beat its heartbeat and say that it serves.

use std::future::{Future, pending};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use taipe_core::Beat;
use taipe_core::clock::{Clock, Instant};
use taipe_ipc::Error;
use taipe_ipc::Tick;

/// A process's heartbeat: each beat says its work goes on, and
/// [`serving`](Self::serving) that it can do its job.
pub trait ProcessHeartbeat: Beat + Sync {
    fn serving(&self);
}

impl ProcessHeartbeat for () {
    fn serving(&self) {}
}

/// The ticks of a loop that waits for work: a beat at each tick, and a tick
/// due `every` after the last, so that the loop beats while it waits.
pub struct Beating<'a> {
    heartbeat: &'a dyn ProcessHeartbeat,
    every: Duration,
    last: Option<Instant>,
    /// Whether the first tick says the process serves.
    serves: bool,
}

impl<'a> Beating<'a> {
    /// Returns the ticks of a loop that says itself when it serves.
    pub fn new(heartbeat: &'a dyn ProcessHeartbeat, every: Duration) -> Self {
        Self {
            heartbeat,
            every,
            last: None,
            serves: false,
        }
    }

    /// Returns the ticks of a loop that serves once it ticks.
    pub fn serving(heartbeat: &'a dyn ProcessHeartbeat, every: Duration) -> Self {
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
    heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync>,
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
    pub fn of(heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync>, count: usize) -> Vec<Lane> {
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

impl ProcessHeartbeat for Lane {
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

/// Beats `heartbeat` at least `every` on the thread of the runtime it runs
/// on, for ever, and says the process serves at its first beat. Each turn
/// lets every other task ready to run go first, so that a beat shows that no
/// task holds the thread, whatever the period.
pub async fn beat_on(heartbeat: Rc<dyn ProcessHeartbeat>, every: Duration, clock: Rc<dyn Clock>) {
    let mut beating = Beating::serving(&*heartbeat, every);
    loop {
        let wait = beating.due(clock.now());
        Yielded(false).await;
        match wait {
            None => pending::<()>().await,
            Some(wait) => compio::time::sleep(wait).await,
        }
    }
}

/// Ready at its second poll: woken at once at its first, it goes to the back
/// of the runtime's tasks ready to run.
struct Yielded(bool);

impl Future for Yielded {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        context.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};

    use taipe_core::Beat;
    use taipe_core::clock::{Clock, Instant};

    use super::ProcessHeartbeat;

    /// A clock that stands still.
    pub(crate) struct Still;

    impl Clock for Still {
        fn now(&self) -> Instant {
            Instant::from_nanos(1_000_000_000)
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    /// What a [`Relay`] heartbeat was told.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Told {
        Beat,
        Serving,
    }

    /// A heartbeat that sends what it is told to its receiver.
    pub(crate) struct Relay(Mutex<Sender<Told>>);

    impl Relay {
        pub(crate) fn new() -> (Self, Receiver<Told>) {
            let (told, receiver) = channel();
            (Self(Mutex::new(told)), receiver)
        }

        fn tell(&self, told: Told) {
            let _ = self.0.lock().unwrap().send(told);
        }
    }

    impl Beat for Relay {
        fn beat(&self) {
            self.tell(Told::Beat);
        }
    }

    impl ProcessHeartbeat for Relay {
        fn serving(&self) {
            self.tell(Told::Serving);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{Relay, Still, Told};
    use super::*;

    const AT: Instant = Instant::from_nanos(1_000_000_000);
    const EVERY: Duration = Duration::from_secs(150);

    #[test]
    fn a_loop_ticks_at_once_then_every_period_after_its_last_tick() {
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, _told) = Relay::new();
        let mut beating = Beating::new(&heartbeat, Duration::MAX);
        beating.tick(AT).unwrap();
        assert_eq!(beating.next_tick(AT), None);
    }

    #[test]
    fn a_loop_that_serves_once_it_ticks_says_so_at_its_first_tick_alone() {
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, told) = Relay::new();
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
        let (heartbeat, told) = Relay::new();
        let mut beating = Beating::serving(&heartbeat, EVERY);
        assert_eq!(beating.due(AT), Some(EVERY));
        assert_eq!(beating.due(AT + EVERY / 2), Some(EVERY / 2));
        assert_eq!(beating.due(AT + EVERY), Some(EVERY));
        assert_eq!(
            told.try_iter().collect::<Vec<_>>(),
            [Told::Beat, Told::Serving, Told::Beat]
        );
    }

    /// Lets every other task ready to run go first, until `heartbeat` has
    /// been told `count` things or 1000 turns went by, and returns them.
    async fn told_within(telling: &std::sync::mpsc::Receiver<Told>, count: usize) -> Vec<Told> {
        let mut told = Vec::new();
        for _ in 0..1000 {
            told.extend(telling.try_iter());
            if told.len() >= count {
                break;
            }
            Yielded(false).await;
        }
        told
    }

    /// A heartbeat that fails the task that beats it past a number of beats,
    /// so that a task that never lets the others run ends.
    struct Bounded {
        heartbeat: Relay,
        left: std::sync::atomic::AtomicU32,
    }

    impl Beat for Bounded {
        fn beat(&self) {
            let left = self.left.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            assert_ne!(left, 0, "the beat task never let the others run");
            self.heartbeat.beat();
        }
    }

    impl ProcessHeartbeat for Bounded {
        fn serving(&self) {
            self.heartbeat.serving();
        }
    }

    #[test]
    fn a_beat_task_beats_while_its_thread_turns_and_not_while_a_task_holds_it() {
        let (heartbeat, telling) = Relay::new();
        let bounded = Bounded {
            heartbeat,
            left: std::sync::atomic::AtomicU32::new(10_000),
        };
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let beat =
                compio::runtime::spawn(beat_on(Rc::new(bounded), Duration::ZERO, Rc::new(Still)));
            let told = told_within(&telling, 3).await;
            assert_eq!(told[..3], [Told::Beat, Told::Serving, Told::Beat]);
            let _ = telling.try_iter().count();
            let mut held = 0_u64;
            for turn in 0..100_000 {
                held = std::hint::black_box(held + turn);
            }
            assert_eq!(
                telling.try_iter().count(),
                0,
                "beats while a task held the thread"
            );
            assert_eq!(told_within(&telling, 1).await.first(), Some(&Told::Beat));
            drop(beat);
        });
    }

    /// A clock that stands still and counts how often it is read.
    struct Counted(std::cell::Cell<u32>);

    impl Clock for Counted {
        fn now(&self) -> Instant {
            self.0.set(self.0.get() + 1);
            Still.now()
        }

        fn wall(&self) -> jiff::Timestamp {
            Still.wall()
        }
    }

    #[test]
    fn a_beat_task_whose_next_beat_is_not_due_waits_instead_of_turning() {
        let clock = Rc::new(Counted(std::cell::Cell::new(0)));
        compio::runtime::Runtime::new().unwrap().block_on(async {
            let beat = compio::runtime::spawn(beat_on(
                Rc::new(()),
                Duration::from_secs(3600),
                Rc::clone(&clock) as Rc<dyn Clock>,
            ));
            for _ in 0..100 {
                Yielded(false).await;
            }
            assert_eq!(
                clock.0.get(),
                1,
                "the beat task turned while no beat was due"
            );
            drop(beat);
        });
    }
}
