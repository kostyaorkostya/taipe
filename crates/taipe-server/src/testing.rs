//! What the tests of several modules share.

use std::sync::Mutex;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::Duration;

use taipe_core::Beat;
use taipe_core::clock::{Clock, Instant};
use taipe_roles::heartbeat::ProcessHeartbeat;
use taipe_wire::{Random, RandomError};

/// What a [`Relay`] heartbeat was told.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Told {
    Beat,
    Serving,
}

/// A heartbeat that sends what it is told to the receiver it was made with.
pub(crate) struct Relay(Mutex<Sender<Told>>);

/// How long a test waits for what a heartbeat is told before it fails: a
/// bound on a wait for broken code, never a measure of working code.
const BOUND: Duration = Duration::from_secs(30);

impl Relay {
    pub(crate) fn new() -> (Self, Receiver<Told>) {
        let (told, telling) = channel();
        (Self(Mutex::new(told)), telling)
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

/// A clock that stands still.
pub(crate) struct Still;

impl Clock for Still {
    fn now(&self) -> Instant {
        Instant::from_nanos(1 << 40)
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A source of random bytes that gives sevens.
pub(crate) struct Sevens;

impl Random for Sevens {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        bytes.fill(7);
        Ok(())
    }
}

/// Returns the next `count` things told through `telling`.
pub(crate) fn take(telling: &Receiver<Told>, count: usize) -> Vec<Told> {
    (0..count)
        .map(|_| match telling.recv_timeout(BOUND) {
            Ok(told) => told,
            Err(RecvTimeoutError::Timeout) => panic!("the heartbeat was told nothing more"),
            Err(RecvTimeoutError::Disconnected) => panic!("the heartbeat is gone"),
        })
        .collect()
}
