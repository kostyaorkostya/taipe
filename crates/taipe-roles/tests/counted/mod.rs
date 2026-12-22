//! A heartbeat that tells a test what it was told, in order.

use std::sync::Mutex;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::Duration;

use taipe_core::Beat;
use taipe_roles::heartbeat::ProcessHeartbeat;

/// What a [`Counted`] heartbeat was told.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Told {
    Beat,
    Serving,
}

/// A heartbeat that sends what it is told to the [`Telling`] it was made
/// with.
pub struct Counted(Mutex<Sender<Told>>);

/// What a [`Counted`] heartbeat was told, as it is told.
pub struct Telling(Receiver<Told>);

/// How long a test waits for what it waits for before it fails: a bound on a
/// wait for broken code, never a measure of working code.
const BOUND: Duration = Duration::from_secs(30);

impl Counted {
    pub fn new() -> (Self, Telling) {
        let (told, telling) = channel();
        (Self(Mutex::new(told)), Telling(telling))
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

impl ProcessHeartbeat for Counted {
    fn serving(&self) {
        self.tell(Told::Serving);
    }
}

impl Telling {
    /// Returns the next thing the heartbeat is told.
    pub fn next(&self) -> Told {
        match self.0.recv_timeout(BOUND) {
            Ok(told) => told,
            Err(RecvTimeoutError::Timeout) => panic!("the heartbeat was told nothing more"),
            Err(RecvTimeoutError::Disconnected) => panic!("the heartbeat is gone"),
        }
    }

    /// Returns the next `count` things the heartbeat is told.
    pub fn take(&self, count: usize) -> Vec<Told> {
        (0..count).map(|_| self.next()).collect()
    }

    /// Returns what the heartbeat was told and not yet taken.
    pub fn rest(&self) -> Vec<Told> {
        self.0.try_iter().collect()
    }
}
