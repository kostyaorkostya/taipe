//! A clock whose time of day a test sets.

use std::cell::Cell;

use taipe_core::clock::{Clock, Instant, SystemClock};
use taipe_core::index::Timestamp;

/// The system's monotonic clock, with a time of day that stays where the
/// test puts it.
pub struct Wall(Cell<Timestamp>);

impl Wall {
    pub fn at(at: Timestamp) -> Self {
        Self(Cell::new(at))
    }

    pub fn set(&self, at: Timestamp) {
        self.0.set(at);
    }
}

impl Clock for Wall {
    fn now(&self) -> Instant {
        SystemClock.now()
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::from_millisecond(self.0.get().0).expect("a time of day")
    }
}
