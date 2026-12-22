//! A clock that stands still.

use taipe_core::clock::{Clock, Instant};

/// A clock that stands still.
pub struct Still;

impl Clock for Still {
    fn now(&self) -> Instant {
        Instant::from_nanos(1_000_000_000)
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}
