// std's Instant on wasm32-unknown-unknown cannot be made at all, so no
// browser clock could implement Clock; elsewhere this is std's.
use web_time::Instant;

/// Tells the time.
pub trait Clock {
    /// Returns the time on this process's monotonic clock.
    fn now(&self) -> Instant;

    /// Returns the time of day, for what is compared across hosts or
    /// reboots.
    fn wall(&self) -> jiff::Timestamp;
}

/// The system's clocks.
#[derive(Clone, Copy, Debug)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::now()
    }
}
