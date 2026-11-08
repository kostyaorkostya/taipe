//! Deadlines in messages: an [`Instant`] in memory, nanoseconds of
//! `CLOCK_MONOTONIC` on the wire.
//!
//! An absolute time rather than the time left, so that a request's deadline
//! counts the time it waits unread behind the requests a worker answers
//! first. Both ends read the same clock: std's `Instant` is
//! `CLOCK_MONOTONIC` on Linux, which is system-wide unless the ends are in
//! different time namespaces (`time_namespaces(7)`).

use std::time::{Duration, Instant};

use rustix::time::{ClockId, clock_gettime};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

fn monotonic() -> Duration {
    Duration::try_from(clock_gettime(ClockId::Monotonic)).unwrap_or_default()
}

fn to_wire(deadline: Instant) -> u64 {
    let (now, clock) = (Instant::now(), monotonic());
    let at = match deadline.checked_duration_since(now) {
        Some(ahead) => clock.saturating_add(ahead),
        None => clock.saturating_sub(now.duration_since(deadline)),
    };
    u64::try_from(at.as_nanos()).unwrap_or(u64::MAX)
}

/// Returns `None` for a deadline too far ahead to be an `Instant`.
fn from_wire(nanos: u64) -> Option<Instant> {
    let (now, clock) = (Instant::now(), monotonic());
    let at = Duration::from_nanos(nanos);
    match at.checked_sub(clock) {
        Some(ahead) => now.checked_add(ahead),
        None => Some(now.checked_sub(clock.saturating_sub(at)).unwrap_or(now)),
    }
}

#[expect(clippy::ref_option, reason = "serde's `with` passes a reference")]
pub(crate) fn serialize<S: Serializer>(
    deadline: &Option<Instant>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    deadline.map(to_wire).serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Instant>, D::Error> {
    Ok(Option::<u64>::deserialize(deserializer)?.and_then(from_wire))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deadline_crosses_the_wire_as_the_same_instant() {
        let tolerance = Duration::from_millis(5);
        for deadline in [
            Instant::now() + Duration::from_secs(30),
            Instant::now()
                .checked_sub(Duration::from_millis(1))
                .unwrap(),
        ] {
            let back = from_wire(to_wire(deadline)).unwrap();
            let skew = back
                .checked_duration_since(deadline)
                .unwrap_or_else(|| deadline - back);
            assert!(skew < tolerance, "{skew:?}");
        }
    }

    #[test]
    fn a_deadline_before_the_clock_began_has_passed() {
        assert!(from_wire(0).unwrap() <= Instant::now());
    }

    #[test]
    fn the_furthest_deadline_stays_ahead() {
        let far = from_wire(u64::MAX);
        assert!(far.is_none_or(|far| far > Instant::now() + Duration::from_secs(1 << 30)));
    }
}
