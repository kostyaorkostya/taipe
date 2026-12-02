//! Times in messages: an [`Instant`] in memory, nanoseconds of
//! `CLOCK_MONOTONIC` on the wire.
//!
//! A deadline is an absolute time rather than the time left, so that a
//! request's deadline counts the time it waits unread behind the requests a
//! worker answers first. Both ends read the same clock: std's `Instant` is
//! `CLOCK_MONOTONIC` on Linux, which is system-wide unless the ends are in
//! different time namespaces (`time_namespaces(7)`).

use std::time::{Duration, Instant};

use rustix::time::{ClockId, clock_gettime};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use taipe_core::clock::{Clock, SystemClock};

/// A clock that also reads the monotonic clock the server's processes
/// share.
pub trait SharedClock: Clock {
    fn monotonic(&self) -> Monotonic;
}

impl SharedClock for SystemClock {
    fn monotonic(&self) -> Monotonic {
        Monotonic::now()
    }
}

/// A time on `CLOCK_MONOTONIC`, in nanoseconds, which the server's processes
/// share.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct Monotonic(pub u64);

impl Monotonic {
    #[must_use]
    pub fn now() -> Self {
        Self::of(Self::clock())
    }

    /// Returns `instant` on the shared clock, as `clock` tells the two
    /// apart.
    #[must_use]
    pub fn from_instant(instant: Instant, clock: &dyn SharedClock) -> Self {
        let (now, shared) = (clock.now(), Duration::from_nanos(clock.monotonic().0));
        Self::of(match instant.checked_duration_since(now) {
            Some(ahead) => shared.saturating_add(ahead),
            None => shared.saturating_sub(now.duration_since(instant)),
        })
    }

    /// Returns this time as an [`Instant`], as `clock` tells the two apart;
    /// `None` if it is too far ahead to be one.
    #[must_use]
    pub fn to_instant(self, clock: &dyn SharedClock) -> Option<Instant> {
        let (now, shared) = (clock.now(), Duration::from_nanos(clock.monotonic().0));
        let at = Duration::from_nanos(self.0);
        match at.checked_sub(shared) {
            Some(ahead) => now.checked_add(ahead),
            None => Some(now.checked_sub(shared.saturating_sub(at)).unwrap_or(now)),
        }
    }

    fn of(at: Duration) -> Self {
        Self(u64::try_from(at.as_nanos()).unwrap_or(u64::MAX))
    }

    fn clock() -> Duration {
        Duration::try_from(clock_gettime(ClockId::Monotonic))
            .expect("CLOCK_MONOTONIC is never negative")
    }
}

#[expect(clippy::ref_option, reason = "serde's `with` passes a reference")]
pub(crate) fn serialize<S: Serializer>(
    deadline: &Option<Instant>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    deadline
        .map(|deadline| Monotonic::from_instant(deadline, &SystemClock).0)
        .serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Instant>, D::Error> {
    Ok(Option::<u64>::deserialize(deserializer)?
        .and_then(|at| Monotonic(at).to_instant(&SystemClock)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A clock that stands still at second 1000 of the shared clock.
    struct Fixed(Instant);

    impl Clock for Fixed {
        fn now(&self) -> Instant {
            self.0
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    impl SharedClock for Fixed {
        fn monotonic(&self) -> Monotonic {
            Monotonic(1_000_000_000_000)
        }
    }

    #[test]
    fn an_instant_and_its_time_on_the_shared_clock_are_as_far_from_now() {
        let clock = Fixed(Instant::now());
        let second = Duration::from_secs(1);
        for (instant, shared) in [
            (clock.0, 1_000_000_000_000),
            (clock.0 + second, 1_001_000_000_000),
            (clock.0.checked_sub(second).unwrap(), 999_000_000_000),
        ] {
            assert_eq!(Monotonic::from_instant(instant, &clock), Monotonic(shared));
            assert_eq!(Monotonic(shared).to_instant(&clock), Some(instant));
        }
    }

    #[test]
    fn an_instant_crosses_the_wire_off_by_at_most_the_time_the_crossing_took() {
        for deadline in [
            Instant::now() + Duration::from_secs(30),
            Instant::now()
                .checked_sub(Duration::from_millis(1))
                .unwrap(),
        ] {
            let started = Instant::now();
            let back = Monotonic::from_instant(deadline, &SystemClock)
                .to_instant(&SystemClock)
                .unwrap();
            let took = started.elapsed();
            let skew = back
                .checked_duration_since(deadline)
                .unwrap_or_else(|| deadline - back);
            assert!(skew <= took, "{skew:?} {took:?}");
        }
    }

    #[test]
    fn now_is_the_instant_now_on_the_shared_clock() {
        let before = Monotonic::from_instant(Instant::now(), &SystemClock);
        let now = Monotonic::now();
        let after = Monotonic::from_instant(Instant::now(), &SystemClock);
        assert!(
            before <= now && now <= after,
            "{before:?} {now:?} {after:?}"
        );
    }

    #[test]
    fn a_call_whose_deadline_is_malformed_does_not_decode() {
        let call = crate::frame::read_message::<crate::Call<u8>>(&[0, 2, 0]);
        assert!(matches!(call, Err(crate::Error::Decode(_))));
        let call = crate::frame::read_message::<crate::Call<u8>>(&[0, 1, 0x80]);
        assert!(matches!(call, Err(crate::Error::Decode(_))));
        let call = crate::frame::read_message::<crate::Call<u8>>(&[0, 1, 5, 9]).unwrap();
        assert!(call.deadline.is_some_and(|at| at <= Instant::now()));
    }

    #[test]
    fn a_time_before_the_clock_began_has_passed() {
        let clock = Fixed(Instant::now());
        assert!(Monotonic(0).to_instant(&clock).unwrap() <= clock.0);
    }

    #[test]
    fn the_furthest_time_stays_ahead() {
        let far = Monotonic(u64::MAX).to_instant(&SystemClock);
        assert!(far.is_none_or(|far| far > Instant::now() + Duration::from_secs(1 << 30)));
    }
}
