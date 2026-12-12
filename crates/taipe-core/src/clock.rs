use std::ops::{Add, AddAssign, Sub};
use std::sync::Arc;
use std::time::Duration;

/// Tells the time.
pub trait Clock {
    /// Returns the time on this clock's monotonic timeline.
    fn now(&self) -> Instant;

    /// Returns the time of day, for what is compared across hosts or
    /// reboots.
    fn wall(&self) -> jiff::Timestamp;
}

impl<C: Clock + ?Sized> Clock for Arc<C> {
    fn now(&self) -> Instant {
        (**self).now()
    }

    fn wall(&self) -> jiff::Timestamp {
        (**self).wall()
    }
}

/// A time on a clock's monotonic timeline, in nanoseconds. Only a [`Clock`]
/// tells what time it is; times from different clocks do not compare.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Instant(u64);

impl Instant {
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Returns the time `duration` after this one, `None` past the last
    /// time there is.
    #[must_use]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(nanos).map(Self)
    }

    /// Returns the time `duration` before this one, `None` before the
    /// clock's start.
    #[must_use]
    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_sub(nanos).map(Self)
    }

    /// Returns how long after `earlier` this is, `None` if it is before it.
    #[must_use]
    pub fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0).map(Duration::from_nanos)
    }

    /// Returns how long after `earlier` this is, zero if it is before it.
    #[must_use]
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.checked_duration_since(earlier).unwrap_or_default()
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        self.checked_add(duration)
            .expect("overflow when adding a duration to an instant")
    }
}

impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, duration: Duration) {
        *self = *self + duration;
    }
}

impl Sub<Duration> for Instant {
    type Output = Self;

    fn sub(self, duration: Duration) -> Self {
        self.checked_sub(duration)
            .expect("overflow when subtracting a duration from an instant")
    }
}

impl Sub for Instant {
    type Output = Duration;

    fn sub(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}

/// The system's clocks. Its monotonic timeline is `CLOCK_MONOTONIC`, which
/// the processes of one time namespace share (`time_namespaces(7)`).
#[cfg(unix)]
#[derive(Clone, Copy, Debug)]
pub struct SystemClock;

#[cfg(unix)]
impl Clock for SystemClock {
    fn now(&self) -> Instant {
        let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
        let nanos = Duration::try_from(now)
            .expect("CLOCK_MONOTONIC is never negative")
            .as_nanos();
        Instant(u64::try_from(nanos).expect("CLOCK_MONOTONIC fits 584 years"))
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::now()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    struct Stopped;

    impl Clock for Stopped {
        fn now(&self) -> Instant {
            Instant::from_nanos(7)
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::from_second(9).unwrap()
        }
    }

    #[test]
    fn a_shared_clock_tells_the_time_of_the_clock_it_shares() {
        let shared: Arc<dyn Clock + Send + Sync> = Arc::new(Stopped);
        assert_eq!(Clock::now(&shared), Instant::from_nanos(7));
        assert_eq!(
            Clock::wall(&shared),
            jiff::Timestamp::from_second(9).unwrap()
        );
    }

    #[test]
    fn an_instant_is_its_nanoseconds() {
        assert_eq!(Instant::from_nanos(7).as_nanos(), 7);
    }

    #[test]
    fn a_duration_moves_an_instant_by_its_nanoseconds() {
        let at = Instant::from_nanos(5_000_000_000);
        assert_eq!(at + SECOND, Instant::from_nanos(6_000_000_000));
        assert_eq!(at - SECOND, Instant::from_nanos(4_000_000_000));
        let mut moved = at;
        moved += SECOND;
        assert_eq!(moved, Instant::from_nanos(6_000_000_000));
    }

    #[test]
    fn no_instant_lies_past_the_last_or_before_the_first() {
        let last = Instant::from_nanos(u64::MAX);
        assert_eq!(last.checked_add(Duration::from_nanos(1)), None);
        assert_eq!(Instant::from_nanos(0).checked_add(Duration::MAX), None);
        assert_eq!(last.checked_add(Duration::ZERO), Some(last));
        assert_eq!(
            Instant::from_nanos(1).checked_sub(Duration::from_nanos(2)),
            None
        );
        assert_eq!(last.checked_sub(Duration::MAX), None);
        assert_eq!(
            Instant::from_nanos(3).checked_sub(Duration::from_nanos(3)),
            Some(Instant::from_nanos(0))
        );
    }

    #[test]
    fn the_time_between_instants_is_none_or_zero_backwards() {
        let (earlier, later) = (Instant::from_nanos(2), Instant::from_nanos(9));
        let seven = Duration::from_nanos(7);
        assert_eq!(later.checked_duration_since(earlier), Some(seven));
        assert_eq!(earlier.checked_duration_since(later), None);
        assert_eq!(later.saturating_duration_since(earlier), seven);
        assert_eq!(earlier.saturating_duration_since(later), Duration::ZERO);
        assert_eq!(later - earlier, seven);
        assert_eq!(earlier - later, Duration::ZERO);
    }

    #[cfg(unix)]
    #[test]
    fn the_system_clock_reads_clock_monotonic() {
        let read = || {
            let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
            let nanos = Duration::try_from(now).unwrap().as_nanos();
            Instant::from_nanos(u64::try_from(nanos).unwrap())
        };
        let before = read();
        let now = SystemClock.now();
        let after = read();
        assert!(
            before <= now && now <= after,
            "{before:?} {now:?} {after:?}"
        );
    }
}
