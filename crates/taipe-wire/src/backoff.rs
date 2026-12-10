use std::time::Duration;

use crate::Random;

/// A capped exponential backoff with full jitter.
#[derive(Clone, Debug)]
pub struct Backoff {
    first: Duration,
    max: Duration,
    ceiling: Duration,
}

impl Backoff {
    /// Starts with a ceiling of `first`, which doubles up to `max`.
    #[must_use]
    pub fn new(first: Duration, max: Duration) -> Self {
        Self {
            first,
            max,
            ceiling: first,
        }
    }

    /// Returns a wait drawn uniformly from zero up to the ceiling, then
    /// doubles the ceiling. Without randomness the wait is the whole ceiling,
    /// before it doubles.
    pub fn next(&mut self, random: &dyn Random) -> Duration {
        let mut bytes = [0; 16];
        let ceiling = self.ceiling.as_nanos();
        let wait = random
            .fill(&mut bytes)
            .map_or(ceiling, |()| u128::from_le_bytes(bytes) % (ceiling + 1));
        self.ceiling = self.ceiling.saturating_mul(2).min(self.max);
        Duration::from_nanos_u128(wait)
    }

    /// Sets the ceiling back to `first`.
    pub fn reset(&mut self) {
        self.ceiling = self.first;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RandomError;

    struct Fixed(u128);

    impl Random for Fixed {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            bytes.copy_from_slice(&self.0.to_le_bytes());
            Ok(())
        }
    }

    struct Failing;

    impl Random for Failing {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
            Err(RandomError("no entropy".to_owned()))
        }
    }

    const SECOND: u128 = 1_000_000_000;

    fn backoff() -> Backoff {
        Backoff::new(Duration::from_secs(1), Duration::from_secs(5))
    }

    #[test]
    fn a_wait_is_drawn_from_zero_up_to_the_ceiling() {
        assert_eq!(backoff().next(&Fixed(0)), Duration::ZERO);
        assert_eq!(backoff().next(&Fixed(SECOND)), Duration::from_secs(1));
        assert_eq!(backoff().next(&Fixed(SECOND + 1)), Duration::ZERO);
    }

    #[test]
    fn the_ceiling_doubles_after_each_wait_up_to_the_maximum() {
        let mut backoff = backoff();
        for secs in [1, 2, 4, 5] {
            assert_eq!(
                backoff.next(&Fixed(u128::from(secs) * SECOND)),
                Duration::from_secs(secs)
            );
        }
        assert_eq!(backoff.next(&Fixed(5 * SECOND + 1)), Duration::ZERO);
    }

    #[test]
    fn a_reset_sets_the_ceiling_back_to_the_first() {
        let mut backoff = backoff();
        backoff.next(&Fixed(0));
        backoff.next(&Fixed(0));
        backoff.reset();
        assert_eq!(backoff.next(&Fixed(SECOND + 1)), Duration::ZERO);
        assert_eq!(backoff.next(&Fixed(2 * SECOND)), Duration::from_secs(2));
    }

    #[test]
    fn without_randomness_the_wait_is_the_ceiling() {
        let mut backoff = backoff();
        assert_eq!(backoff.next(&Failing), Duration::from_secs(1));
        assert_eq!(backoff.next(&Failing), Duration::from_secs(2));
    }
}
