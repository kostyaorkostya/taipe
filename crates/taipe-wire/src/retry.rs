use std::time::Duration;

use crate::Random;

/// The wait a server suggests to the clients it turns away.
#[derive(Clone, Copy, Debug)]
pub struct RetryAfter {
    ms: u32,
}

impl RetryAfter {
    /// Suggests about `wait`, which caps at `u32::MAX` milliseconds.
    #[must_use]
    pub fn new(wait: Duration) -> Self {
        Self {
            ms: u32::try_from(wait.as_millis()).unwrap_or(u32::MAX),
        }
    }

    /// Returns a wait in milliseconds, drawn between half and one and a half
    /// of the configured one, so that the clients turned away together do not
    /// all come back together. Without randomness the wait is the
    /// configured one.
    #[must_use]
    pub fn draw_ms(&self, random: &dyn Random) -> u32 {
        let mut bytes = [0; 4];
        let jitter = random
            .fill(&mut bytes)
            .map_or(self.ms / 2, |()| u32::from_le_bytes(bytes) % self.ms.max(1));
        (self.ms / 2).saturating_add(jitter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RandomError;

    struct Fixed(u32);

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

    #[test]
    fn a_wait_is_drawn_from_half_up_to_one_and_a_half_of_the_configured_one() {
        let retry = RetryAfter::new(Duration::from_secs(1));
        assert_eq!(retry.draw_ms(&Fixed(0)), 500);
        assert_eq!(retry.draw_ms(&Fixed(999)), 1499);
        assert_eq!(retry.draw_ms(&Fixed(1000)), 500);
    }

    #[test]
    fn without_randomness_the_wait_is_the_configured_one() {
        assert_eq!(
            RetryAfter::new(Duration::from_secs(1)).draw_ms(&Failing),
            1000
        );
    }
}
