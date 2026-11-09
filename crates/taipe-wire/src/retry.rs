use std::time::Duration;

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
    /// all come back together.
    #[must_use]
    pub fn draw_ms(&self) -> u32 {
        let jitter = getrandom::u32().map_or(self.ms / 2, |random| random % self.ms.max(1));
        (self.ms / 2).saturating_add(jitter)
    }
}
