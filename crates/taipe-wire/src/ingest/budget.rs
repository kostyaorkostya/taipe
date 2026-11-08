use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

/// Memory the server may hold for requests in flight, shared by every
/// connection of a front, and the wait it suggests to a collector it turns
/// away.
pub struct Budget {
    limit: u64,
    used: Cell<u64>,
    retry_after_ms: u32,
}

impl Budget {
    /// Returns a budget of `limit` bytes that turns collectors away for about
    /// `retry_after`, which caps at `u32::MAX` milliseconds.
    #[must_use]
    pub fn new(limit: u64, retry_after: Duration) -> Rc<Self> {
        Rc::new(Self {
            limit,
            used: Cell::new(0),
            retry_after_ms: u32::try_from(retry_after.as_millis()).unwrap_or(u32::MAX),
        })
    }

    /// Returns the bytes taken by requests not yet answered.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.get()
    }

    /// Takes `cost` bytes, if they fit, until the lease is dropped.
    pub(super) fn take(self: &Rc<Self>, cost: u64) -> Option<Lease> {
        let used = self.used.get().checked_add(cost)?;
        if used > self.limit {
            return None;
        }
        self.used.set(used);
        Some(Lease {
            budget: Rc::clone(self),
            cost,
        })
    }

    /// Returns the wait to suggest, drawn between half and one and a half of
    /// the configured one, so that the collectors turned away together do not
    /// all come back together.
    #[must_use]
    pub fn retry_after_ms(&self) -> u32 {
        let base = self.retry_after_ms;
        let jitter = getrandom::u32().map_or(base / 2, |random| random % base.max(1));
        (base / 2).saturating_add(jitter)
    }
}

/// Bytes of a [`Budget`] held for one request, given back when it is dropped.
#[derive(Debug)]
pub(super) struct Lease {
    budget: Rc<Budget>,
    cost: u64,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.budget
            .used
            .set(self.budget.used.get().saturating_sub(self.cost));
    }
}

impl std::fmt::Debug for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Budget")
            .field("limit", &self.limit)
            .field("used", &self.used.get())
            .finish_non_exhaustive()
    }
}
