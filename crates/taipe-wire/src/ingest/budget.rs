use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use crate::RetryAfter;

/// Memory the server may hold for requests in flight, shared by every
/// connection of a front, and the wait it suggests to a collector it turns
/// away.
pub struct Budget {
    limit: u64,
    used: Cell<u64>,
    retry_after: RetryAfter,
}

impl Budget {
    /// Returns a budget of `limit` bytes that turns collectors away for about
    /// `retry_after`.
    #[must_use]
    pub fn new(limit: u64, retry_after: Duration) -> Rc<Self> {
        Rc::new(Self {
            limit,
            used: Cell::new(0),
            retry_after: RetryAfter::new(retry_after),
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

    /// Returns the wait to suggest to a collector turned away, as
    /// [`RetryAfter::draw_ms`] draws it.
    #[must_use]
    pub fn retry_after_ms(&self) -> u32 {
        self.retry_after.draw_ms()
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
