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
    /// Connections holding some of the budget.
    holders: Cell<u64>,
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
            holders: Cell::new(0),
            retry_after: RetryAfter::new(retry_after),
        })
    }

    /// Returns the bytes taken by requests not yet answered.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.get()
    }

    /// Returns the wait to suggest to a collector turned away, as
    /// [`RetryAfter::draw_ms`] draws it.
    #[must_use]
    pub fn retry_after_ms(&self) -> u32 {
        self.retry_after.draw_ms()
    }
}

/// What one connection holds of a [`Budget`].
#[derive(Debug)]
pub(super) struct Share {
    budget: Rc<Budget>,
    held: Rc<Cell<u64>>,
}

impl Share {
    pub(super) fn new(budget: Rc<Budget>) -> Self {
        Self {
            budget,
            held: Rc::new(Cell::new(0)),
        }
    }

    pub(super) fn budget(&self) -> &Budget {
        &self.budget
    }

    /// Returns whether the connection holds less than its fair part: the
    /// budget split evenly between the connections holding some of it and
    /// one more, so that a connection holding none always finds room while
    /// the others keep to their parts.
    pub(super) fn under_fair_part(&self) -> bool {
        let held = self.held.get();
        let holders = self.budget.holders.get() + u64::from(held == 0);
        held < self.budget.limit / (holders + 1)
    }

    /// Takes `cost` bytes, if they fit in the budget, until the lease is
    /// dropped.
    pub(super) fn take(&self, cost: u64) -> Option<Lease> {
        let used = self.budget.used.get().checked_add(cost)?;
        if used > self.budget.limit {
            return None;
        }
        self.budget.used.set(used);
        let held = self.held.get();
        if held == 0 {
            self.budget.holders.set(self.budget.holders.get() + 1);
        }
        self.held.set(held + cost);
        Some(Lease {
            budget: Rc::clone(&self.budget),
            held: Rc::clone(&self.held),
            cost,
        })
    }
}

/// Bytes of a [`Budget`] held for one request, given back when it is dropped.
#[derive(Debug)]
pub(super) struct Lease {
    budget: Rc<Budget>,
    held: Rc<Cell<u64>>,
    cost: u64,
}

impl Lease {
    pub(super) fn cost(&self) -> u64 {
        self.cost
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let budget = &self.budget;
        budget.used.set(budget.used.get().saturating_sub(self.cost));
        let held = self.held.get().saturating_sub(self.cost);
        self.held.set(held);
        if held == 0 {
            budget.holders.set(budget.holders.get().saturating_sub(1));
        }
    }
}

impl std::fmt::Debug for Budget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Budget")
            .field("limit", &self.limit)
            .field("used", &self.used.get())
            .field("holders", &self.holders.get())
            .finish_non_exhaustive()
    }
}
