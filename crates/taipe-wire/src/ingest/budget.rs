use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use crate::{Random, RetryAfter};

/// Memory the server may hold for requests in flight, shared by every
/// connection of a front, and the wait it suggests to a collector it turns
/// away.
pub struct Budget {
    limit: u64,
    used: Cell<u64>,
    holders: Cell<u64>,
    retry_after: RetryAfter,
    random: Rc<dyn Random>,
}

impl Budget {
    /// Returns a budget of `limit` bytes that turns collectors away for about
    /// `retry_after`, drawn from `random`.
    #[must_use]
    pub fn new(limit: u64, retry_after: Duration, random: Rc<dyn Random>) -> Rc<Self> {
        Rc::new(Self {
            limit,
            used: Cell::new(0),
            holders: Cell::new(0),
            retry_after: RetryAfter::new(retry_after),
            random,
        })
    }

    /// Returns the bytes taken by requests not yet answered.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.used.get()
    }

    #[must_use]
    pub fn holders(&self) -> u64 {
        self.holders.get()
    }

    /// Returns the wait to suggest to a collector turned away, as
    /// [`RetryAfter::draw_ms`] draws it.
    #[must_use]
    pub fn retry_after_ms(&self) -> u32 {
        self.retry_after.draw_ms(&*self.random)
    }
}

#[derive(Debug)]
pub(super) struct Share {
    budget: Rc<Budget>,
    held: Cell<u64>,
}

impl Share {
    pub(super) fn new(budget: Rc<Budget>) -> Rc<Self> {
        Rc::new(Self {
            budget,
            held: Cell::new(0),
        })
    }

    pub(super) fn budget(&self) -> &Budget {
        &self.budget
    }

    /// A connection holding none always may read, so that a live line is
    /// refused only when the budget is full; one holding some only below its
    /// part and while two requests of `most` bytes still fit, so that what it
    /// reads leaves room for one from a connection holding none.
    pub(super) fn may_read(&self, most: u64) -> bool {
        let budget = &self.budget;
        let held = self.held.get();
        let room = most.saturating_mul(2);
        held == 0
            || (held < budget.limit / (budget.holders.get() + 1)
                && budget.used.get().saturating_add(room) <= budget.limit)
    }

    /// Takes `cost` bytes, if they fit in the budget, until the lease is
    /// dropped.
    pub(super) fn take(self: &Rc<Self>, cost: u64) -> Option<Lease> {
        let budget = &self.budget;
        let used = budget.used.get().checked_add(cost)?;
        if used > budget.limit {
            return None;
        }
        budget.used.set(used);
        let held = self.held.get();
        if held == 0 && cost > 0 {
            budget.holders.set(budget.holders.get() + 1);
        }
        self.held.set(held + cost);
        Some(Lease {
            share: Rc::clone(self),
            cost,
        })
    }
}

/// Bytes of a [`Budget`] held for one request, given back when it is dropped.
#[derive(Debug)]
pub(super) struct Lease {
    share: Rc<Share>,
    cost: u64,
}

impl Lease {
    pub(super) fn cost(&self) -> u64 {
        self.cost
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let budget = &self.share.budget;
        budget.used.set(budget.used.get().saturating_sub(self.cost));
        let held = self.share.held.get().saturating_sub(self.cost);
        self.share.held.set(held);
        if held == 0 && self.cost > 0 {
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
