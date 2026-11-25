//! Query: the query front passes query CLIs' requests to the query worker,
//! which reads every topic's log and index.

pub mod front;
mod schedule;
mod show;
mod worker;

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use taipe_core::log::Lsn;
use taipe_core::search::Interrupt;
use taipe_ipc::{Method, Monotonic, Protocol, Reply, Sent, Stop};
use taipe_wire::auth::{Authenticated, DenialVoucher, Forwarded};

use crate::Unchecked;

pub use worker::{Serving, Worker};

/// The channel between the query front and the query worker.
pub struct Queries;

impl Protocol for Queries {
    const NAME: &'static str = "query";
    type Request = Request;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Request {
    Search(Search),
    Show(Show),
    Deny(Deny),
}

/// Asks for a page of what the client's search in `forwarded` names, of
/// its voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Search {
    pub forwarded: Forwarded,
}

/// Asks for an entry a hit named, as the client's show in `forwarded`
/// does, of its voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Show {
    pub forwarded: Forwarded,
}

/// Asks for the answer `DENIED` to the client's request in `denied`, which
/// its ACL server denied.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Deny {
    pub denied: Forwarded<DenialVoucher>,
}

/// How the worker answers a search or a show it ran.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Answered {
    /// With a response MAC'd for the client.
    Authenticated(Authenticated),
    /// With `UNAVAILABLE`, which the front sends without a `Mac`: storage
    /// failed, or the answer did not fit a message.
    Unavailable,
    /// With `DEADLINE`, which the front sends without a `Mac`: the search
    /// ran past its budget.
    Deadline,
}

impl From<Search> for Request {
    fn from(search: Search) -> Self {
        Self::Search(search)
    }
}

impl From<Show> for Request {
    fn from(show: Show) -> Self {
        Self::Show(show)
    }
}

impl From<Deny> for Request {
    fn from(deny: Deny) -> Self {
        Self::Deny(deny)
    }
}

impl Method<Queries> for Search {
    type Response = Result<Answered, Unchecked>;
}

impl Method<Queries> for Show {
    type Response = Result<Answered, Unchecked>;
}

impl Method<Queries> for Deny {
    /// `DENIED`, MAC'd for the client; `None` if the request failed a
    /// check.
    type Response = Option<Authenticated>;
}

/// What answers the query protocol's methods.
pub trait Service {
    /// Searches as `request` asks, giving up with `DEADLINE` once
    /// `interrupt` says to.
    fn search(&mut self, request: Search, interrupt: &Interrupt) -> Result<Answered, Unchecked>;
    fn show(&mut self, request: Show) -> Result<Answered, Unchecked>;
    fn deny(&mut self, request: Deny) -> Option<Authenticated>;
}

/// Answers `request` with the `service` method it names. A search stops
/// once the request's deadline passes or its caller cancels it.
///
/// # Errors
///
/// Returns what [`Reply::answer`] returns.
pub fn dispatch<'a>(
    service: &mut impl Service,
    request: Request,
    reply: Reply<'a, Queries>,
) -> Result<Sent<'a>, taipe_ipc::Error> {
    match request {
        Request::Search(request) => {
            let interrupt = interrupt(reply.stop());
            reply.answer(request, |request| service.search(request, &interrupt))
        }
        Request::Show(request) => reply.answer(request, |request| service.show(request)),
        Request::Deny(request) => reply.answer(request, |request| service.deny(request)),
    }
}

fn interrupt(stop: &Stop) -> Interrupt {
    let stop = stop.clone();
    Interrupt::new(stop.deadline()).or_when(move || stop.cancelled())
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub(crate) enum ReadError {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error("storage failed: {0}")]
    Storage(String),
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub(crate) enum SearchError {
    #[error(transparent)]
    Read(#[from] ReadError),
    #[error("the topic is not indexed yet")]
    NotIndexed,
    #[error("cursor is from an index that no longer holds what it saw up to {0:?}")]
    StaleCursor(Lsn),
    #[error("cursor is for another order")]
    CursorOrder,
    #[error("invalid query: {0}")]
    Invalid(String),
    #[error("the search was stopped")]
    Interrupted,
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub(crate) enum ShowError {
    #[error(transparent)]
    Read(#[from] ReadError),
    #[error("the topic is not indexed yet")]
    NotIndexed,
    #[error("the log or the index no longer holds the entry the reference saw")]
    Stale,
    #[error("invalid request: {0}")]
    Invalid(String),
}

/// The search budgets a query front gives its clients, which its worker
/// keeps them to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SearchBudgets {
    /// What a search is given whose client names no budget.
    pub default: Duration,
    /// The least a search is given.
    pub least: Duration,
    /// The most a search is given.
    pub most: Duration,
}

impl SearchBudgets {
    /// Returns the budget a search is given whose client names `asked`.
    #[must_use]
    pub fn clamp(&self, asked: Option<Duration>) -> Duration {
        asked.unwrap_or(self.default).clamp(self.least, self.most)
    }

    /// Returns when a search whose client names `asked`, and whose voucher
    /// expires at `expiry` on the shared clock, must stop: its budget from
    /// when its voucher was issued, which is `expiry` less the most a search
    /// is given.
    fn until(&self, expiry: u64, asked: Option<Duration>) -> Instant {
        let nanos = |duration: Duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let issued = expiry.saturating_sub(nanos(self.most));
        Monotonic(issued.saturating_add(nanos(self.clamp(asked))))
            .to_instant()
            .expect("an `Instant` holds any `u64` of nanoseconds past now")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_search_stops_its_clamped_budget_after_its_voucher_was_issued() {
        let budgets = SearchBudgets {
            default: Duration::from_secs(2),
            least: Duration::from_secs(1),
            most: Duration::from_secs(5),
        };
        let issued = Monotonic::now();
        let expiry = issued.0 + 5_000_000_000;
        let issued = issued.to_instant().unwrap();
        for (asked, budget) in [
            (None, 2),
            (Some(Duration::from_millis(100)), 1),
            (Some(Duration::from_secs(3)), 3),
            (Some(Duration::from_secs(3600)), 5),
        ] {
            let given = budgets.until(expiry, asked) - issued;
            let budget = Duration::from_secs(budget);
            assert!(
                given.abs_diff(budget) < Duration::from_millis(50),
                "{asked:?}: {given:?}"
            );
        }
    }
}
