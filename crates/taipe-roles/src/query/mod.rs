//! Query: the query front passes query CLIs' requests to the query worker,
//! which reads every topic's log and index.

pub mod front;
pub mod mux;
mod schedule;
mod seal;
mod show;
mod worker;

use std::sync::Arc;
use taipe_core::clock::Clock;

use serde::{Deserialize, Serialize};
use taipe_core::log::Lsn;
use taipe_core::search::{Ambiguous, Input, Interrupt};
use taipe_ipc::{Method, Protocol, Reply, Sent, Stop};
use taipe_wire::auth::{Authenticated, DenialVoucher, Forwarded, ListVoucher};

use crate::Unchecked;

pub use seal::WorkerSeal;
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
    List(List),
    Deny(Deny),
}

/// Asks for a page of what the client's search in `forwarded` names, of
/// its voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Search {
    pub forwarded: Forwarded,
}

/// Asks for the entry an entry reference names, as the client's show in
/// `forwarded` does, of its voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Show {
    pub forwarded: Forwarded,
}

/// Asks for the page in the list voucher of `listed` as the answer to the
/// client's list in it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct List {
    pub listed: Forwarded<ListVoucher>,
}

/// Asks for the answer to the client's request in `denied`, which its ACL
/// server denied: `DENIED` or `INVALID`, as the denial voucher and the
/// request decide.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Deny {
    pub denied: Forwarded<DenialVoucher>,
}

/// How the worker answers a search or a show it ran, or a list.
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

impl From<List> for Request {
    fn from(list: List) -> Self {
        Self::List(list)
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

impl Method<Queries> for List {
    type Response = Result<Answered, Unchecked>;
}

impl Method<Queries> for Deny {
    /// `DENIED` or `INVALID`, as the denial voucher and the request decide,
    /// MAC'd for the client; `None` if the request failed a check.
    type Response = Option<Authenticated>;
}

/// What answers the query protocol's methods.
pub trait Service {
    /// Searches as `request` asks, giving up with `DEADLINE` once
    /// `interrupt` says to.
    fn search(&mut self, request: Search, interrupt: &Interrupt) -> Result<Answered, Unchecked>;
    fn show(&mut self, request: Show) -> Result<Answered, Unchecked>;
    fn list(&mut self, request: List) -> Result<Answered, Unchecked>;
    fn deny(&mut self, request: Deny) -> Option<Authenticated>;
}

/// Answers `request` with the `service` method it names. A search stops
/// once the request's deadline passes by `clock` or its caller cancels it.
///
/// # Errors
///
/// Returns what [`Reply::answer`] returns.
pub fn dispatch<'a>(
    service: &mut impl Service,
    request: Request,
    reply: Reply<'a, Queries>,
    clock: &Arc<dyn Clock + Send + Sync>,
) -> Result<Sent<'a>, taipe_ipc::Error> {
    match request {
        Request::Search(request) => {
            let interrupt = interrupt(reply.stop(), clock);
            reply.answer(request, |request| service.search(request, &interrupt))
        }
        Request::Show(request) => reply.answer(request, |request| service.show(request)),
        Request::List(request) => reply.answer(request, |request| service.list(request)),
        Request::Deny(request) => reply.answer(request, |request| service.deny(request)),
    }
}

fn interrupt(stop: &Stop, clock: &Arc<dyn Clock + Send + Sync>) -> Interrupt {
    let interrupt = match stop.deadline() {
        Some(deadline) => {
            let clock = Arc::clone(clock);
            Interrupt::NEVER.or_when(move || clock.now() >= deadline)
        }
        None => Interrupt::NEVER,
    };
    let stop = stop.clone();
    interrupt.or_when(move || stop.cancelled())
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
    #[error("the cursor does not open")]
    CursorUnopened,
    #[error("cursor is from an index that no longer holds what it saw up to LSN {0}")]
    StaleCursor(Lsn),
    #[error("no session starts with {0:?}")]
    UnknownSession(Input),
    #[error("more than one session starts with {:?}", .0.input)]
    Ambiguous(Ambiguous),
    #[error("invalid query: {0}")]
    Invalid(String),
    #[error("the search was stopped")]
    Interrupted,
    #[error("{0}")]
    Seal(String),
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub(crate) enum ShowError {
    #[error(transparent)]
    Read(#[from] ReadError),
    #[error("the topic is not indexed yet")]
    NotIndexed,
    #[error("the log or the index no longer holds an entry the reference names")]
    Stale,
    #[error("more than one entry's topic chain begins with the reference")]
    Ambiguous(Ambiguous),
    #[error("invalid request: {0}")]
    Invalid(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_cursor_error_formats_lsn_in_decimal() {
        assert_eq!(
            SearchError::StaleCursor(Lsn(42)).to_string(),
            "cursor is from an index that no longer holds what it saw up to LSN 42"
        );
    }
}
