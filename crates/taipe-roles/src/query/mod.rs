//! Query: the query front passes query CLIs' requests to the query worker,
//! which reads every topic's log and index.

pub mod front;
mod schedule;
mod show;
mod worker;

use serde::{Deserialize, Serialize};
use taipe_core::log::{Lsn, TopicId};
use taipe_core::search::{self, EntryRef, Interrupt, Page, Shown, TextPosition};
use taipe_ipc::{Method, Protocol, Reply, Sent, Stop};

pub use worker::Worker;

/// The channel between the query front and the query worker.
pub struct Queries;

impl Protocol for Queries {
    const NAME: &'static str = "query";
    type Request = Request;
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Request {
    Search(Box<Search>),
    Show(Show),
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Search {
    pub topic: TopicId,
    pub query: search::Query,
}

/// Asks for an entry a hit named, with up to `before` and `after` entries of
/// its stream's generation around it that have docs, each with the docs the
/// index holds for it. The named entry's text starts at `from`, or at its
/// first doc's start.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Show {
    pub topic: TopicId,
    pub entry: EntryRef,
    pub before: u32,
    pub after: u32,
    pub from: Option<TextPosition>,
}

impl From<Search> for Request {
    fn from(search: Search) -> Self {
        Self::Search(Box::new(search))
    }
}

impl From<Show> for Request {
    fn from(show: Show) -> Self {
        Self::Show(show)
    }
}

impl Method<Queries> for Search {
    type Response = Result<Page, SearchError>;
}

impl Method<Queries> for Show {
    type Response = Result<Shown, ShowError>;
}

/// What answers the query protocol's methods.
pub trait Service {
    /// Searches as `request` asks, giving up with
    /// [`SearchError::Interrupted`] once `interrupt` says to.
    fn search(&mut self, request: Search, interrupt: &Interrupt) -> Result<Page, SearchError>;
    fn show(&mut self, request: Show) -> Result<Shown, ShowError>;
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
            reply.answer(*request, |request| service.search(request, &interrupt))
        }
        Request::Show(request) => reply.answer(request, |request| service.show(request)),
    }
}

fn interrupt(stop: &Stop) -> Interrupt {
    let stop = stop.clone();
    Interrupt::new(stop.deadline()).or_when(move || stop.cancelled())
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ReadError {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error("storage failed: {0}")]
    Storage(String),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum SearchError {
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

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ShowError {
    #[error(transparent)]
    Read(#[from] ReadError),
    #[error("the topic is not indexed yet")]
    NotIndexed,
    #[error("the log or the index no longer holds the entry the reference saw")]
    Stale,
    #[error("invalid request: {0}")]
    Invalid(String),
}
