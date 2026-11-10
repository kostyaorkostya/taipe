//! Ingest: the ingest front passes collectors' requests to the ingest
//! worker, which owns every topic's log.

pub mod front;
mod schedule;
mod worker;

use serde::{Deserialize, Serialize};
use taipe_core::log::{self, Appended, Corrupt, StreamId, TopicId};
use taipe_ipc::{Method, Protocol, Reply, Sent};

pub use worker::{Config, Synced, Worker};

/// The channel between the ingest front and the ingest worker.
pub struct Ingest;

impl Protocol for Ingest {
    const NAME: &'static str = "ingest";
    type Request = Request;
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Request {
    Head(Head),
    Append(Append),
}

/// Asks for the head of a stream's current generation.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Head {
    pub topic: TopicId,
    pub stream: StreamId,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Append {
    pub topic: TopicId,
    pub stream: StreamId,
    pub append: log::Append,
}

impl From<Head> for Request {
    fn from(head: Head) -> Self {
        Self::Head(head)
    }
}

impl From<Append> for Request {
    fn from(append: Append) -> Self {
        Self::Append(append)
    }
}

impl Method<Ingest> for Head {
    type Response = Result<Option<log::Head>, LogError>;
}

impl Method<Ingest> for Append {
    type Response = Result<Appended, AppendError>;
}

/// What answers the ingest protocol's methods.
pub trait Service {
    fn head(&mut self, request: Head) -> Result<Option<log::Head>, LogError>;
    fn append(&mut self, request: Append) -> Result<Appended, AppendError>;
}

/// Answers `request` with the `service` method it names.
///
/// # Errors
///
/// Returns what [`Reply::answer`] returns.
pub fn dispatch<'a>(
    service: &mut impl Service,
    request: Request,
    reply: Reply<'a, Ingest>,
) -> Result<Sent<'a>, taipe_ipc::Error> {
    match request {
        Request::Head(request) => reply.answer(request, |request| service.head(request)),
        Request::Append(request) => reply.answer(request, |request| service.append(request)),
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum LogError {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error("storage failed: {0}")]
    Storage(String),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum AppendError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Corrupt(Corrupt),
    #[error("stub keeps {kept} bytes, not fewer than its line of {len}")]
    InvalidStub { kept: u64, len: u64 },
}
