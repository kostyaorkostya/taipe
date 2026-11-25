//! Ingest: the ingest front passes collectors' requests to the ingest
//! worker, which owns every topic's log.

pub mod front;
mod schedule;
mod train;
mod worker;

use serde::{Deserialize, Serialize};
use taipe_core::log::{self, Appended, Corrupt, TopicId, Trainable, Trained};
use taipe_ipc::{Method, Protocol, Reply, Sent};
use taipe_wire::auth::Forwarded;

use crate::Unchecked;

pub use worker::{Config, Serving, Synced, Taken, Worker};

/// The channel between the ingest front and the ingest worker.
pub struct Ingest;

impl Protocol for Ingest {
    const NAME: &'static str = "ingest";
    type Request = Request;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Request {
    Head(Head),
    Append(Append),
    Train(Train),
}

/// Asks for the head of a stream's current generation, as the client's
/// head request in `forwarded` does: the stream of the path it names and
/// of its voucher's identity, in its voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Head {
    pub forwarded: Forwarded,
}

/// Appends to a stream, as the client's append in `forwarded` does: to
/// the stream of the path it names and of its voucher's identity, in its
/// voucher's topic.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Append {
    pub forwarded: Forwarded,
}

/// Asks the topic's log to train, as [`LogWrite::train`](log::LogWrite::train)
/// does, if it is due as [`Trainable::is_due`] says on the worker's own
/// numbers.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Train {
    pub topic: TopicId,
    pub trained: u64,
    pub sample: u64,
}

/// An append's outcome, with the topic's trainable bytes after it, or `None`
/// if they could not be read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Stored {
    pub appended: Appended,
    pub trainable: Option<Trainable>,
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

impl From<Train> for Request {
    fn from(train: Train) -> Self {
        Self::Train(train)
    }
}

impl Method<Ingest> for Head {
    type Response = Result<Option<log::Head>, HeadError>;
}

impl Method<Ingest> for Append {
    type Response = Result<Stored, AppendError>;
}

impl Method<Ingest> for Train {
    type Response = Result<Option<Trained>, TrainError>;
}

/// What answers the ingest protocol's methods.
pub trait Service {
    fn head(&mut self, request: Head) -> Result<Option<log::Head>, HeadError>;
    fn append(&mut self, request: Append) -> Result<Stored, AppendError>;
    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError>;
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
        Request::Train(request) => reply.answer(request, |request| service.train(request)),
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum LogError {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error("the topic's log is stopped for an archiving")]
    Stopped,
    #[error("storage failed: {0}")]
    Storage(String),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum HeadError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Unchecked(#[from] Unchecked),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum AppendError {
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Unchecked(#[from] Unchecked),
    #[error(transparent)]
    Corrupt(Corrupt),
    #[error("stub keeps {kept} bytes, not fewer than its line of {len}")]
    InvalidStub { kept: u64, len: u64 },
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum TrainError {
    #[error(transparent)]
    Log(#[from] LogError),
    /// The topic's entries made no dictionary, too few of them or too alike.
    #[error("{0}")]
    Refused(String),
    #[error("the topic's log is not due to train")]
    NotDue,
}
