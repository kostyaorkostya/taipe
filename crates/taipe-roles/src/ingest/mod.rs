//! Ingest: the ingest front passes collectors' requests to the ingest
//! worker, which owns every topic's log.

pub mod backup;
pub mod front;
mod schedule;
mod train;
mod worker;

pub(crate) use train::Training;

use serde::{Deserialize, Serialize};
use taipe_core::log::{TopicId, Trainable, Trained};
use taipe_ipc::{Method, Protocol, Reply, Sent};
use taipe_wire::auth::{Authenticated, DenialVoucher, FenceVoucher, Forwarded};

use crate::Unchecked;

pub use worker::{
    BackupShare, BackupShareError, Channels, Config, Peer, RestoreMarker, Restoring, ServeError,
    Serving, Synced, Taken, Worker,
};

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
    Deny(Deny),
    Fence(Fence),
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

/// Asks the topic's log to train, as [`LogWrite::train`](taipe_core::log::LogWrite::train)
/// does, if it is due as [`Trainable::is_due`] says on the worker's own
/// numbers.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Train {
    pub topic: TopicId,
    pub trained: u64,
    pub sample: u64,
}

/// Asks for the answer `DENIED` to the client's request in `denied`, which
/// its ACL server denied.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Deny {
    pub denied: Forwarded<DenialVoucher>,
}

/// Asks for the `End` with `FENCED` of the connection that `voucher`
/// names.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Fence {
    pub voucher: FenceVoucher,
}

/// How the worker answers a head or an append it ran.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Answered {
    /// With a response MAC'd for the client.
    Authenticated(Authenticated),
    /// With `DENIED` MAC'd for the client, as the topic is gone; the front
    /// ends the connection after it.
    Denied(Authenticated),
    /// With `UNAVAILABLE`, which the front sends without a `Mac`: storage
    /// failed, or the topic's log is stopped for an archiving.
    Unavailable,
}

/// How the worker answers an append, with the topic's trainable bytes
/// after it, or `None` if the append stored nothing or they could not be
/// read.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Stored {
    pub answered: Answered,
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

impl From<Deny> for Request {
    fn from(deny: Deny) -> Self {
        Self::Deny(deny)
    }
}

impl From<Fence> for Request {
    fn from(fence: Fence) -> Self {
        Self::Fence(fence)
    }
}

impl Method<Ingest> for Head {
    type Response = Result<Answered, Unchecked>;
}

impl Method<Ingest> for Append {
    type Response = Result<Stored, Unchecked>;
}

impl Method<Ingest> for Train {
    type Response = Result<Option<Trained>, TrainError>;
}

impl Method<Ingest> for Deny {
    /// `DENIED`, MAC'd for the client, after which the front ends the
    /// connection; `None` if the request failed a check.
    type Response = Option<Authenticated>;
}

impl Method<Ingest> for Fence {
    /// The `End` with `FENCED`, MAC'd for the fenced connection's client;
    /// `None` if the voucher's tag does not verify.
    type Response = Option<Authenticated>;
}

/// What answers the ingest protocol's methods.
pub trait Service {
    fn head(&mut self, request: Head) -> Result<Answered, Unchecked>;
    fn append(&mut self, request: Append) -> Result<Stored, Unchecked>;
    fn train(&mut self, request: Train) -> Result<Option<Trained>, TrainError>;
    fn deny(&mut self, request: Deny) -> Option<Authenticated>;
    fn fence(&mut self, request: Fence) -> Option<Authenticated>;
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
        Request::Deny(request) => reply.answer(request, |request| service.deny(request)),
        Request::Fence(request) => reply.answer(request, |request| service.fence(request)),
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum LogError {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error("the topic's log is stopped for an archiving")]
    Stopped,
    #[error("the unarchived topic has no log")]
    Stranded,
    #[error("storage failed: {0}")]
    Storage(String),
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
