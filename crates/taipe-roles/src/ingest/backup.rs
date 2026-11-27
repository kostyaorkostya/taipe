//! The backup channel: the backup server's calls to the ingest worker, which
//! store the sections of a restore or an unarchiving, finish a restore and
//! train the logs they store.

use serde::{Deserialize, Serialize};
use taipe_core::log::section::{self, Section};
use taipe_core::log::{StorageError, Trainable, Trained};
use taipe_core::registry::OperationId;
use taipe_ipc::{Method, Protocol, Reply, Sent};

use super::{Train, TrainError};

/// The channel between the backup server and the ingest worker.
pub struct Backup;

impl Protocol for Backup {
    const NAME: &'static str = "backup";
    type Request = Request;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Request {
    Store(Store),
    Finish(Finish),
    Train(Train),
}

/// Stores entries of a section for `operation`, after those of the call
/// before it on the channel. A store that fails ends the section it
/// continues.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Store {
    pub operation: OperationId,
    /// The section's topic and end, as its start record names them, in the
    /// section's first call. That call makes an unarchiving's staged log
    /// anew, and creates a restore's log, refused if the topic has one.
    pub opens: Option<Section>,
    pub entries: Vec<section::Entry>,
    /// Whether the call is the section's last, after which the log must end
    /// at the section's end.
    pub ends: bool,
}

/// Finishes the restore `operation`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Finish {
    pub operation: OperationId,
}

/// How the worker answers a store it ran: with the trainable bytes of the
/// log it stored into, or `None` if they could not be read, and at the
/// section's last call, how the section ended.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Stored {
    pub trainable: Option<Trainable>,
    pub ended: Option<Ended>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Ended {
    /// A restore's section is stored in its topic's log, to its end.
    Restored,
    /// An unarchiving's log is in place as its topic's log.
    InPlace,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum BackupError {
    /// The call failed a check of the worker's, for the reason given.
    #[error("{0}")]
    Refused(String),
    #[error("storage failed: {0}")]
    Storage(String),
}

impl From<StorageError> for BackupError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error.to_string())
    }
}

impl From<section::RestoreError> for BackupError {
    fn from(error: section::RestoreError) -> Self {
        match error {
            section::RestoreError::Storage(error) => error.into(),
            refused => Self::Refused(refused.to_string()),
        }
    }
}

impl From<Store> for Request {
    fn from(store: Store) -> Self {
        Self::Store(store)
    }
}

impl From<Finish> for Request {
    fn from(finish: Finish) -> Self {
        Self::Finish(finish)
    }
}

impl From<Train> for Request {
    fn from(train: Train) -> Self {
        Self::Train(train)
    }
}

impl Method<Backup> for Store {
    type Response = Result<Stored, BackupError>;
}

impl Method<Backup> for Finish {
    /// `Ok` once the restore is finished, now or before.
    type Response = Result<(), BackupError>;
}

impl Method<Backup> for Train {
    type Response = Result<Option<Trained>, TrainError>;
}

/// What answers the backup protocol's methods.
pub trait Service {
    fn store(&mut self, request: Store) -> Result<Stored, BackupError>;
    fn finish(&mut self, request: Finish) -> Result<(), BackupError>;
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
    reply: Reply<'a, Backup>,
) -> Result<Sent<'a>, taipe_ipc::Error> {
    match request {
        Request::Store(request) => reply.answer(request, |request| service.store(request)),
        Request::Finish(request) => reply.answer(request, |request| service.finish(request)),
        Request::Train(request) => reply.answer(request, |request| service.train(request)),
    }
}
