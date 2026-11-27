//! The backup socket's protocol between the admin CLI and the backup
//! server, above the message layer, over a Unix socket and without Noise.
//! It shares the admin protocol's request layer, ends and violations, and
//! carries a backup's records as a header and data messages.

mod client;
mod record;
mod server;

use taipe_core::log::section::Section;
use taipe_core::log::{End, Lsn, TopicId};
use taipe_core::registry::OperationId;
use taipe_proto::backup::v1::{self, backup_request, backup_response, failure};

use crate::admin::{Violation, Wire};

pub use client::{BackupClient, Event};
pub use server::{BackupServer, Reply};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum BackupRequest {
    ReadEnd {
        topic: TopicId,
    },
    /// Reads the entries after `after` up to `upto`.
    ReadSection {
        topic: TopicId,
        after: Lsn,
        upto: Lsn,
    },
    /// Stores the section `section` starts, whose records follow it.
    StoreSection {
        section: Section,
    },
    FinishRestore,
}

/// What a request that was carried out answers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum BackupAnswer {
    End(End),
    /// Follows a read's records: the LSN of the last entry they reach.
    Read {
        stopped: Lsn,
    },
    Stored,
    Finished,
}

/// Why a request was not carried out.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum Failure {
    /// Reason of a newer server that this build does not know.
    #[error("failed for a reason this build does not know")]
    Unspecified,
    #[error(
        "the backup server cannot reach its storage or the ingest worker did not answer, which \
         a retry may fix, or the topic was unarchived without its log, which it will not; see \
         the server's reports"
    )]
    Unavailable,
    #[error("the backup server does not know this request")]
    Unsupported,
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("no operation in progress has this id, or it does not admit the request")]
    NoSuchOperation,
    #[error("the log has not stopped for the archiving yet")]
    EndPending,
    /// The ingest worker refused a batch of the section, as the text states.
    #[error("the section was refused: {0}")]
    Refused(String),
}

impl Wire for Section {
    type Message = v1::Section;

    fn into_wire(self) -> v1::Section {
        v1::Section {
            topic: self.topic.into_wire(),
            end: Some(self.end.into_wire()),
        }
    }

    fn from_wire(section: v1::Section) -> Result<Self, Violation> {
        Ok(Self {
            topic: Wire::from_wire(section.topic)?,
            end: Wire::from_required(section.end, "end")?,
        })
    }
}

impl BackupRequest {
    fn into_wire(self, id: u64, operation: OperationId) -> v1::BackupRequest {
        let body = match self {
            Self::ReadEnd { topic } => backup_request::Body::ReadEnd(v1::ReadEnd {
                topic: topic.into_wire(),
            }),
            Self::ReadSection { topic, after, upto } => {
                backup_request::Body::ReadSection(v1::ReadSection {
                    topic: topic.into_wire(),
                    after: after.0,
                    upto: upto.0,
                })
            }
            Self::StoreSection { section } => {
                backup_request::Body::StoreSection(v1::StoreSection {
                    section: Some(section.into_wire()),
                })
            }
            Self::FinishRestore => backup_request::Body::FinishRestore(v1::FinishRestore {}),
        };
        v1::BackupRequest {
            id,
            operation: operation.0.into_wire(),
            body: Some(body),
        }
    }

    fn from_wire(body: backup_request::Body) -> Result<Self, Violation> {
        Ok(match body {
            backup_request::Body::ReadEnd(read) => Self::ReadEnd {
                topic: Wire::from_wire(read.topic)?,
            },
            backup_request::Body::ReadSection(read) => Self::ReadSection {
                topic: Wire::from_wire(read.topic)?,
                after: Lsn(read.after),
                upto: Lsn(read.upto),
            },
            backup_request::Body::StoreSection(store) => Self::StoreSection {
                section: Wire::from_required(store.section, "section")?,
            },
            backup_request::Body::FinishRestore(v1::FinishRestore {}) => Self::FinishRestore,
        })
    }
}

impl BackupAnswer {
    fn into_wire(self) -> backup_response::Body {
        match self {
            Self::End(end) => backup_response::Body::End(end.into_wire()),
            Self::Read { stopped } => backup_response::Body::Read(v1::Read { stopped: stopped.0 }),
            Self::Stored => backup_response::Body::Stored(v1::Stored {}),
            Self::Finished => backup_response::Body::Finished(v1::Finished {}),
        }
    }
}

impl From<Failure> for v1::Failure {
    fn from(failure: Failure) -> Self {
        let (reason, detail) = match failure {
            Failure::Unspecified => (failure::Reason::Unspecified, String::new()),
            Failure::Unavailable => (failure::Reason::Unavailable, String::new()),
            Failure::Unsupported => (failure::Reason::Unsupported, String::new()),
            Failure::Invalid(detail) => (failure::Reason::Invalid, detail),
            Failure::NoSuchOperation => (failure::Reason::NoSuchOperation, String::new()),
            Failure::EndPending => (failure::Reason::EndPending, String::new()),
            Failure::Refused(detail) => (failure::Reason::Refused, detail),
        };
        Self {
            reason: reason.into(),
            detail,
        }
    }
}

impl From<v1::Failure> for Failure {
    fn from(failure: v1::Failure) -> Self {
        match failure::Reason::try_from(failure.reason) {
            Ok(failure::Reason::Unavailable) => Self::Unavailable,
            Ok(failure::Reason::Unsupported) => Self::Unsupported,
            Ok(failure::Reason::Invalid) => Self::Invalid(failure.detail),
            Ok(failure::Reason::NoSuchOperation) => Self::NoSuchOperation,
            Ok(failure::Reason::EndPending) => Self::EndPending,
            Ok(failure::Reason::Refused) => Self::Refused(failure.detail),
            Ok(failure::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}
