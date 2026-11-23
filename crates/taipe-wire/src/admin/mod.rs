//! The admin protocol between the admin CLI and the admin server, above the
//! message layer, over a Unix socket and without Noise.

mod client;
mod convert;
mod server;

pub use convert::Wire;

use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Audited, Capabilities, Identity, PublicKey, Refusal, Topic};
use taipe_proto::admin::v1::{self, end, failure};
use zeroize::Zeroizing;

use crate::message;

pub use client::{AdminClient, Event, SendError};
pub use server::{AdminServer, Reply};

/// Most topics, identities or audit records one answer holds; with names
/// capped at 128 bytes, a full page fits one message.
pub const PAGE: usize = 200;

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AdminRequest {
    CreateTopic {
        name: String,
    },
    RenameTopic {
        name: String,
        new_name: String,
    },
    DeleteTopic {
        name: String,
    },
    /// Lists the topics after `after`, by id.
    ListTopics {
        after: Option<TopicId>,
    },
    IssueIdentity {
        name: String,
        capabilities: Capabilities,
        topic: Option<String>,
    },
    GrantIdentity {
        name: String,
        key: PublicKey,
        capabilities: Capabilities,
        topic: Option<String>,
    },
    SetCapabilities {
        name: String,
        capabilities: Capabilities,
    },
    RevokeIdentity {
        name: String,
    },
    /// Lists the identities after `after`, by id.
    ListIdentities {
        after: Option<IdentityId>,
    },
    /// Reads the audit records after the one numbered `after`.
    ReadAudit {
        after: u64,
    },
}

/// What a request that was carried out answers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AdminAnswer {
    Topic(Topic),
    Topics(Listed<Topic>),
    Issued(Issued),
    Identity(Identity),
    Identities(Listed<Identity>),
    Audit(Listed<Audited>),
}

/// Takes the value each kind of answer holds, giving back an answer of
/// another kind.
macro_rules! answer_holds {
    ($($kind:ident($held:ty)),* $(,)?) => {$(
        impl TryFrom<AdminAnswer> for $held {
            type Error = AdminAnswer;

            fn try_from(answer: AdminAnswer) -> Result<Self, AdminAnswer> {
                match answer {
                    AdminAnswer::$kind(held) => Ok(held),
                    other => Err(other),
                }
            }
        }
    )*};
}

answer_holds!(
    Topic(Topic),
    Topics(Listed<Topic>),
    Issued(Issued),
    Identity(Identity),
    Identities(Listed<Identity>),
    Audit(Listed<Audited>),
);

/// One page of a list, and whether more follows its last item.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Listed<T> {
    pub items: Vec<T>,
    pub more: bool,
}

impl<T> Listed<T> {
    /// Returns the first [`PAGE`] of `items`, and whether more follow.
    pub fn first(items: impl IntoIterator<Item = T>) -> Self {
        let mut items: Vec<T> = items.into_iter().take(PAGE + 1).collect();
        let more = items.len() > PAGE;
        items.truncate(PAGE);
        Self { items, more }
    }
}

/// An identity the server made with its key pair, whose private key it did
/// not keep.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Issued {
    pub identity: Identity,
    pub private_key: Zeroizing<[u8; 32]>,
    /// The server's static public key, which the client pins.
    pub server_key: [u8; 32],
}

/// Why a request was not carried out.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum Failure {
    /// Reason of a newer server that this build does not know.
    #[error("failed for a reason this build does not know")]
    Unspecified,
    #[error("the admin server cannot reach its database; try again")]
    Unavailable,
    #[error("the admin server does not know this request")]
    Unsupported,
    /// The request is malformed as the text states.
    #[error("invalid request: {0}")]
    Invalid(String),
    /// The registry refuses the change; `None` for a refusal this build does
    /// not know.
    #[error("refused: {}", .0.map_or_else(|| "for a reason this build does not know".to_owned(), |refusal| refusal.to_string()))]
    Refused(Option<Refusal>),
}

/// Why a side ended the connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reason {
    /// Reason of a newer peer that this build does not know.
    Unspecified,
    Done,
    Shutdown,
    Protocol,
    Idle,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unspecified => "for a reason this build does not know",
            Self::Done => "done",
            Self::Shutdown => "shutting down",
            Self::Protocol => "the protocol was broken",
            Self::Idle => "idle for too long",
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Message(#[from] message::Error),
    #[error("the stream ended without an end message")]
    Truncated,
    #[error("the peer broke the protocol: {0}")]
    Violation(#[from] Violation),
}

#[derive(Debug, thiserror::Error)]
pub enum Violation {
    #[error("a message has no body this build knows")]
    UnknownBody,
    #[error("request {id} does not follow request {last}")]
    IdNotIncreasing { id: u64, last: u64 },
    #[error("an id is not 16 bytes")]
    IdLength,
    #[error("a key is not 32 bytes")]
    KeyLength,
    #[error("a digest is not 32 bytes")]
    DigestLength,
    #[error("a required field is missing: {0}")]
    Missing(&'static str),
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's kind")]
    WrongKind { id: u64 },
    #[error("a record of {length} bytes is longer than {bound}")]
    RecordTooLong { length: u64, bound: u64 },
    #[error("data goes past its record's length")]
    DataPastRecord,
    #[error("data comes outside a record")]
    DataOutsideRecord,
    #[error("a record or a message comes where it may not")]
    RecordOutOfPlace,
}

impl From<Failure> for v1::Failure {
    fn from(failure: Failure) -> Self {
        let (reason, refusal, detail) = match failure {
            Failure::Unspecified => (failure::Reason::Unspecified, None, String::new()),
            Failure::Unavailable => (failure::Reason::Unavailable, None, String::new()),
            Failure::Unsupported => (failure::Reason::Unsupported, None, String::new()),
            Failure::Invalid(detail) => (failure::Reason::Invalid, None, detail),
            Failure::Refused(refusal) => (failure::Reason::Refused, refusal, String::new()),
        };
        Self {
            reason: reason.into(),
            refusal: refusal.map_or(v1::Refusal::Unspecified.into(), Wire::into_wire),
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
            Ok(failure::Reason::Refused) => Self::Refused(Wire::from_wire(failure.refusal).ok()),
            Ok(failure::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}

impl From<Reason> for v1::End {
    fn from(reason: Reason) -> Self {
        let reason = match reason {
            Reason::Unspecified => end::Reason::Unspecified,
            Reason::Done => end::Reason::Done,
            Reason::Shutdown => end::Reason::Shutdown,
            Reason::Protocol => end::Reason::Protocol,
            Reason::Idle => end::Reason::Idle,
        };
        Self {
            reason: reason.into(),
        }
    }
}

impl From<v1::End> for Reason {
    fn from(end: v1::End) -> Self {
        match end::Reason::try_from(end.reason) {
            Ok(end::Reason::Done) => Self::Done,
            Ok(end::Reason::Shutdown) => Self::Shutdown,
            Ok(end::Reason::Protocol) => Self::Protocol,
            Ok(end::Reason::Idle) => Self::Idle,
            Ok(end::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}
