//! The admin protocol between the admin CLI and the admin server, above the
//! message layer, over a Unix socket and without Noise.

mod client;
mod convert;
mod server;

use std::collections::BTreeMap;

pub use convert::Wire;

use taipe_core::log::{End, IdentityId, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Identity, OperationId, PublicKey, Refusal, Topic,
};
use taipe_proto::admin::v1::{self, end, failure};
use zeroize::Zeroizing;

use crate::message;

pub use client::{AdminClient, Event, SendError};
pub use server::{AdminServer, Reply};

/// Most topics, identities, allowances or audit records one answer holds;
/// with names capped at 128 bytes, a full page fits one message. An audit
/// page is bounded by [`AUDIT_PAGE_BYTES`] too.
pub const PAGE: usize = 200;

/// Most bytes of audit records one page holds, its first record aside.
pub const AUDIT_PAGE_BYTES: usize = 32 << 10;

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
    /// Adds an identity under a key pair the server makes, with a write
    /// topic, or first allowances, `list` or both, its topics by name; if
    /// `replace`, revoking the live identity of its name, if there is one.
    IssueIdentity {
        name: String,
        write_topic: Option<String>,
        allowances: BTreeMap<String, Capabilities>,
        list: bool,
        replace: bool,
    },
    /// Adds an identity holding `key`, as `IssueIdentity` does.
    GrantIdentity {
        name: String,
        key: PublicKey,
        write_topic: Option<String>,
        allowances: BTreeMap<String, Capabilities>,
        list: bool,
        replace: bool,
    },
    /// Sets the identity's capabilities on a topic, or with `None` gives it
    /// `list`.
    Allow {
        name: String,
        allowance: Option<(String, Capabilities)>,
    },
    /// Removes the identity's allowance of a topic, or with `None` takes
    /// `list`.
    Disallow {
        name: String,
        topic: Option<String>,
    },
    RevokeIdentity {
        name: String,
    },
    /// Lists the allowances of `identity` after the topic `after`, by
    /// topic id.
    ListAllowances {
        identity: IdentityId,
        after: Option<TopicId>,
    },
    /// Lists the identities after `after`, by id.
    ListIdentities {
        after: Option<IdentityId>,
    },
    /// Reads the audit records after the one numbered `after`.
    ReadAudit {
        after: u64,
    },
    BeginBackup,
    BeginArchiving {
        name: String,
    },
    /// Completes the archiving the connection holds, the topic's log having
    /// ended at `end`.
    CompleteArchiving {
        end: End,
    },
    BeginUnarchiving {
        name: String,
    },
    CompleteUnarchiving,
    BeginRestore,
    /// Applies `records` as recorded, in order, within a restore.
    Replay {
        records: Vec<Audited>,
    },
    /// Ends the replay of the restore the connection holds.
    EndReplay,
}

impl AdminRequest {
    /// Returns whether the request changes the registry other than by
    /// completing an operation.
    #[must_use]
    pub fn changes(&self) -> bool {
        matches!(
            self,
            Self::CreateTopic { .. }
                | Self::RenameTopic { .. }
                | Self::DeleteTopic { .. }
                | Self::IssueIdentity { .. }
                | Self::GrantIdentity { .. }
                | Self::Allow { .. }
                | Self::Disallow { .. }
                | Self::RevokeIdentity { .. }
        )
    }
}

/// What a request that was carried out answers.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AdminAnswer {
    Topic(Topic),
    Topics(Listed<Topic>),
    Issued(Issued),
    Granted(Granted),
    /// An identity, its allowances left out on the wire.
    Identity(Identity),
    /// Identities, their allowances left out on the wire.
    Identities(Listed<Identity>),
    Allowances(Listed<(TopicId, Capabilities)>),
    Audit(Listed<Audited>),
    Begun(Begun),
    /// The `seq` of the last record a replay applied, or of the last change
    /// applied when the replay ends.
    Replayed {
        last: u64,
    },
}

/// The operation a request began.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Begun {
    pub operation: OperationId,
    /// The topic archived or unarchived.
    pub topic: Option<TopicId>,
    /// For an unarchiving, where the topic's log ended when it was archived.
    pub archived_end: Option<End>,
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
    Granted(Granted),
    Identity(Identity),
    Identities(Listed<Identity>),
    Allowances(Listed<(TopicId, Capabilities)>),
    Audit(Listed<Audited>),
    Begun(Begun),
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

impl Listed<Audited> {
    /// Returns the first records of `records` that one audit page holds: at
    /// most [`PAGE`], and past the first none that would take their encoded
    /// length past [`AUDIT_PAGE_BYTES`]; and whether any was left out.
    pub fn audit_page(records: impl IntoIterator<Item = Audited>) -> Self {
        let (mut items, mut bytes) = (Vec::new(), 0);
        for record in records {
            let length = prost::Message::encoded_len(&record.clone().into_wire());
            if items.len() == PAGE || (!items.is_empty() && bytes + length > AUDIT_PAGE_BYTES) {
                return Self { items, more: true };
            }
            bytes += length;
            items.push(record);
        }
        Self { items, more: false }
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

/// An identity added for a key pair made on the client host.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Granted {
    pub identity: Identity,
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
    /// The request does not fit the operation in progress or the server's
    /// mode; `None` for a reason this build does not know.
    #[error("refused: {}", .0.map_or_else(|| "for a reason this build does not know".to_owned(), |refusal| refusal.to_string()))]
    Operation(Option<OperationRefusal>),
}

/// Why a request does not fit the operation in progress or the server's
/// mode.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum OperationRefusal {
    #[error("the connection already holds an operation")]
    InProgress,
    #[error("the connection holds no operation the request belongs to")]
    NoOperation,
    #[error("no change but the one that completes it is taken within an operation")]
    ChangeInOperation,
    #[error("the server runs in restore mode, which takes no other operation and no change")]
    RestoreMode,
    #[error("a restore needs the server in restore mode")]
    NotRestoreMode,
}

impl OperationRefusal {
    fn into_wire(self) -> v1::OperationRefusal {
        match self {
            Self::InProgress => v1::OperationRefusal::InProgress,
            Self::NoOperation => v1::OperationRefusal::NoOperation,
            Self::ChangeInOperation => v1::OperationRefusal::ChangeInOperation,
            Self::RestoreMode => v1::OperationRefusal::RestoreMode,
            Self::NotRestoreMode => v1::OperationRefusal::NotRestoreMode,
        }
    }

    fn from_wire(refusal: i32) -> Option<Self> {
        Some(match v1::OperationRefusal::try_from(refusal) {
            Ok(v1::OperationRefusal::InProgress) => Self::InProgress,
            Ok(v1::OperationRefusal::NoOperation) => Self::NoOperation,
            Ok(v1::OperationRefusal::ChangeInOperation) => Self::ChangeInOperation,
            Ok(v1::OperationRefusal::RestoreMode) => Self::RestoreMode,
            Ok(v1::OperationRefusal::NotRestoreMode) => Self::NotRestoreMode,
            Ok(v1::OperationRefusal::Unspecified) | Err(_) => return None,
        })
    }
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
    /// The server serves another connection.
    Busy,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unspecified => "for a reason this build does not know",
            Self::Done => "done",
            Self::Shutdown => "shutting down",
            Self::Protocol => "the protocol was broken",
            Self::Idle => "idle for too long",
            Self::Busy => "the server serves another connection",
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
    #[error("capabilities are given with no topic")]
    CapabilitiesWithoutTopic,
    #[error("a topic is named twice")]
    TopicRepeated,
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's method")]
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
        let mut operation = None;
        let (reason, refusal, detail) = match failure {
            Failure::Unspecified => (failure::Reason::Unspecified, None, String::new()),
            Failure::Unavailable => (failure::Reason::Unavailable, None, String::new()),
            Failure::Unsupported => (failure::Reason::Unsupported, None, String::new()),
            Failure::Invalid(detail) => (failure::Reason::Invalid, None, detail),
            Failure::Refused(refusal) => (failure::Reason::Refused, refusal, String::new()),
            Failure::Operation(refusal) => {
                operation = refusal;
                (failure::Reason::Operation, None, String::new())
            }
        };
        Self {
            reason: reason.into(),
            refusal: refusal.map_or(v1::Refusal::Unspecified.into(), Wire::into_wire),
            detail,
            operation_refusal: operation
                .map_or(
                    v1::OperationRefusal::Unspecified,
                    OperationRefusal::into_wire,
                )
                .into(),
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
            Ok(failure::Reason::Operation) => {
                Self::Operation(OperationRefusal::from_wire(failure.operation_refusal))
            }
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
            Reason::Busy => end::Reason::Busy,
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
            Ok(end::Reason::Busy) => Self::Busy,
            Ok(end::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}
