//! The admin protocol between the admin CLI and the admin server, above the
//! message layer, over a Unix socket and without Noise.

mod client;
mod server;

use taipe_core::index::Timestamp;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Audited, Capabilities, Change, Identity, PublicKey, Refusal, Topic};
use taipe_proto::admin::v1::{self, admin_request, admin_response, change, end, failure};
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
    #[error("a required field is missing: {0}")]
    Missing(&'static str),
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's kind")]
    WrongKind { id: u64 },
}

impl AdminRequest {
    pub(crate) fn into_wire(self) -> admin_request::Body {
        let topic = |topic: Option<String>| topic.unwrap_or_default();
        match self {
            Self::CreateTopic { name } => {
                admin_request::Body::CreateTopic(v1::CreateTopic { name })
            }
            Self::RenameTopic { name, new_name } => {
                admin_request::Body::RenameTopic(v1::RenameTopic { name, new_name })
            }
            Self::DeleteTopic { name } => {
                admin_request::Body::DeleteTopic(v1::DeleteTopic { name })
            }
            Self::ListTopics { after } => admin_request::Body::ListTopics(v1::ListTopics {
                after: after.map(|id| id.0.to_vec().into()).unwrap_or_default(),
            }),
            Self::IssueIdentity {
                name,
                capabilities,
                topic: named,
            } => admin_request::Body::IssueIdentity(v1::IssueIdentity {
                name,
                capabilities: Some(capabilities_to_wire(capabilities)),
                topic: topic(named),
            }),
            Self::GrantIdentity {
                name,
                key,
                capabilities,
                topic: named,
            } => admin_request::Body::GrantIdentity(v1::GrantIdentity {
                name,
                public_key: key.0.to_vec().into(),
                capabilities: Some(capabilities_to_wire(capabilities)),
                topic: topic(named),
            }),
            Self::SetCapabilities { name, capabilities } => {
                admin_request::Body::SetCapabilities(v1::SetCapabilities {
                    name,
                    capabilities: Some(capabilities_to_wire(capabilities)),
                })
            }
            Self::RevokeIdentity { name } => {
                admin_request::Body::RevokeIdentity(v1::RevokeIdentity { name })
            }
            Self::ListIdentities { after } => {
                admin_request::Body::ListIdentities(v1::ListIdentities {
                    after: after.map(|id| id.0.to_vec().into()).unwrap_or_default(),
                })
            }
            Self::ReadAudit { after } => admin_request::Body::ReadAudit(v1::ReadAudit { after }),
        }
    }

    pub(crate) fn from_wire(body: admin_request::Body) -> Result<Self, Violation> {
        let topic = |topic: String| (!topic.is_empty()).then_some(topic);
        let capabilities = |capabilities: Option<v1::Capabilities>| {
            capabilities
                .map(capabilities_from_wire)
                .ok_or(Violation::Missing("capabilities"))
        };
        Ok(match body {
            admin_request::Body::CreateTopic(create) => Self::CreateTopic { name: create.name },
            admin_request::Body::RenameTopic(rename) => Self::RenameTopic {
                name: rename.name,
                new_name: rename.new_name,
            },
            admin_request::Body::DeleteTopic(delete) => Self::DeleteTopic { name: delete.name },
            admin_request::Body::ListTopics(list) => Self::ListTopics {
                after: optional_id(&list.after)?.map(TopicId),
            },
            admin_request::Body::IssueIdentity(issue) => Self::IssueIdentity {
                name: issue.name,
                capabilities: capabilities(issue.capabilities)?,
                topic: topic(issue.topic),
            },
            admin_request::Body::GrantIdentity(grant) => Self::GrantIdentity {
                name: grant.name,
                key: PublicKey(key(&grant.public_key)?),
                capabilities: capabilities(grant.capabilities)?,
                topic: topic(grant.topic),
            },
            admin_request::Body::SetCapabilities(set) => Self::SetCapabilities {
                name: set.name,
                capabilities: capabilities(set.capabilities)?,
            },
            admin_request::Body::RevokeIdentity(revoke) => {
                Self::RevokeIdentity { name: revoke.name }
            }
            admin_request::Body::ListIdentities(list) => Self::ListIdentities {
                after: optional_id(&list.after)?.map(IdentityId),
            },
            admin_request::Body::ReadAudit(read) => Self::ReadAudit { after: read.after },
        })
    }
}

impl AdminAnswer {
    pub(crate) fn into_wire(self) -> admin_response::Body {
        match self {
            Self::Topic(topic) => admin_response::Body::Topic(topic_to_wire(topic)),
            Self::Topics(listed) => admin_response::Body::Topics(v1::TopicPage {
                topics: listed.items.into_iter().map(topic_to_wire).collect(),
                more: listed.more,
            }),
            Self::Issued(issued) => admin_response::Body::Issued(v1::IssuedIdentity {
                identity: Some(identity_to_wire(issued.identity)),
                private_key: issued.private_key.to_vec().into(),
                server_key: issued.server_key.to_vec().into(),
            }),
            Self::Identity(identity) => admin_response::Body::Identity(identity_to_wire(identity)),
            Self::Identities(listed) => admin_response::Body::Identities(v1::IdentityPage {
                identities: listed.items.into_iter().map(identity_to_wire).collect(),
                more: listed.more,
            }),
            Self::Audit(listed) => admin_response::Body::Audit(v1::AuditPage {
                records: listed.items.into_iter().map(audited_to_wire).collect(),
                more: listed.more,
            }),
        }
    }

    pub(crate) fn from_wire(
        body: admin_response::Body,
    ) -> Result<Result<Self, Failure>, Violation> {
        Ok(Ok(match body {
            admin_response::Body::Failure(failure) => return Ok(Err(failure.into())),
            admin_response::Body::Topic(topic) => Self::Topic(topic_from_wire(topic)?),
            admin_response::Body::Topics(page) => Self::Topics(Listed {
                items: page
                    .topics
                    .into_iter()
                    .map(topic_from_wire)
                    .collect::<Result<_, _>>()?,
                more: page.more,
            }),
            admin_response::Body::Issued(issued) => Self::Issued(Issued {
                identity: identity_from_wire(
                    issued.identity.ok_or(Violation::Missing("identity"))?,
                )?,
                private_key: Zeroizing::new(key(&issued.private_key)?),
                server_key: key(&issued.server_key)?,
            }),
            admin_response::Body::Identity(identity) => {
                Self::Identity(identity_from_wire(identity)?)
            }
            admin_response::Body::Identities(page) => Self::Identities(Listed {
                items: page
                    .identities
                    .into_iter()
                    .map(identity_from_wire)
                    .collect::<Result<_, _>>()?,
                more: page.more,
            }),
            admin_response::Body::Audit(page) => Self::Audit(Listed {
                items: page
                    .records
                    .into_iter()
                    .map(audited_from_wire)
                    .collect::<Result<_, _>>()?,
                more: page.more,
            }),
        }))
    }
}

fn id(bytes: &[u8]) -> Result<[u8; 16], Violation> {
    bytes.try_into().map_err(|_| Violation::IdLength)
}

fn optional_id(bytes: &[u8]) -> Result<Option<[u8; 16]>, Violation> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        id(bytes).map(Some)
    }
}

fn key(bytes: &[u8]) -> Result<[u8; 32], Violation> {
    bytes.try_into().map_err(|_| Violation::KeyLength)
}

fn capabilities_to_wire(capabilities: Capabilities) -> v1::Capabilities {
    v1::Capabilities {
        read: capabilities.read,
        search: capabilities.search,
        write: capabilities.write,
        admin: capabilities.admin,
    }
}

fn capabilities_from_wire(capabilities: v1::Capabilities) -> Capabilities {
    Capabilities {
        read: capabilities.read,
        search: capabilities.search,
        write: capabilities.write,
        admin: capabilities.admin,
    }
}

fn topic_to_wire(topic: Topic) -> v1::Topic {
    v1::Topic {
        id: topic.id.0.to_vec().into(),
        name: topic.name,
        deleted: topic.deleted,
    }
}

fn topic_from_wire(topic: v1::Topic) -> Result<Topic, Violation> {
    Ok(Topic {
        id: TopicId(id(&topic.id)?),
        name: topic.name,
        deleted: topic.deleted,
    })
}

fn identity_to_wire(identity: Identity) -> v1::Identity {
    v1::Identity {
        id: identity.id.0.to_vec().into(),
        name: identity.name,
        public_key: identity.key.0.to_vec().into(),
        capabilities: Some(capabilities_to_wire(identity.capabilities)),
        topic: identity
            .topic
            .map(|topic| topic.0.to_vec().into())
            .unwrap_or_default(),
        revoked: identity.revoked,
    }
}

fn identity_from_wire(identity: v1::Identity) -> Result<Identity, Violation> {
    Ok(Identity {
        id: IdentityId(id(&identity.id)?),
        name: identity.name,
        key: PublicKey(key(&identity.public_key)?),
        capabilities: capabilities_from_wire(
            identity
                .capabilities
                .ok_or(Violation::Missing("capabilities"))?,
        ),
        topic: optional_id(&identity.topic)?.map(TopicId),
        revoked: identity.revoked,
    })
}

fn audited_to_wire(audited: Audited) -> v1::AuditRecord {
    let body = match audited.change {
        Change::CreateTopic { id, name } => change::Body::TopicCreated(v1::TopicCreated {
            id: id.0.to_vec().into(),
            name,
        }),
        Change::RenameTopic { id, name } => change::Body::TopicRenamed(v1::TopicRenamed {
            id: id.0.to_vec().into(),
            name,
        }),
        Change::DeleteTopic { id } => change::Body::TopicDeleted(v1::TopicDeleted {
            id: id.0.to_vec().into(),
        }),
        Change::AddIdentity {
            id,
            name,
            key,
            capabilities,
            topic,
        } => change::Body::IdentityAdded(v1::IdentityAdded {
            id: id.0.to_vec().into(),
            name,
            public_key: key.0.to_vec().into(),
            capabilities: Some(capabilities_to_wire(capabilities)),
            topic: topic
                .map(|topic| topic.0.to_vec().into())
                .unwrap_or_default(),
        }),
        Change::SetCapabilities { id, capabilities } => {
            change::Body::CapabilitiesSet(v1::CapabilitiesSet {
                id: id.0.to_vec().into(),
                capabilities: Some(capabilities_to_wire(capabilities)),
            })
        }
        Change::RevokeIdentity { id } => change::Body::IdentityRevoked(v1::IdentityRevoked {
            id: id.0.to_vec().into(),
        }),
    };
    v1::AuditRecord {
        seq: audited.seq,
        at_ms: audited.at.0,
        uid: audited.uid,
        change: Some(v1::Change { body: Some(body) }),
    }
}

fn audited_from_wire(record: v1::AuditRecord) -> Result<Audited, Violation> {
    let body = record
        .change
        .and_then(|change| change.body)
        .ok_or(Violation::Missing("change"))?;
    let capabilities = |capabilities: Option<v1::Capabilities>| {
        capabilities
            .map(capabilities_from_wire)
            .ok_or(Violation::Missing("capabilities"))
    };
    let change = match body {
        change::Body::TopicCreated(created) => Change::CreateTopic {
            id: TopicId(id(&created.id)?),
            name: created.name,
        },
        change::Body::TopicRenamed(renamed) => Change::RenameTopic {
            id: TopicId(id(&renamed.id)?),
            name: renamed.name,
        },
        change::Body::TopicDeleted(deleted) => Change::DeleteTopic {
            id: TopicId(id(&deleted.id)?),
        },
        change::Body::IdentityAdded(added) => Change::AddIdentity {
            id: IdentityId(id(&added.id)?),
            name: added.name,
            key: PublicKey(key(&added.public_key)?),
            capabilities: capabilities(added.capabilities)?,
            topic: optional_id(&added.topic)?.map(TopicId),
        },
        change::Body::CapabilitiesSet(set) => Change::SetCapabilities {
            id: IdentityId(id(&set.id)?),
            capabilities: capabilities(set.capabilities)?,
        },
        change::Body::IdentityRevoked(revoked) => Change::RevokeIdentity {
            id: IdentityId(id(&revoked.id)?),
        },
    };
    Ok(Audited {
        seq: record.seq,
        at: Timestamp(record.at_ms),
        uid: record.uid,
        change,
    })
}

fn refusal_to_wire(refusal: Refusal) -> v1::Refusal {
    match refusal {
        Refusal::EmptyName => v1::Refusal::EmptyName,
        Refusal::NameTooLong => v1::Refusal::NameTooLong,
        Refusal::TopicNameTaken => v1::Refusal::TopicNameTaken,
        Refusal::UnknownTopic => v1::Refusal::UnknownTopic,
        Refusal::TopicExists => v1::Refusal::TopicExists,
        Refusal::TopicDeleted => v1::Refusal::TopicDeleted,
        Refusal::IdentityNameTaken => v1::Refusal::IdentityNameTaken,
        Refusal::KeyTaken => v1::Refusal::KeyTaken,
        Refusal::IdentityExists => v1::Refusal::IdentityExists,
        Refusal::SmallOrderKey => v1::Refusal::SmallOrderKey,
        Refusal::UnknownIdentity => v1::Refusal::UnknownIdentity,
        Refusal::IdentityRevoked => v1::Refusal::IdentityRevoked,
        Refusal::NoCapabilities => v1::Refusal::NoCapabilities,
        Refusal::TopicRequired => v1::Refusal::TopicRequired,
        Refusal::TopicNotAllowed => v1::Refusal::TopicNotAllowed,
    }
}

fn refusal_from_wire(refusal: i32) -> Option<Refusal> {
    Some(match v1::Refusal::try_from(refusal).ok()? {
        v1::Refusal::Unspecified => return None,
        v1::Refusal::EmptyName => Refusal::EmptyName,
        v1::Refusal::NameTooLong => Refusal::NameTooLong,
        v1::Refusal::TopicNameTaken => Refusal::TopicNameTaken,
        v1::Refusal::UnknownTopic => Refusal::UnknownTopic,
        v1::Refusal::TopicDeleted => Refusal::TopicDeleted,
        v1::Refusal::IdentityNameTaken => Refusal::IdentityNameTaken,
        v1::Refusal::KeyTaken => Refusal::KeyTaken,
        v1::Refusal::SmallOrderKey => Refusal::SmallOrderKey,
        v1::Refusal::UnknownIdentity => Refusal::UnknownIdentity,
        v1::Refusal::IdentityRevoked => Refusal::IdentityRevoked,
        v1::Refusal::NoCapabilities => Refusal::NoCapabilities,
        v1::Refusal::TopicRequired => Refusal::TopicRequired,
        v1::Refusal::TopicNotAllowed => Refusal::TopicNotAllowed,
        v1::Refusal::TopicExists => Refusal::TopicExists,
        v1::Refusal::IdentityExists => Refusal::IdentityExists,
    })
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
            refusal: refusal
                .map_or(v1::Refusal::Unspecified, refusal_to_wire)
                .into(),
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
            Ok(failure::Reason::Refused) => Self::Refused(refusal_from_wire(failure.refusal)),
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
