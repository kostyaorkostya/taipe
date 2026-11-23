//! The admin protocol's conversions between core types and the messages
//! that carry them.

use bytes::Bytes;
use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, OperationId, PublicKey, Refusal, Topic, TopicState,
};
use taipe_proto::admin::v1::{self, admin_request, admin_response, change};
use zeroize::Zeroizing;

use super::{AdminAnswer, AdminRequest, Begun, Failure, Issued, Listed, Violation};

/// Converts a core type to the message the admin protocol carries it in,
/// and back. A trait, as `From` cannot join two types foreign to this crate.
pub trait Wire: Sized {
    type Message;

    fn into_wire(self) -> Self::Message;

    fn from_wire(message: Self::Message) -> Result<Self, Violation>;

    /// Converts back a message that must be present, as the field `field`.
    fn from_required(
        message: Option<Self::Message>,
        field: &'static str,
    ) -> Result<Self, Violation> {
        Self::from_wire(message.ok_or(Violation::Missing(field))?)
    }
}

impl Wire for [u8; 16] {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        Bytes::copy_from_slice(&self)
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        bytes.as_ref().try_into().map_err(|_| Violation::IdLength)
    }
}

impl Wire for [u8; 32] {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        Bytes::copy_from_slice(&self)
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        bytes.as_ref().try_into().map_err(|_| Violation::KeyLength)
    }
}

impl Wire for TopicId {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.0.into_wire()
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Wire::from_wire(bytes).map(Self)
    }
}

impl Wire for IdentityId {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.0.into_wire()
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Wire::from_wire(bytes).map(Self)
    }
}

impl Wire for PublicKey {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.0.into_wire()
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Wire::from_wire(bytes).map(Self)
    }
}

/// An optional id travels as its bytes, or none.
impl<T: Wire<Message = Bytes>> Wire for Option<T> {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.map_or_default(Wire::into_wire)
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        if bytes.is_empty() {
            Ok(None)
        } else {
            T::from_wire(bytes).map(Some)
        }
    }
}

/// A topic travels as its name, or the empty name for none.
impl Wire for Option<String> {
    type Message = String;

    fn into_wire(self) -> String {
        self.unwrap_or_default()
    }

    fn from_wire(name: String) -> Result<Self, Violation> {
        Ok((!name.is_empty()).then_some(name))
    }
}

impl Wire for Capabilities {
    type Message = v1::Capabilities;

    fn into_wire(self) -> v1::Capabilities {
        v1::Capabilities {
            read: self.read,
            search: self.search,
            write: self.write,
            admin: self.admin,
        }
    }

    fn from_wire(capabilities: v1::Capabilities) -> Result<Self, Violation> {
        Ok(Self {
            read: capabilities.read,
            search: capabilities.search,
            write: capabilities.write,
            admin: capabilities.admin,
        })
    }
}

impl Wire for Digest {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        Bytes::copy_from_slice(self.as_bytes())
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        let bytes: [u8; 32] = bytes
            .as_ref()
            .try_into()
            .map_err(|_| Violation::DigestLength)?;
        Ok(Self::from_bytes(bytes))
    }
}

impl Wire for End {
    type Message = v1::LogEnd;

    fn into_wire(self) -> v1::LogEnd {
        v1::LogEnd {
            lsn: self.lsn.0,
            topic_chain: self.topic_chain.into_wire(),
        }
    }

    fn from_wire(end: v1::LogEnd) -> Result<Self, Violation> {
        Ok(Self {
            lsn: Lsn(end.lsn),
            topic_chain: Wire::from_wire(end.topic_chain)?,
        })
    }
}

impl Wire for Topic {
    type Message = v1::Topic;

    fn into_wire(self) -> v1::Topic {
        let (state, archived_end) = match self.state {
            TopicState::Live => (v1::TopicState::Live, None),
            TopicState::Archived(end) => (v1::TopicState::Archived, Some(end.into_wire())),
            TopicState::Deleted => (v1::TopicState::Deleted, None),
        };
        v1::Topic {
            id: self.id.into_wire(),
            name: self.name,
            state: state.into(),
            archived_end,
        }
    }

    fn from_wire(topic: v1::Topic) -> Result<Self, Violation> {
        let state = match v1::TopicState::try_from(topic.state) {
            Ok(v1::TopicState::Live) => TopicState::Live,
            Ok(v1::TopicState::Archived) => {
                TopicState::Archived(Wire::from_required(topic.archived_end, "archived_end")?)
            }
            Ok(v1::TopicState::Deleted) => TopicState::Deleted,
            Ok(v1::TopicState::Unspecified) | Err(_) => return Err(Violation::Missing("state")),
        };
        Ok(Self {
            id: Wire::from_wire(topic.id)?,
            name: topic.name,
            state,
        })
    }
}

impl Wire for Identity {
    type Message = v1::Identity;

    fn into_wire(self) -> v1::Identity {
        v1::Identity {
            id: self.id.into_wire(),
            name: self.name,
            public_key: self.key.into_wire(),
            capabilities: Some(self.capabilities.into_wire()),
            topic: self.topic.into_wire(),
            revoked: self.revoked,
        }
    }

    fn from_wire(identity: v1::Identity) -> Result<Self, Violation> {
        Ok(Self {
            id: Wire::from_wire(identity.id)?,
            name: identity.name,
            key: Wire::from_wire(identity.public_key)?,
            capabilities: Wire::from_required(identity.capabilities, "capabilities")?,
            topic: Wire::from_wire(identity.topic)?,
            revoked: identity.revoked,
        })
    }
}

impl Wire for Audited {
    type Message = v1::AuditRecord;

    fn into_wire(self) -> v1::AuditRecord {
        let body = match self.change {
            Change::CreateTopic { id, name } => change::Body::TopicCreated(v1::TopicCreated {
                id: id.into_wire(),
                name,
            }),
            Change::RenameTopic { id, name } => change::Body::TopicRenamed(v1::TopicRenamed {
                id: id.into_wire(),
                name,
            }),
            Change::DeleteTopic { id } => {
                change::Body::TopicDeleted(v1::TopicDeleted { id: id.into_wire() })
            }
            Change::ArchiveTopic { id, end } => change::Body::TopicArchived(v1::TopicArchived {
                id: id.into_wire(),
                end: Some(end.into_wire()),
            }),
            Change::UnarchiveTopic { id } => {
                change::Body::TopicUnarchived(v1::TopicUnarchived { id: id.into_wire() })
            }
            Change::AddIdentity {
                id,
                name,
                key,
                capabilities,
                topic,
            } => change::Body::IdentityAdded(v1::IdentityAdded {
                id: id.into_wire(),
                name,
                public_key: key.into_wire(),
                capabilities: Some(capabilities.into_wire()),
                topic: topic.into_wire(),
            }),
            Change::SetCapabilities { id, capabilities } => {
                change::Body::CapabilitiesSet(v1::CapabilitiesSet {
                    id: id.into_wire(),
                    capabilities: Some(capabilities.into_wire()),
                })
            }
            Change::RevokeIdentity { id } => {
                change::Body::IdentityRevoked(v1::IdentityRevoked { id: id.into_wire() })
            }
        };
        v1::AuditRecord {
            seq: self.seq,
            at_ms: self.at.0,
            uid: self.uid,
            change: Some(v1::Change { body: Some(body) }),
        }
    }

    fn from_wire(record: v1::AuditRecord) -> Result<Self, Violation> {
        let body = record
            .change
            .and_then(|change| change.body)
            .ok_or(Violation::Missing("change"))?;
        let change = match body {
            change::Body::TopicCreated(created) => Change::CreateTopic {
                id: Wire::from_wire(created.id)?,
                name: created.name,
            },
            change::Body::TopicRenamed(renamed) => Change::RenameTopic {
                id: Wire::from_wire(renamed.id)?,
                name: renamed.name,
            },
            change::Body::TopicDeleted(deleted) => Change::DeleteTopic {
                id: Wire::from_wire(deleted.id)?,
            },
            change::Body::TopicArchived(archived) => Change::ArchiveTopic {
                id: Wire::from_wire(archived.id)?,
                end: Wire::from_required(archived.end, "end")?,
            },
            change::Body::TopicUnarchived(unarchived) => Change::UnarchiveTopic {
                id: Wire::from_wire(unarchived.id)?,
            },
            change::Body::IdentityAdded(added) => Change::AddIdentity {
                id: Wire::from_wire(added.id)?,
                name: added.name,
                key: Wire::from_wire(added.public_key)?,
                capabilities: Wire::from_required(added.capabilities, "capabilities")?,
                topic: Wire::from_wire(added.topic)?,
            },
            change::Body::CapabilitiesSet(set) => Change::SetCapabilities {
                id: Wire::from_wire(set.id)?,
                capabilities: Wire::from_required(set.capabilities, "capabilities")?,
            },
            change::Body::IdentityRevoked(revoked) => Change::RevokeIdentity {
                id: Wire::from_wire(revoked.id)?,
            },
        };
        Ok(Self {
            seq: record.seq,
            at: Timestamp(record.at_ms),
            uid: record.uid,
            change,
        })
    }
}

/// A refusal travels as the enum's number; one this build does not know
/// converts back to [`Violation::Missing`], as no refusal at all does.
impl Wire for Refusal {
    type Message = i32;

    fn into_wire(self) -> i32 {
        let refusal = match self {
            Self::EmptyName => v1::Refusal::EmptyName,
            Self::NameTooLong => v1::Refusal::NameTooLong,
            Self::TopicNameTaken => v1::Refusal::TopicNameTaken,
            Self::UnknownTopic => v1::Refusal::UnknownTopic,
            Self::TopicExists => v1::Refusal::TopicExists,
            Self::TopicDeleted => v1::Refusal::TopicDeleted,
            Self::TopicArchived => v1::Refusal::TopicArchived,
            Self::TopicNotArchived => v1::Refusal::TopicNotArchived,
            Self::TopicInOperation => v1::Refusal::TopicInOperation,
            Self::IdentityNameTaken => v1::Refusal::IdentityNameTaken,
            Self::KeyTaken => v1::Refusal::KeyTaken,
            Self::IdentityExists => v1::Refusal::IdentityExists,
            Self::SmallOrderKey => v1::Refusal::SmallOrderKey,
            Self::UnknownIdentity => v1::Refusal::UnknownIdentity,
            Self::IdentityRevoked => v1::Refusal::IdentityRevoked,
            Self::NoCapabilities => v1::Refusal::NoCapabilities,
            Self::TopicRequired => v1::Refusal::TopicRequired,
            Self::TopicNotAllowed => v1::Refusal::TopicNotAllowed,
            Self::OutOfOrder => v1::Refusal::OutOfOrder,
        };
        refusal.into()
    }

    fn from_wire(refusal: i32) -> Result<Self, Violation> {
        Ok(match v1::Refusal::try_from(refusal) {
            Ok(v1::Refusal::EmptyName) => Self::EmptyName,
            Ok(v1::Refusal::NameTooLong) => Self::NameTooLong,
            Ok(v1::Refusal::TopicNameTaken) => Self::TopicNameTaken,
            Ok(v1::Refusal::UnknownTopic) => Self::UnknownTopic,
            Ok(v1::Refusal::TopicDeleted) => Self::TopicDeleted,
            Ok(v1::Refusal::TopicArchived) => Self::TopicArchived,
            Ok(v1::Refusal::TopicNotArchived) => Self::TopicNotArchived,
            Ok(v1::Refusal::TopicInOperation) => Self::TopicInOperation,
            Ok(v1::Refusal::IdentityNameTaken) => Self::IdentityNameTaken,
            Ok(v1::Refusal::KeyTaken) => Self::KeyTaken,
            Ok(v1::Refusal::SmallOrderKey) => Self::SmallOrderKey,
            Ok(v1::Refusal::UnknownIdentity) => Self::UnknownIdentity,
            Ok(v1::Refusal::IdentityRevoked) => Self::IdentityRevoked,
            Ok(v1::Refusal::NoCapabilities) => Self::NoCapabilities,
            Ok(v1::Refusal::TopicRequired) => Self::TopicRequired,
            Ok(v1::Refusal::TopicNotAllowed) => Self::TopicNotAllowed,
            Ok(v1::Refusal::OutOfOrder) => Self::OutOfOrder,
            Ok(v1::Refusal::TopicExists) => Self::TopicExists,
            Ok(v1::Refusal::IdentityExists) => Self::IdentityExists,
            Ok(v1::Refusal::Unspecified) | Err(_) => return Err(Violation::Missing("refusal")),
        })
    }
}

/// Converts a page of `$item`s to the `$page` message holding them as
/// `$items`, and back.
macro_rules! page {
    ($($item:ty => $page:ident.$items:ident),* $(,)?) => {$(
        impl Wire for Listed<$item> {
            type Message = v1::$page;

            fn into_wire(self) -> v1::$page {
                v1::$page {
                    $items: self.items.into_iter().map(Wire::into_wire).collect(),
                    more: self.more,
                }
            }

            fn from_wire(page: v1::$page) -> Result<Self, Violation> {
                Ok(Self {
                    items: page
                        .$items
                        .into_iter()
                        .map(Wire::from_wire)
                        .collect::<Result<_, _>>()?,
                    more: page.more,
                })
            }
        }
    )*};
}

page!(
    Topic => TopicPage.topics,
    Identity => IdentityPage.identities,
    Audited => AuditPage.records,
);

impl AdminRequest {
    pub(crate) fn into_wire(self) -> admin_request::Body {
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
                after: after.into_wire(),
            }),
            Self::IssueIdentity {
                name,
                capabilities,
                topic,
            } => admin_request::Body::IssueIdentity(v1::IssueIdentity {
                name,
                capabilities: Some(capabilities.into_wire()),
                topic: topic.into_wire(),
            }),
            Self::GrantIdentity {
                name,
                key,
                capabilities,
                topic,
            } => admin_request::Body::GrantIdentity(v1::GrantIdentity {
                name,
                public_key: key.into_wire(),
                capabilities: Some(capabilities.into_wire()),
                topic: topic.into_wire(),
            }),
            Self::SetCapabilities { name, capabilities } => {
                admin_request::Body::SetCapabilities(v1::SetCapabilities {
                    name,
                    capabilities: Some(capabilities.into_wire()),
                })
            }
            Self::RevokeIdentity { name } => {
                admin_request::Body::RevokeIdentity(v1::RevokeIdentity { name })
            }
            Self::ListIdentities { after } => {
                admin_request::Body::ListIdentities(v1::ListIdentities {
                    after: after.into_wire(),
                })
            }
            Self::ReadAudit { after } => admin_request::Body::ReadAudit(v1::ReadAudit { after }),
            Self::BeginBackup => admin_request::Body::BeginBackup(v1::BeginBackup {}),
            Self::BeginArchiving { name } => {
                admin_request::Body::BeginArchiving(v1::BeginArchiving { name })
            }
            Self::CompleteArchiving { end } => {
                admin_request::Body::CompleteArchiving(v1::CompleteArchiving {
                    end: Some(end.into_wire()),
                })
            }
            Self::BeginUnarchiving { name } => {
                admin_request::Body::BeginUnarchiving(v1::BeginUnarchiving { name })
            }
            Self::CompleteUnarchiving => {
                admin_request::Body::CompleteUnarchiving(v1::CompleteUnarchiving {})
            }
            Self::BeginRestore => admin_request::Body::BeginRestore(v1::BeginRestore {}),
            Self::Replay { records } => admin_request::Body::Replay(v1::Replay {
                records: records.into_iter().map(Wire::into_wire).collect(),
            }),
        }
    }

    pub(crate) fn from_wire(body: admin_request::Body) -> Result<Self, Violation> {
        Ok(match body {
            admin_request::Body::CreateTopic(create) => Self::CreateTopic { name: create.name },
            admin_request::Body::RenameTopic(rename) => Self::RenameTopic {
                name: rename.name,
                new_name: rename.new_name,
            },
            admin_request::Body::DeleteTopic(delete) => Self::DeleteTopic { name: delete.name },
            admin_request::Body::ListTopics(list) => Self::ListTopics {
                after: Wire::from_wire(list.after)?,
            },
            admin_request::Body::IssueIdentity(issue) => Self::IssueIdentity {
                name: issue.name,
                capabilities: Wire::from_required(issue.capabilities, "capabilities")?,
                topic: Wire::from_wire(issue.topic)?,
            },
            admin_request::Body::GrantIdentity(grant) => Self::GrantIdentity {
                name: grant.name,
                key: Wire::from_wire(grant.public_key)?,
                capabilities: Wire::from_required(grant.capabilities, "capabilities")?,
                topic: Wire::from_wire(grant.topic)?,
            },
            admin_request::Body::SetCapabilities(set) => Self::SetCapabilities {
                name: set.name,
                capabilities: Wire::from_required(set.capabilities, "capabilities")?,
            },
            admin_request::Body::RevokeIdentity(revoke) => {
                Self::RevokeIdentity { name: revoke.name }
            }
            admin_request::Body::ListIdentities(list) => Self::ListIdentities {
                after: Wire::from_wire(list.after)?,
            },
            admin_request::Body::ReadAudit(read) => Self::ReadAudit { after: read.after },
            admin_request::Body::BeginBackup(v1::BeginBackup {}) => Self::BeginBackup,
            admin_request::Body::BeginArchiving(begin) => Self::BeginArchiving { name: begin.name },
            admin_request::Body::CompleteArchiving(complete) => Self::CompleteArchiving {
                end: Wire::from_required(complete.end, "end")?,
            },
            admin_request::Body::BeginUnarchiving(begin) => {
                Self::BeginUnarchiving { name: begin.name }
            }
            admin_request::Body::CompleteUnarchiving(v1::CompleteUnarchiving {}) => {
                Self::CompleteUnarchiving
            }
            admin_request::Body::BeginRestore(v1::BeginRestore {}) => Self::BeginRestore,
            admin_request::Body::Replay(replay) => Self::Replay {
                records: replay
                    .records
                    .into_iter()
                    .map(Wire::from_wire)
                    .collect::<Result<_, _>>()?,
            },
        })
    }
}

impl AdminAnswer {
    pub(crate) fn into_wire(self) -> admin_response::Body {
        match self {
            Self::Topic(topic) => admin_response::Body::Topic(topic.into_wire()),
            Self::Topics(listed) => admin_response::Body::Topics(listed.into_wire()),
            Self::Issued(issued) => admin_response::Body::Issued(v1::IssuedIdentity {
                identity: Some(issued.identity.into_wire()),
                private_key: Bytes::copy_from_slice(issued.private_key.as_slice()),
                server_key: issued.server_key.into_wire(),
            }),
            Self::Identity(identity) => admin_response::Body::Identity(identity.into_wire()),
            Self::Identities(listed) => admin_response::Body::Identities(listed.into_wire()),
            Self::Audit(listed) => admin_response::Body::Audit(listed.into_wire()),
            Self::Begun(begun) => admin_response::Body::Begun(v1::Begun {
                operation: begun.operation.0.into_wire(),
                topic: begun.topic.into_wire(),
                archived_end: begun.archived_end.map(Wire::into_wire),
            }),
            Self::Replayed { last } => admin_response::Body::Replayed(v1::Replayed { last }),
        }
    }

    pub(crate) fn from_wire(
        body: admin_response::Body,
    ) -> Result<Result<Self, Failure>, Violation> {
        Ok(Ok(match body {
            admin_response::Body::Failure(failure) => return Ok(Err(failure.into())),
            admin_response::Body::Topic(topic) => Self::Topic(Wire::from_wire(topic)?),
            admin_response::Body::Topics(page) => Self::Topics(Wire::from_wire(page)?),
            admin_response::Body::Issued(issued) => Self::Issued(Issued {
                identity: Wire::from_required(issued.identity, "identity")?,
                private_key: Zeroizing::new(Wire::from_wire(issued.private_key)?),
                server_key: Wire::from_wire(issued.server_key)?,
            }),
            admin_response::Body::Identity(identity) => Self::Identity(Wire::from_wire(identity)?),
            admin_response::Body::Identities(page) => Self::Identities(Wire::from_wire(page)?),
            admin_response::Body::Audit(page) => Self::Audit(Wire::from_wire(page)?),
            admin_response::Body::Begun(begun) => Self::Begun(Begun {
                operation: OperationId(Wire::from_wire(begun.operation)?),
                topic: Wire::from_wire(begun.topic)?,
                archived_end: begun.archived_end.map(Wire::from_wire).transpose()?,
            }),
            admin_response::Body::Replayed(replayed) => Self::Replayed {
                last: replayed.last,
            },
        }))
    }
}
