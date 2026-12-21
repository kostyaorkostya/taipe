//! The admin protocol's conversions between core types and the messages
//! that carry them.

use std::collections::BTreeMap;

use bytes::Bytes;
use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, OperationId, PublicKey, Refusal, Topic, TopicState,
};
use taipe_proto::admin::v1::{self, admin_request, admin_response, change};
use zeroize::Zeroizing;

use super::{AdminAnswer, AdminRequest, Begun, Failure, Granted, Issued, Listed, Violation};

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

impl Wire for Capabilities {
    type Message = v1::Capabilities;

    fn into_wire(self) -> v1::Capabilities {
        v1::Capabilities {
            read: self.read,
            search: self.search,
        }
    }

    fn from_wire(capabilities: v1::Capabilities) -> Result<Self, Violation> {
        Ok(Self {
            read: capabilities.read,
            search: capabilities.search,
        })
    }
}

impl Wire for (TopicId, Capabilities) {
    type Message = v1::Allowance;

    fn into_wire(self) -> v1::Allowance {
        let (topic, capabilities) = self;
        v1::Allowance {
            topic: topic.into_wire(),
            capabilities: Some(capabilities.into_wire()),
        }
    }

    fn from_wire(allowance: v1::Allowance) -> Result<Self, Violation> {
        Ok((
            Wire::from_wire(allowance.topic)?,
            Wire::from_required(allowance.capabilities, "capabilities")?,
        ))
    }
}

/// A first allowance travels with its topic by name.
impl Wire for (String, Capabilities) {
    type Message = v1::FirstAllowance;

    fn into_wire(self) -> v1::FirstAllowance {
        let (topic, capabilities) = self;
        v1::FirstAllowance {
            topic,
            capabilities: Some(capabilities.into_wire()),
        }
    }

    fn from_wire(allowance: v1::FirstAllowance) -> Result<Self, Violation> {
        Ok((
            allowance.topic,
            Wire::from_required(allowance.capabilities, "capabilities")?,
        ))
    }
}

/// Allowances travel as a list naming each topic once, which converts back
/// to [`Violation::TopicRepeated`] if a topic comes twice.
impl<T: Ord> Wire for BTreeMap<T, Capabilities>
where
    (T, Capabilities): Wire,
{
    type Message = Vec<<(T, Capabilities) as Wire>::Message>;

    fn into_wire(self) -> Self::Message {
        self.into_iter().map(Wire::into_wire).collect()
    }

    fn from_wire(allowances: Self::Message) -> Result<Self, Violation> {
        let mut set = Self::new();
        for allowance in allowances {
            let (topic, capabilities) = Wire::from_wire(allowance)?;
            if set.insert(topic, capabilities).is_some() {
                return Err(Violation::TopicRepeated);
            }
        }
        Ok(set)
    }
}

/// The topic and capabilities of an allow as `Allow` and `IdentityAllowed`
/// carry them, in fields of their own: no topic gives `list`, and
/// capabilities come with a topic and only with one.
struct AllowFields<T> {
    topic: Option<T>,
    capabilities: Option<v1::Capabilities>,
}

impl<T> AllowFields<T> {
    fn of(allowance: Option<(T, Capabilities)>) -> Self {
        let (topic, capabilities) = allowance.unzip();
        Self {
            topic,
            capabilities: capabilities.map(Wire::into_wire),
        }
    }

    /// Returns the topic and capabilities the allow gives, `None` for `list`.
    ///
    /// # Errors
    ///
    /// Returns [`Violation::CapabilitiesWithoutTopic`] for capabilities
    /// without a topic, and [`Violation::Missing`] for a topic without them.
    fn allowance(self) -> Result<Option<(T, Capabilities)>, Violation> {
        match (self.topic, self.capabilities) {
            (Some(topic), capabilities) => Ok(Some((
                topic,
                Wire::from_required(capabilities, "capabilities")?,
            ))),
            (None, None) => Ok(None),
            (None, Some(_)) => Err(Violation::CapabilitiesWithoutTopic),
        }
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
            TopicState::Live { unarchived } => {
                (v1::TopicState::Live, unarchived.map(Wire::into_wire))
            }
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
            Ok(v1::TopicState::Live) => TopicState::Live {
                unarchived: topic.archived_end.map(Wire::from_wire).transpose()?,
            },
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

/// An identity travels without its allowances, which `ListAllowances`
/// pages, and converts back holding none.
impl Wire for Identity {
    type Message = v1::Identity;

    fn into_wire(self) -> v1::Identity {
        v1::Identity {
            id: self.id.into_wire(),
            name: self.name,
            public_key: self.key.into_wire(),
            write_topic: self.write_topic.into_wire(),
            list: self.list,
            revoked: self.revoked,
        }
    }

    fn from_wire(identity: v1::Identity) -> Result<Self, Violation> {
        Ok(Self {
            id: Wire::from_wire(identity.id)?,
            name: identity.name,
            key: Wire::from_wire(identity.public_key)?,
            write_topic: Wire::from_wire(identity.write_topic)?,
            allowances: BTreeMap::new(),
            list: identity.list,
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
                write_topic,
                allowances,
                list,
            } => change::Body::IdentityAdded(v1::IdentityAdded {
                id: id.into_wire(),
                name,
                public_key: key.into_wire(),
                write_topic: write_topic.into_wire(),
                allowances: allowances.into_wire(),
                list,
            }),
            Change::Allow { id, allowance } => {
                let fields = AllowFields::of(allowance);
                change::Body::IdentityAllowed(v1::IdentityAllowed {
                    id: id.into_wire(),
                    topic: fields.topic.into_wire(),
                    capabilities: fields.capabilities,
                })
            }
            Change::Disallow { id, topic } => {
                change::Body::IdentityDisallowed(v1::IdentityDisallowed {
                    id: id.into_wire(),
                    topic: topic.into_wire(),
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
                write_topic: Wire::from_wire(added.write_topic)?,
                allowances: Wire::from_wire(added.allowances)?,
                list: added.list,
            },
            change::Body::IdentityAllowed(allowed) => Change::Allow {
                id: Wire::from_wire(allowed.id)?,
                allowance: AllowFields {
                    topic: Wire::from_wire(allowed.topic)?,
                    capabilities: allowed.capabilities,
                }
                .allowance()?,
            },
            change::Body::IdentityDisallowed(disallowed) => Change::Disallow {
                id: Wire::from_wire(disallowed.id)?,
                topic: Wire::from_wire(disallowed.topic)?,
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
            Self::WriteIdentity => v1::Refusal::WriteIdentity,
            Self::NotHeld => v1::Refusal::NotHeld,
            Self::TooManyAllowances => v1::Refusal::TooManyAllowances,
            Self::OutOfOrder => v1::Refusal::OutOfOrder,
            Self::RestoreBegun => v1::Refusal::RestoreBegun,
            Self::ReplayEnded => v1::Refusal::ReplayEnded,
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
            Ok(v1::Refusal::WriteIdentity) => Self::WriteIdentity,
            Ok(v1::Refusal::NotHeld) => Self::NotHeld,
            Ok(v1::Refusal::TooManyAllowances) => Self::TooManyAllowances,
            Ok(v1::Refusal::OutOfOrder) => Self::OutOfOrder,
            Ok(v1::Refusal::RestoreBegun) => Self::RestoreBegun,
            Ok(v1::Refusal::ReplayEnded) => Self::ReplayEnded,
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
    (TopicId, Capabilities) => AllowancePage.allowances,
    Audited => AuditPage.records,
);

impl AdminRequest {
    /// Returns the topic a request names, which an empty name leaves out.
    fn topic(name: String) -> Option<String> {
        (!name.is_empty()).then_some(name)
    }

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
                write_topic,
                allowances,
                list,
                replace,
            } => admin_request::Body::IssueIdentity(v1::IssueIdentity {
                name,
                write_topic: write_topic.unwrap_or_default(),
                allowances: allowances.into_wire(),
                list,
                replace,
            }),
            Self::GrantIdentity {
                name,
                key,
                write_topic,
                allowances,
                list,
                replace,
            } => admin_request::Body::GrantIdentity(v1::GrantIdentity {
                name,
                public_key: key.into_wire(),
                write_topic: write_topic.unwrap_or_default(),
                allowances: allowances.into_wire(),
                list,
                replace,
            }),
            Self::Allow { name, allowance } => {
                let fields = AllowFields::of(allowance);
                admin_request::Body::Allow(v1::Allow {
                    name,
                    topic: fields.topic.unwrap_or_default(),
                    capabilities: fields.capabilities,
                })
            }
            Self::Disallow { name, topic } => admin_request::Body::Disallow(v1::Disallow {
                name,
                topic: topic.unwrap_or_default(),
            }),
            Self::ListAllowances { identity, after } => {
                admin_request::Body::ListAllowances(v1::ListAllowances {
                    identity: identity.into_wire(),
                    after: after.into_wire(),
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
            Self::EndReplay => admin_request::Body::EndReplay(v1::EndReplay {}),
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
                write_topic: Self::topic(issue.write_topic),
                allowances: Wire::from_wire(issue.allowances)?,
                list: issue.list,
                replace: issue.replace,
            },
            admin_request::Body::GrantIdentity(grant) => Self::GrantIdentity {
                name: grant.name,
                key: Wire::from_wire(grant.public_key)?,
                write_topic: Self::topic(grant.write_topic),
                allowances: Wire::from_wire(grant.allowances)?,
                list: grant.list,
                replace: grant.replace,
            },
            admin_request::Body::Allow(allow) => Self::Allow {
                name: allow.name,
                allowance: AllowFields {
                    topic: Self::topic(allow.topic),
                    capabilities: allow.capabilities,
                }
                .allowance()?,
            },
            admin_request::Body::Disallow(disallow) => Self::Disallow {
                name: disallow.name,
                topic: Self::topic(disallow.topic),
            },
            admin_request::Body::ListAllowances(list) => Self::ListAllowances {
                identity: Wire::from_wire(list.identity)?,
                after: Wire::from_wire(list.after)?,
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
            admin_request::Body::EndReplay(v1::EndReplay {}) => Self::EndReplay,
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
            Self::Granted(granted) => admin_response::Body::Granted(v1::GrantedIdentity {
                identity: Some(granted.identity.into_wire()),
                server_key: granted.server_key.into_wire(),
            }),
            Self::Identity(identity) => admin_response::Body::Identity(identity.into_wire()),
            Self::Identities(listed) => admin_response::Body::Identities(listed.into_wire()),
            Self::Allowances(listed) => admin_response::Body::Allowances(listed.into_wire()),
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
            admin_response::Body::Granted(granted) => Self::Granted(Granted {
                identity: Wire::from_required(granted.identity, "identity")?,
                server_key: Wire::from_wire(granted.server_key)?,
            }),
            admin_response::Body::Identity(identity) => Self::Identity(Wire::from_wire(identity)?),
            admin_response::Body::Identities(page) => Self::Identities(Wire::from_wire(page)?),
            admin_response::Body::Allowances(page) => Self::Allowances(Wire::from_wire(page)?),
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
