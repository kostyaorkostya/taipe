//! The topic registry: the topics and identities in the control database,
//! which the admin server alone changes and every other process reads.

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;

use std::collections::{BTreeMap, HashMap};

use crate::index::Timestamp;
use crate::log::{End, IdentityId, StorageError, TopicId};

pub use memory::{MemoryRegistry, MemoryRegistryReader};

/// Longest topic or identity name, in bytes, so that lists of them stay
/// small.
pub const MAX_NAME_BYTES: usize = 128;

/// The registry as its writer reaches it.
pub trait RegistryWrite {
    /// Returns the registry as of the last change applied.
    fn registry(&self) -> Result<Registry, StorageError>;

    /// Applies `change` as [`Self::apply_by`] does, made by no user it knows.
    ///
    /// # Errors
    ///
    /// As for [`Self::apply_by`].
    fn apply(&mut self, change: Change, at: Timestamp) -> Result<(), ChangeError> {
        self.apply_by(change, at, None)
    }

    /// Applies `change` if [`Registry::check`] admits it, recording it in the
    /// audit log at `at`, made by the Unix user `uid` when it is known, in the
    /// same transaction, which also ends the operation in progress if
    /// `change` completes it.
    ///
    /// # Errors
    ///
    /// Returns [`ChangeError::Refused`] if the registry refuses `change`, and
    /// [`ChangeError::Storage`] if the store fails. In both cases nothing is
    /// changed or recorded.
    fn apply_by(
        &mut self,
        change: Change,
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError>;

    /// Returns the applied changes after `after`, oldest first, at most
    /// `limit` of them. The first change has `seq` 1.
    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError>;

    /// Applies each of `records` in order, as recorded, with its `seq`, time
    /// and user, if [`Registry::check_replay`] admits a replay, its `seq` is
    /// one past the last applied and [`Registry::check`] admits its change,
    /// all in one transaction, and returns the `seq` of the last change
    /// applied, 0 if none ever was. It leaves the operation in progress as it
    /// is.
    ///
    /// # Errors
    ///
    /// Returns [`Refusal::ReplayEnded`] if the restore's replay has ended,
    /// even for no records, [`Refusal::OutOfOrder`] if a record does not
    /// follow the one before, the refusal of a record's change, and
    /// [`ChangeError::Storage`] if the store fails. In every case nothing is
    /// changed or recorded.
    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError>;

    /// Records that the replay of the restore begun in the data directory
    /// has ended, and returns the `seq` of the last change applied. Asked
    /// again, it changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if no restore has begun, or if the store
    /// fails.
    fn end_replay(&mut self) -> Result<u64, StorageError>;

    /// Records `operation` as the one in progress, and a restore's
    /// [`RestoreRecord`] with it. The audit log holds neither.
    ///
    /// # Errors
    ///
    /// Returns [`BeginError::Busy`] if another operation is in progress,
    /// [`BeginError::Refused`] if [`Registry::check_begin`] refuses it, and
    /// [`BeginError::Storage`] if the store fails.
    fn begin(&mut self, operation: Operation) -> Result<(), BeginError>;

    /// Removes the record of the operation in progress, if there is one.
    fn end_operation(&mut self) -> Result<(), StorageError>;
}

/// The registry as a reader reaches it, seeing the writer's changes.
pub trait RegistryRead {
    /// Returns the registry if it changed since the last call, and on the
    /// first call. A registry that does not exist yet reads as empty.
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError>;
}

/// An X25519 public key, an identity's credential.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PublicKey(pub [u8; 32]);

impl hex::FromHex for PublicKey {
    type Error = hex::FromHexError;

    fn from_hex<T: AsRef<[u8]>>(hex: T) -> Result<Self, Self::Error> {
        <[u8; 32]>::from_hex(hex).map(Self)
    }
}

impl PublicKey {
    /// Returns the public key of the X25519 private key `private`, as a
    /// Noise handshake derives it.
    #[must_use]
    pub fn of(private: &[u8; 32]) -> Self {
        Self(curve25519_dalek::MontgomeryPoint::mul_base_clamped(*private).to_bytes())
    }

    /// Returns whether the key is a point of small order. Every X25519
    /// exchange with one yields zero, so anyone could complete a handshake as
    /// the identity it names.
    #[must_use]
    pub fn has_small_order(&self) -> bool {
        curve25519_dalek::MontgomeryPoint(self.0)
            .mul_clamped([1; 32])
            .to_bytes()
            == [0; 32]
    }
}

/// Identifies an operation: random, made when it begins.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OperationId(pub [u8; 16]);

/// A backup, a restore, an archiving or an unarchiving in progress.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Operation {
    Backup {
        id: OperationId,
    },
    Restore {
        id: OperationId,
    },
    Archiving {
        id: OperationId,
        topic: TopicId,
    },
    /// An unarchiving of `topic`, which the registry marks archived at
    /// `end` for as long as the unarchiving is in progress.
    Unarchiving {
        id: OperationId,
        topic: TopicId,
        end: End,
    },
}

impl Operation {
    #[must_use]
    pub fn id(self) -> OperationId {
        match self {
            Self::Backup { id }
            | Self::Restore { id }
            | Self::Archiving { id, .. }
            | Self::Unarchiving { id, .. } => id,
        }
    }

    /// Returns whether `change` completes the operation, and so ends it.
    #[must_use]
    pub fn is_completed_by(self, change: &Change) -> bool {
        match (self, change) {
            (Self::Archiving { topic, .. }, Change::ArchiveTopic { id, .. })
            | (Self::Unarchiving { topic, .. }, Change::UnarchiveTopic { id }) => topic == *id,
            _ => false,
        }
    }
}

/// The restore begun in the data directory, which outlives its operation, so
/// that no other restore begins there.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RestoreRecord {
    pub id: OperationId,
    pub replay_ended: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum BeginError {
    #[error("another operation is in progress")]
    Busy(Operation),
    #[error("refused: {0}")]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Topic {
    pub id: TopicId,
    pub name: String,
    pub state: TopicState,
}

impl Topic {
    #[must_use]
    pub fn is_live(&self) -> bool {
        matches!(self.state, TopicState::Live { .. })
    }

    #[must_use]
    pub fn is_deleted(&self) -> bool {
        self.state == TopicState::Deleted
    }

    /// Returns the end a live topic was unarchived at, `None` for a topic
    /// never archived, or one that is not live.
    #[must_use]
    pub fn unarchived(&self) -> Option<End> {
        match self.state {
            TopicState::Live { unarchived } => unarchived,
            TopicState::Archived(_) | TopicState::Deleted => None,
        }
    }
}

/// Where a topic is in its life: only a live topic is written.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TopicState {
    /// Live, with the end it was unarchived at, if it was:
    /// [`ArchiveTopic`](Change::ArchiveTopic) replaces it and
    /// [`DeleteTopic`](Change::DeleteTopic) removes it, and no other change
    /// alters it.
    Live {
        unarchived: Option<End>,
    },
    /// Archived, with where its log ended.
    Archived(End),
    Deleted,
}

#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Identity {
    pub id: IdentityId,
    pub name: String,
    pub key: PublicKey,
    pub capabilities: Capabilities,
    /// The topic it reads, searches or writes, which never changes.
    pub topic: TopicId,
    pub revoked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[allow(clippy::struct_excessive_bools, reason = "one flag per capability")]
pub struct Capabilities {
    /// Reads its topic's log: an entry and its context (`show`).
    pub read: bool,
    /// Searches its topic's index.
    pub search: bool,
    /// Appends to its topic's log.
    pub write: bool,
}

impl Capabilities {
    pub const NONE: Self = Self {
        read: false,
        search: false,
        write: false,
    };
    pub const READ: Self = Self {
        read: true,
        ..Self::NONE
    };
    pub const SEARCH: Self = Self {
        search: true,
        ..Self::NONE
    };
    pub const WRITE: Self = Self {
        write: true,
        ..Self::NONE
    };
    #[must_use]
    pub const fn is_empty(self) -> bool {
        !(self.read || self.search || self.write)
    }

    fn check(self) -> Result<(), Refusal> {
        if self.is_empty() {
            return Err(Refusal::NoCapabilities);
        }
        Ok(())
    }

    #[must_use]
    pub const fn allows(self, access: Access) -> bool {
        match access {
            Access::Read => self.read,
            Access::Search => self.search,
            Access::Write => self.write,
        }
    }
}

/// A capability name [`Capabilities`] does not know.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
#[error("unknown capability {0:?}: the capabilities are read, search and write")]
pub struct UnknownCapability(pub String);

impl std::str::FromStr for Capabilities {
    type Err = UnknownCapability;

    /// Parses a comma-separated list of capability names, such as
    /// `read,search`; an empty list holds none.
    fn from_str(listed: &str) -> Result<Self, Self::Err> {
        let mut capabilities = Self::NONE;
        for name in listed
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            match name {
                "read" => capabilities.read = true,
                "search" => capabilities.search = true,
                "write" => capabilities.write = true,
                other => return Err(UnknownCapability(other.to_owned())),
            }
        }
        Ok(capabilities)
    }
}

/// What a request does to a topic.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Access {
    Read,
    Search,
    Write,
}

/// A change to the registry, as the admin server applies it and the audit
/// log records it.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Change {
    CreateTopic {
        id: TopicId,
        name: String,
    },
    RenameTopic {
        id: TopicId,
        name: String,
    },
    /// Marks the topic deleted and revokes every identity of it.
    DeleteTopic {
        id: TopicId,
    },
    /// Marks the topic archived, its log having ended at `end`.
    ArchiveTopic {
        id: TopicId,
        end: End,
    },
    /// Marks the archived topic live again.
    UnarchiveTopic {
        id: TopicId,
    },
    AddIdentity {
        id: IdentityId,
        name: String,
        key: PublicKey,
        capabilities: Capabilities,
        topic: TopicId,
    },
    SetCapabilities {
        id: IdentityId,
        capabilities: Capabilities,
    },
    RevokeIdentity {
        id: IdentityId,
    },
}

/// A change as the audit log keeps it.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Audited {
    pub seq: u64,
    pub at: Timestamp,
    /// The Unix user that made the change, when the writer knew it.
    pub uid: Option<u32>,
    pub change: Change,
}

/// Why the registry refuses a change or the beginning of an operation.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Refusal {
    #[error("a name must not be empty")]
    EmptyName,
    #[error("a name is at most {MAX_NAME_BYTES} bytes")]
    NameTooLong,
    #[error("a topic with this id exists or existed")]
    TopicExists,
    #[error("another topic has this name")]
    TopicNameTaken,
    #[error("no such topic")]
    UnknownTopic,
    #[error("the topic is deleted")]
    TopicDeleted,
    #[error("the topic is archived")]
    TopicArchived,
    #[error("the topic is not archived")]
    TopicNotArchived,
    #[error("the operation in progress archives or unarchives the topic")]
    TopicInOperation,
    #[error("an identity with this id exists or existed")]
    IdentityExists,
    #[error("another identity has this name")]
    IdentityNameTaken,
    #[error("an identity with this key exists or existed")]
    KeyTaken,
    #[error("the key has small order, so anyone could pass for its identity")]
    SmallOrderKey,
    #[error("no such identity")]
    UnknownIdentity,
    #[error("the identity is revoked")]
    IdentityRevoked,
    #[error("an identity needs at least one capability")]
    NoCapabilities,
    #[error("the record does not follow the last change applied")]
    OutOfOrder,
    #[error("a restore has begun in the data directory")]
    RestoreBegun,
    #[error("the restore's replay has ended")]
    ReplayEnded,
}

#[derive(Debug, thiserror::Error)]
pub enum ChangeError {
    #[error("refused: {0}")]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// Why [`Registry::authorize`] denies a request.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Denied {
    #[error("no such identity")]
    UnknownIdentity,
    #[error("the identity is revoked")]
    Revoked,
    #[error("the identity lacks {0:?} access")]
    Lacks(Access),
    #[error("the request names no topic the identity may use")]
    NoUsableTopic,
    #[error("the identity's topic is deleted")]
    TopicDeleted,
    #[error("the identity's topic is being archived")]
    BeingArchived,
    #[error("the identity's topic is archived")]
    TopicArchived,
}

/// The registry at one point: every topic and identity it ever held, those
/// deleted or revoked included, the operation in progress and the restore
/// begun in the data directory.
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct Registry {
    topics: BTreeMap<TopicId, Topic>,
    identities: BTreeMap<IdentityId, Identity>,
    keys: HashMap<PublicKey, IdentityId>,
    operation: Option<Operation>,
    restore: Option<RestoreRecord>,
}

impl Registry {
    /// Builds a registry from its rows as a store holds them.
    pub fn new(
        topics: impl IntoIterator<Item = Topic>,
        identities: impl IntoIterator<Item = Identity>,
        operation: Option<Operation>,
        restore: Option<RestoreRecord>,
    ) -> Self {
        let mut registry = Self {
            operation,
            restore,
            ..Self::default()
        };
        for topic in topics {
            registry.topics.insert(topic.id, topic);
        }
        for identity in identities {
            registry.keys.insert(identity.key, identity.id);
            registry.identities.insert(identity.id, identity);
        }
        registry
    }

    #[must_use]
    pub fn operation(&self) -> Option<Operation> {
        self.operation
    }

    pub(crate) fn set_operation(&mut self, operation: Option<Operation>) {
        self.operation = operation;
    }

    #[must_use]
    pub fn restore(&self) -> Option<RestoreRecord> {
        self.restore
    }

    pub(crate) fn set_restore(&mut self, restore: RestoreRecord) {
        self.restore = Some(restore);
    }

    /// Decides whether a replay may apply records to this registry. Every
    /// store decides through this, so they refuse alike.
    ///
    /// # Errors
    ///
    /// Returns [`Refusal::ReplayEnded`] once the restore's replay has ended.
    pub fn check_replay(&self) -> Result<(), Refusal> {
        if self.restore.is_some_and(|restore| restore.replay_ended) {
            return Err(Refusal::ReplayEnded);
        }
        Ok(())
    }

    pub fn topics(&self) -> impl Iterator<Item = &Topic> {
        self.topics.values()
    }

    pub fn identities(&self) -> impl Iterator<Item = &Identity> {
        self.identities.values()
    }

    pub fn topic(&self, id: TopicId) -> Option<&Topic> {
        self.topics.get(&id)
    }

    /// Returns the topic named `name` that is not deleted.
    pub fn topic_named(&self, name: &str) -> Option<&Topic> {
        self.topics
            .values()
            .find(|topic| !topic.is_deleted() && topic.name == name)
    }

    pub fn identity(&self, id: IdentityId) -> Option<&Identity> {
        self.identities.get(&id)
    }

    /// Returns the identity named `name` that is not revoked.
    pub fn live_identity(&self, name: &str) -> Option<&Identity> {
        self.identities
            .values()
            .find(|identity| !identity.revoked && identity.name == name)
    }

    pub fn identity_by_key(&self, key: &PublicKey) -> Option<&Identity> {
        self.keys.get(key).and_then(|id| self.identities.get(id))
    }

    /// Returns the topic that `identity` may `access`: for `Read` and
    /// `Search`, `named`, the topic a request names; for `Write`, the
    /// identity's topic, whatever `named` is.
    ///
    /// # Errors
    ///
    /// Returns [`Denied`] if the identity is unknown or revoked, lacks the
    /// capability, or its topic is deleted or archived, or is being archived
    /// and `access` writes, and for `Read` and `Search` if `named` is not
    /// the identity's topic.
    pub fn authorize(
        &self,
        identity: IdentityId,
        access: Access,
        named: Option<TopicId>,
    ) -> Result<TopicId, Denied> {
        let identity = self.identity(identity).ok_or(Denied::UnknownIdentity)?;
        if identity.revoked {
            return Err(Denied::Revoked);
        }
        if !identity.capabilities.allows(access) {
            return Err(Denied::Lacks(access));
        }
        let topic = identity.topic;
        if access != Access::Write && named != Some(topic) {
            return Err(Denied::NoUsableTopic);
        }
        match self.topic(topic).map(|topic| topic.state) {
            None | Some(TopicState::Deleted) => return Err(Denied::TopicDeleted),
            Some(TopicState::Archived(_)) => return Err(Denied::TopicArchived),
            Some(TopicState::Live { .. }) => {}
        }
        let archiving = matches!(
            self.operation,
            Some(Operation::Archiving { topic: archived, .. }) if archived == topic
        );
        if archiving && access == Access::Write {
            return Err(Denied::BeingArchived);
        }
        Ok(topic)
    }

    /// Decides whether `change` may be applied to this registry. Every store
    /// decides through this, so they refuse alike.
    ///
    /// # Errors
    ///
    /// Returns the first [`Refusal`] that applies.
    pub fn check(&self, change: &Change) -> Result<(), Refusal> {
        match change {
            Change::CreateTopic { id, name } => {
                Self::check_name(name)?;
                if self.topics.contains_key(id) {
                    return Err(Refusal::TopicExists);
                }
                self.check_topic_name(name, None)
            }
            Change::RenameTopic { id, name } => {
                Self::check_name(name)?;
                self.undeleted_topic_of(*id)?;
                self.check_topic_name(name, Some(*id))
            }
            Change::DeleteTopic { id } => {
                if let Some(
                    Operation::Archiving { topic, .. } | Operation::Unarchiving { topic, .. },
                ) = self.operation
                    && topic == *id
                {
                    return Err(Refusal::TopicInOperation);
                }
                self.undeleted_topic_of(*id).map(drop)
            }
            Change::ArchiveTopic { id, .. } => match self.undeleted_topic_of(*id)?.state {
                TopicState::Archived(_) => Err(Refusal::TopicArchived),
                TopicState::Live { .. } | TopicState::Deleted => Ok(()),
            },
            Change::UnarchiveTopic { id } => match self.undeleted_topic_of(*id)?.state {
                TopicState::Archived(_) => Ok(()),
                TopicState::Live { .. } | TopicState::Deleted => Err(Refusal::TopicNotArchived),
            },
            Change::AddIdentity {
                id,
                name,
                key,
                capabilities,
                topic,
            } => {
                Self::check_name(name)?;
                if self.identities.contains_key(id) {
                    return Err(Refusal::IdentityExists);
                }
                if self.keys.contains_key(key) {
                    return Err(Refusal::KeyTaken);
                }
                if key.has_small_order() {
                    return Err(Refusal::SmallOrderKey);
                }
                if self.live_identity(name).is_some() {
                    return Err(Refusal::IdentityNameTaken);
                }
                capabilities.check()?;
                self.undeleted_topic_of(*topic).map(drop)
            }
            Change::SetCapabilities { id, capabilities } => {
                self.live_identity_of(*id)?;
                capabilities.check()
            }
            Change::RevokeIdentity { id } => self.live_identity_of(*id).map(drop),
        }
    }

    /// Decides whether `operation` may begin in this registry. Every store
    /// decides through this, so they refuse alike.
    ///
    /// # Errors
    ///
    /// Returns [`BeginError::Busy`] if another operation is in progress, and
    /// [`BeginError::Refused`] for a restore once one has begun, an archiving
    /// of a topic that is not live or an unarchiving of one that is not
    /// archived at its end.
    pub fn check_begin(&self, operation: Operation) -> Result<(), BeginError> {
        if let Some(busy) = self.operation {
            return Err(BeginError::Busy(busy));
        }
        match operation {
            Operation::Restore { .. } if self.restore.is_some() => {
                Err(Refusal::RestoreBegun.into())
            }
            Operation::Backup { .. } | Operation::Restore { .. } => Ok(()),
            Operation::Archiving { topic, .. } => match self.undeleted_topic_of(topic)?.state {
                TopicState::Live { .. } => Ok(()),
                TopicState::Archived(_) | TopicState::Deleted => Err(Refusal::TopicArchived.into()),
            },
            Operation::Unarchiving { topic, end, .. } => {
                if self.undeleted_topic_of(topic)?.state == TopicState::Archived(end) {
                    Ok(())
                } else {
                    Err(Refusal::TopicNotArchived.into())
                }
            }
        }
    }

    /// Applies `change`, which [`check`](Self::check) must have admitted.
    pub fn apply(&mut self, change: &Change) {
        match change {
            Change::CreateTopic { id, name } => {
                self.topics.insert(
                    *id,
                    Topic {
                        id: *id,
                        name: name.clone(),
                        state: TopicState::Live { unarchived: None },
                    },
                );
            }
            Change::RenameTopic { id, name } => {
                if let Some(topic) = self.topics.get_mut(id) {
                    topic.name.clone_from(name);
                }
            }
            Change::DeleteTopic { id } => {
                if let Some(topic) = self.topics.get_mut(id) {
                    topic.state = TopicState::Deleted;
                }
                for identity in self.identities.values_mut() {
                    if identity.topic == *id {
                        identity.revoked = true;
                    }
                }
            }
            Change::ArchiveTopic { id, end } => {
                if let Some(topic) = self.topics.get_mut(id) {
                    topic.state = TopicState::Archived(*end);
                }
            }
            Change::UnarchiveTopic { id } => {
                if let Some(topic) = self.topics.get_mut(id)
                    && let TopicState::Archived(end) = topic.state
                {
                    topic.state = TopicState::Live {
                        unarchived: Some(end),
                    };
                }
            }
            Change::AddIdentity {
                id,
                name,
                key,
                capabilities,
                topic,
            } => {
                self.keys.insert(*key, *id);
                self.identities.insert(
                    *id,
                    Identity {
                        id: *id,
                        name: name.clone(),
                        key: *key,
                        capabilities: *capabilities,
                        topic: *topic,
                        revoked: false,
                    },
                );
            }
            Change::SetCapabilities { id, capabilities } => {
                if let Some(identity) = self.identities.get_mut(id) {
                    identity.capabilities = *capabilities;
                }
            }
            Change::RevokeIdentity { id } => {
                if let Some(identity) = self.identities.get_mut(id) {
                    identity.revoked = true;
                }
            }
        }
    }

    fn undeleted_topic_of(&self, id: TopicId) -> Result<&Topic, Refusal> {
        let topic = self.topic(id).ok_or(Refusal::UnknownTopic)?;
        if topic.is_deleted() {
            return Err(Refusal::TopicDeleted);
        }
        Ok(topic)
    }

    fn live_identity_of(&self, id: IdentityId) -> Result<&Identity, Refusal> {
        let identity = self.identity(id).ok_or(Refusal::UnknownIdentity)?;
        if identity.revoked {
            return Err(Refusal::IdentityRevoked);
        }
        Ok(identity)
    }

    fn check_name(name: &str) -> Result<(), Refusal> {
        if name.is_empty() {
            return Err(Refusal::EmptyName);
        }
        if name.len() > MAX_NAME_BYTES {
            return Err(Refusal::NameTooLong);
        }
        Ok(())
    }

    fn check_topic_name(&self, name: &str, renamed: Option<TopicId>) -> Result<(), Refusal> {
        match self.topic_named(name) {
            Some(topic) if Some(topic.id) != renamed => Err(Refusal::TopicNameTaken),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_change_for_its_topic_completes_an_archiving_or_an_unarchiving() {
        let (id, topic, other) = (OperationId([1; 16]), TopicId([1; 16]), TopicId([2; 16]));
        let end = End {
            lsn: crate::log::Lsn(1),
            topic_chain: crate::log::Digest::EMPTY_CHAIN,
        };
        let archive = |id| Change::ArchiveTopic { id, end };
        let unarchive = |id| Change::UnarchiveTopic { id };
        let archiving = Operation::Archiving { id, topic };
        let unarchiving = Operation::Unarchiving { id, topic, end };
        assert!(archiving.is_completed_by(&archive(topic)));
        assert!(!archiving.is_completed_by(&archive(other)));
        assert!(!archiving.is_completed_by(&unarchive(topic)));
        assert!(unarchiving.is_completed_by(&unarchive(topic)));
        assert!(!unarchiving.is_completed_by(&unarchive(other)));
        assert!(!unarchiving.is_completed_by(&archive(topic)));
        for operation in [Operation::Backup { id }, Operation::Restore { id }] {
            assert!(!operation.is_completed_by(&archive(topic)));
            assert!(!operation.is_completed_by(&unarchive(topic)));
            assert_eq!(operation.id(), id);
        }
    }

    #[test]
    fn capabilities_parse_from_a_comma_separated_list() {
        assert_eq!("".parse(), Ok(Capabilities::NONE));
        assert_eq!(
            " read, search ,".parse(),
            Ok(Capabilities {
                read: true,
                search: true,
                ..Capabilities::NONE
            })
        );
        assert_eq!(
            "write,search,write".parse(),
            Ok(Capabilities {
                write: true,
                search: true,
                ..Capabilities::NONE
            })
        );
        assert_eq!(
            "read,own".parse::<Capabilities>(),
            Err(UnknownCapability("own".into()))
        );
    }
}
