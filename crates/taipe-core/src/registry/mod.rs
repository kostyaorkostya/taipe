//! The topic registry: the topics and identities in the control database,
//! which the admin server alone changes and every other process reads.

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::Bound;

use crate::index::Timestamp;
use crate::log::{End, IdentityId, StorageError, TopicId};

pub use memory::{MemoryRegistry, MemoryRegistryReader};

/// Longest topic or identity name, in bytes, so that lists of them stay
/// small.
pub const MAX_NAME_BYTES: usize = 128;

/// Most allowances one [`Change::AddIdentity`] gives, so that the request
/// naming their topics and the audit record holding them each fit one
/// message.
pub const MAX_FIRST_ALLOWANCES: usize = 256;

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

    /// Applies `change` alone, as [`Self::apply_all_by`] does.
    ///
    /// # Errors
    ///
    /// As for [`Self::apply_all_by`].
    fn apply_by(
        &mut self,
        change: Change,
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        self.apply_all_by(&[change], at, uid)
    }

    /// Applies `changes` in order, each if [`Registry::check`] admits it on
    /// the registry the changes before it leave, recording each in the audit
    /// log under the next `seq`, at `at`, made by the Unix user `uid` when it
    /// is known, all in one transaction, which also ends the operation in
    /// progress if one of `changes` completes it.
    ///
    /// # Errors
    ///
    /// Returns [`ChangeError::Refused`] if the registry refuses one of
    /// `changes`, and [`ChangeError::Storage`] if the store fails. A refusal,
    /// or a failure before the commit, changes and records nothing; if the
    /// commit itself fails, the changes may have been made, all of them or
    /// none.
    fn apply_all_by(
        &mut self,
        changes: &[Change],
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
    /// [`ChangeError::Storage`] if the store fails. A refusal, or a failure
    /// before the commit, changes and records nothing; if the commit itself
    /// fails, the records may have been applied, all of them or none.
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
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PublicKey(pub [u8; 32]);

impl fmt::Display for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PublicKey({self})")
    }
}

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
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OperationId(pub [u8; 16]);

impl fmt::Display for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for OperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OperationId({self})")
    }
}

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

    #[must_use]
    pub fn kind(self) -> &'static str {
        match self {
            Self::Backup { .. } => "backup",
            Self::Restore { .. } => "restore",
            Self::Archiving { .. } => "archiving",
            Self::Unarchiving { .. } => "unarchiving",
        }
    }

    #[must_use]
    pub fn topic(self) -> Option<TopicId> {
        match self {
            Self::Backup { .. } | Self::Restore { .. } => None,
            Self::Archiving { topic, .. } | Self::Unarchiving { topic, .. } => Some(topic),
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

/// An identity: either a write topic, on which it holds `write` and
/// nothing else, or its allowances and whether it holds `list`.
/// [`Registry::check`] keeps the two apart.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Identity {
    pub id: IdentityId,
    pub name: String,
    pub key: PublicKey,
    /// The topic it writes, given when it is added and never changed.
    pub write_topic: Option<TopicId>,
    /// Its capabilities on each topic it is allowed.
    pub allowances: BTreeMap<TopicId, Capabilities>,
    pub list: bool,
    pub revoked: bool,
}

/// An allowance's capabilities on one topic, always listed in full.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Capabilities {
    /// Reads the topic's log: an entry and its context (`show`).
    pub read: bool,
    /// Searches the topic's index.
    pub search: bool,
}

impl Capabilities {
    pub const NONE: Self = Self {
        read: false,
        search: false,
    };
    pub const READ: Self = Self {
        read: true,
        ..Self::NONE
    };
    pub const SEARCH: Self = Self {
        search: true,
        ..Self::NONE
    };
    pub const ALL: Self = Self {
        read: true,
        search: true,
    };
    #[must_use]
    pub const fn is_empty(self) -> bool {
        !(self.read || self.search)
    }

    /// Returns the test of whether an allowance holds `access`, or `None`
    /// for `write`, which no allowance holds.
    fn holding(access: Access) -> Option<fn(&Self) -> bool> {
        match access {
            Access::Read => Some(|allowance| allowance.read),
            Access::Search => Some(|allowance| allowance.search),
            Access::Write => None,
        }
    }

    fn check(self) -> Result<(), Refusal> {
        if self.is_empty() {
            return Err(Refusal::NoCapabilities);
        }
        Ok(())
    }
}

/// A capability name [`Capabilities`] does not know.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
#[error("unknown capability {0:?}: an allowance's capabilities are read and search")]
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

/// One page of the topics an identity may use, as [`Registry::list`] gives
/// it.
#[derive(Clone, PartialEq, Eq, Default, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TopicPage {
    /// In the order of their ids, at most [`Self::MOST`].
    pub topics: Vec<ListedTopic>,
    /// More topics the identity may use follow the last one.
    pub more: bool,
}

impl TopicPage {
    /// Most topics on a page, so that the page's answer fits one message.
    pub const MOST: usize = 64;
}

/// A topic on a [`TopicPage`], with its allowance's capabilities.
#[derive(Clone, PartialEq, Eq, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ListedTopic {
    pub id: TopicId,
    pub name: String,
    pub capabilities: Capabilities,
}

/// A capability an identity may hold, of those a listener serves.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Capability {
    Write,
    Read,
    Search,
    List,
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
    /// Marks the topic deleted; its allowances and write identities stay.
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
        write_topic: Option<TopicId>,
        allowances: BTreeMap<TopicId, Capabilities>,
        list: bool,
    },
    /// Sets the identity's capabilities on a topic, in place of any it held
    /// there, or with `None` gives it `list`.
    Allow {
        id: IdentityId,
        allowance: Option<(TopicId, Capabilities)>,
    },
    /// Removes the identity's allowance of a topic, or with `None` takes
    /// `list`.
    Disallow {
        id: IdentityId,
        topic: Option<TopicId>,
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
    #[error("the identity would hold nothing, or an allowance no capability")]
    NoCapabilities,
    #[error("an identity with a write topic holds nothing else")]
    WriteIdentity,
    #[error("the identity does not hold what is disallowed")]
    NotHeld,
    #[error(
        "an identity is added with at most {MAX_FIRST_ALLOWANCES} allowances; allow the others"
    )]
    TooManyAllowances,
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
    #[error(
        "the identity may not use the topic named, or none is named and it has no only allowed topic"
    )]
    NoUsableTopic,
    #[error("the identity does not hold list")]
    NoList,
    #[error("the topic is deleted")]
    TopicDeleted,
    #[error("the topic is being archived")]
    BeingArchived,
    #[error("the topic is archived")]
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
    /// `Search`, `named`, the topic a request names, or the identity's only
    /// allowed topic if it names none; for `Write`, the identity's write
    /// topic, whatever `named` is.
    ///
    /// # Errors
    ///
    /// Returns [`Denied`] if the identity is unknown or revoked; for `Read`
    /// and `Search`, if it holds no allowance of the topic with the
    /// capability, or `named` is `None` and it holds an allowance of no live
    /// topic or of several; for `Write`, if it has no write topic; and if the
    /// topic is deleted or archived, or is being archived and `access`
    /// writes.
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
        let topic = match Capabilities::holding(access) {
            None => identity.write_topic.ok_or(Denied::Lacks(access))?,
            Some(holds) => {
                let topic = named
                    .or_else(|| self.only_allowed(identity))
                    .ok_or(Denied::NoUsableTopic)?;
                let allowance = identity
                    .allowances
                    .get(&topic)
                    .ok_or(Denied::NoUsableTopic)?;
                if !holds(allowance) {
                    return Err(Denied::Lacks(access));
                }
                topic
            }
        };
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

    /// Returns the one live topic `identity` holds an allowance of, if
    /// exactly one of the topics it holds an allowance of is live.
    fn only_allowed(&self, identity: &Identity) -> Option<TopicId> {
        let mut live = identity
            .allowances
            .keys()
            .filter(|&&id| self.topic(id).is_some_and(Topic::is_live));
        let only = *live.next()?;
        live.next().is_none().then_some(only)
    }

    /// Returns the page of the live topics `identity` holds an allowance of
    /// whose ids are greater than `after`, so the topics [`Self::authorize`]
    /// authorizes it to read or search.
    ///
    /// # Errors
    ///
    /// Returns [`Denied`] if the identity is unknown, revoked or does not
    /// hold `list`.
    pub fn list(&self, identity: IdentityId, after: Option<TopicId>) -> Result<TopicPage, Denied> {
        let identity = self.identity(identity).ok_or(Denied::UnknownIdentity)?;
        if identity.revoked {
            return Err(Denied::Revoked);
        }
        if !identity.list {
            return Err(Denied::NoList);
        }
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut listable = identity
            .allowances
            .range((from, Bound::Unbounded))
            .filter_map(|(id, capabilities)| {
                let topic = self.topic(*id).filter(|topic| topic.is_live())?;
                Some(ListedTopic {
                    id: *id,
                    name: topic.name.clone(),
                    capabilities: *capabilities,
                })
            });
        let topics = listable.by_ref().take(TopicPage::MOST).collect();
        let more = listable.next().is_some();
        Ok(TopicPage { topics, more })
    }

    /// Returns whether `identity` holds `capability`: `write` while its write
    /// topic is not deleted, `read` or `search` while it holds an allowance
    /// with it of a topic not deleted, `list` while it holds `list`. An
    /// archived topic still counts.
    #[must_use]
    pub fn holds(&self, identity: &Identity, capability: Capability) -> bool {
        let undeleted =
            |topic: &TopicId| self.topic(*topic).is_some_and(|topic| !topic.is_deleted());
        let allowed = |access| {
            Capabilities::holding(access).is_some_and(|holds| {
                identity
                    .allowances
                    .iter()
                    .any(|(topic, allowance)| holds(allowance) && undeleted(topic))
            })
        };
        match capability {
            Capability::Write => identity.write_topic.as_ref().is_some_and(undeleted),
            Capability::Read => allowed(Access::Read),
            Capability::Search => allowed(Access::Search),
            Capability::List => identity.list,
        }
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
                write_topic,
                allowances,
                list,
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
                let reads = !allowances.is_empty() || *list;
                if write_topic.is_some() && reads {
                    return Err(Refusal::WriteIdentity);
                }
                if write_topic.is_none() && !reads {
                    return Err(Refusal::NoCapabilities);
                }
                if allowances.len() > MAX_FIRST_ALLOWANCES {
                    return Err(Refusal::TooManyAllowances);
                }
                for capabilities in allowances.values() {
                    capabilities.check()?;
                }
                for topic in write_topic.iter().chain(allowances.keys()) {
                    self.undeleted_topic_of(*topic)?;
                }
                Ok(())
            }
            Change::Allow { id, allowance } => {
                if self.live_identity_of(*id)?.write_topic.is_some() {
                    return Err(Refusal::WriteIdentity);
                }
                if let Some((topic, capabilities)) = allowance {
                    capabilities.check()?;
                    self.undeleted_topic_of(*topic)?;
                }
                Ok(())
            }
            Change::Disallow { id, topic } => {
                let identity = self.live_identity_of(*id)?;
                let held = match topic {
                    Some(topic) => identity.allowances.contains_key(topic),
                    None => identity.list,
                };
                if !held {
                    return Err(Refusal::NotHeld);
                }
                Ok(())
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
                write_topic,
                allowances,
                list,
            } => {
                self.keys.insert(*key, *id);
                self.identities.insert(
                    *id,
                    Identity {
                        id: *id,
                        name: name.clone(),
                        key: *key,
                        write_topic: *write_topic,
                        allowances: allowances.clone(),
                        list: *list,
                        revoked: false,
                    },
                );
            }
            Change::Allow { id, allowance } => {
                if let Some(identity) = self.identities.get_mut(id) {
                    match allowance {
                        Some((topic, capabilities)) => {
                            identity.allowances.insert(*topic, *capabilities);
                        }
                        None => identity.list = true,
                    }
                }
            }
            Change::Disallow { id, topic } => {
                if let Some(identity) = self.identities.get_mut(id) {
                    match topic {
                        Some(topic) => {
                            identity.allowances.remove(topic);
                        }
                        None => identity.list = false,
                    }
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
        assert_eq!(Operation::Backup { id }.kind(), "backup");
        assert_eq!(Operation::Backup { id }.topic(), None);
        assert_eq!(Operation::Restore { id }.kind(), "restore");
        assert_eq!(Operation::Restore { id }.topic(), None);
        assert_eq!(archiving.kind(), "archiving");
        assert_eq!(archiving.topic(), Some(topic));
        assert_eq!(unarchiving.kind(), "unarchiving");
        assert_eq!(unarchiving.topic(), Some(topic));
    }

    #[test]
    fn capabilities_parse_from_a_comma_separated_list() {
        assert_eq!("".parse(), Ok(Capabilities::NONE));
        assert_eq!(" read, search ,".parse(), Ok(Capabilities::ALL));
        assert_eq!("search".parse(), Ok(Capabilities::SEARCH));
        assert_eq!("search,read,search".parse(), Ok(Capabilities::ALL));
        assert_eq!(
            "write".parse::<Capabilities>(),
            Err(UnknownCapability("write".into()))
        );
        assert_eq!(
            "read,own".parse::<Capabilities>(),
            Err(UnknownCapability("own".into()))
        );
    }

    #[test]
    fn operation_id_and_public_key_format_as_lowercase_hex_and_compact_debug() {
        let operation = OperationId([
            0x00, 0x09, 0x1a, 0x2b, 0x3c, 0x4d, 0x5e, 0x6f, 0x70, 0x81, 0x92, 0xa3, 0xb4, 0xc5,
            0xd6, 0xff,
        ]);
        let op_hex = "00091a2b3c4d5e6f708192a3b4c5d6ff";
        assert_eq!(operation.to_string(), op_hex);
        assert_eq!(format!("{operation:?}"), format!("OperationId({op_hex})"));

        let mut key_bytes = [0u8; 32];
        for (index, byte) in key_bytes.iter_mut().enumerate() {
            *byte = u8::try_from(index * 8).unwrap();
        }
        let key = PublicKey(key_bytes);
        let key_hex = hex::encode(key_bytes);
        assert_eq!(key_hex.len(), 64);
        assert_eq!(key.to_string(), key_hex);
        assert_eq!(format!("{key:?}"), format!("PublicKey({key_hex})"));
    }
}
