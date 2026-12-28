//! The admin server's role: carries out the admin CLI's requests on the
//! topic registry, the only writer of it.

use std::collections::BTreeMap;

use taipe_core::index::Timestamp;
use taipe_core::log::{End, IdentityId, TopicId};
use taipe_core::registry::{
    Audited, BeginError, Capabilities, Change, ChangeError, Identity, Operation, OperationId,
    PublicKey, Refusal, Registry, RegistryWrite, Topic, TopicState,
};
use taipe_wire::Random;
use taipe_wire::admin::{
    AdminAnswer, AdminRequest, Begun, Failure, Granted, Issued, Listed, OperationRefusal, PAGE,
};
use tracing::{error, info};
use zeroize::Zeroizing;

use crate::Mode;

/// Carries out one admin connection's requests on `registry`, issuing
/// credentials that pin `server_key`, the server's static public key, and
/// drawing ids and keys from `random`. It holds the connection's operation,
/// if one is begun, and ends it when dropped.
pub struct Admin<'a> {
    registry: &'a mut dyn RegistryWrite,
    server_key: [u8; 32],
    mode: Mode,
    random: &'a dyn Random,
    operation: Option<Operation>,
}

/// An identity an issue or a grant asks to add, its topics by name.
struct Adding {
    name: String,
    write_topic: Option<String>,
    allowances: BTreeMap<String, Capabilities>,
    list: bool,
    /// Revokes the live identity of the name, if there is one.
    replace: bool,
}

impl Adding {
    fn new(
        name: String,
        write_topic: Option<String>,
        allowances: BTreeMap<String, Capabilities>,
        list: bool,
        replace: bool,
    ) -> Self {
        Self {
            name,
            write_topic,
            allowances,
            list,
            replace,
        }
    }
}

/// Who made a request and when, as the audit log records each change.
#[derive(Clone, Copy, Debug)]
pub struct Stamp {
    /// The Unix user that sent it, when known.
    pub uid: Option<u32>,
    pub at: Timestamp,
}

impl<'a> Admin<'a> {
    /// Serves a connection, of a server running in `mode`.
    pub fn new(
        registry: &'a mut dyn RegistryWrite,
        server_key: [u8; 32],
        mode: Mode,
        random: &'a dyn Random,
    ) -> Self {
        Self {
            registry,
            server_key,
            mode,
            random,
            operation: None,
        }
    }

    /// Returns random bytes, for an id or a key.
    fn random<const N: usize>(&self) -> Result<[u8; N], Failure> {
        let mut bytes = [0; N];
        self.random.fill(&mut bytes).map_err(|error| {
            error!(%error, "the random source failed");
            Failure::Unavailable
        })?;
        Ok(bytes)
    }

    /// Returns whether the connection holds an operation.
    #[must_use]
    pub fn holds_operation(&self) -> bool {
        self.operation.is_some()
    }

    /// Carries out `request`, sent as `stamp` says, and returns its answer.
    pub fn answer(&mut self, request: AdminRequest, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        if request.changes() {
            if self.mode == Mode::Restore {
                return Err(Failure::Operation(Some(OperationRefusal::RestoreMode)));
            }
            if self.operation.is_some() {
                return Err(Failure::Operation(Some(
                    OperationRefusal::ChangeInOperation,
                )));
            }
        }
        match request {
            AdminRequest::BeginBackup => self.begin_backup(),
            AdminRequest::BeginArchiving { name } => self.begin_archiving(&name),
            AdminRequest::CompleteArchiving { end } => self.complete_archiving(end, stamp),
            AdminRequest::BeginUnarchiving { name } => self.begin_unarchiving(&name),
            AdminRequest::CompleteUnarchiving => self.complete_unarchiving(stamp),
            AdminRequest::BeginRestore => self.begin_restore(),
            AdminRequest::Replay { records } => self.replay(&records),
            AdminRequest::EndReplay => self.end_replay(),
            AdminRequest::CreateTopic { name } => self.create_topic(name, stamp),
            AdminRequest::RenameTopic { name, new_name } => {
                self.rename_topic(&name, new_name, stamp)
            }
            AdminRequest::DeleteTopic { name } => self.delete_topic(&name, stamp),
            AdminRequest::ListTopics { after } => Ok(AdminAnswer::Topics(Listed::first(
                self.registry()?
                    .topics()
                    .filter(|topic| after.is_none_or(|after| topic.id > after))
                    .cloned(),
            ))),
            AdminRequest::IssueIdentity {
                name,
                write_topic,
                allowances,
                list,
                replace,
            } => self.issue(
                Adding::new(name, write_topic, allowances, list, replace),
                stamp,
            ),
            AdminRequest::GrantIdentity {
                name,
                key,
                write_topic,
                allowances,
                list,
                replace,
            } => {
                let adding = Adding::new(name, write_topic, allowances, list, replace);
                self.grant(adding, key, stamp)
            }
            AdminRequest::Allow { name, allowance } => {
                let id = self.identity(&name)?.id;
                let allowance = match allowance {
                    Some((topic, capabilities)) => Some((self.topic(&topic)?, capabilities)),
                    None => None,
                };
                self.apply(Change::Allow { id, allowance }, stamp)?;
                self.answer_identity(id)
            }
            AdminRequest::Disallow { name, topic } => {
                let id = self.identity(&name)?.id;
                let topic = topic.map(|topic| self.topic(&topic)).transpose()?;
                self.apply(Change::Disallow { id, topic }, stamp)?;
                self.answer_identity(id)
            }
            AdminRequest::RevokeIdentity { name } => {
                let identity = self.identity(&name)?;
                self.apply(Change::RevokeIdentity { id: identity.id }, stamp)?;
                Ok(AdminAnswer::Identity(Identity {
                    revoked: true,
                    ..identity
                }))
            }
            AdminRequest::ListIdentities { after } => Ok(AdminAnswer::Identities(Listed::first(
                self.registry()?
                    .identities()
                    .filter(|identity| after.is_none_or(|after| identity.id > after))
                    .cloned(),
            ))),
            AdminRequest::ListAllowances { identity, after } => {
                let registry = self.registry()?;
                let allowances = registry
                    .identity(identity)
                    .into_iter()
                    .flat_map(|identity| &identity.allowances)
                    .filter(|(topic, _)| after.is_none_or(|after| **topic > after))
                    .map(|(topic, capabilities)| (*topic, *capabilities));
                Ok(AdminAnswer::Allowances(Listed::first(allowances)))
            }
            AdminRequest::ReadAudit { after } => {
                let records = self.registry.audit(after, PAGE + 1).map_err(|error| {
                    error!(%error, "cannot read the audit log");
                    Failure::Unavailable
                })?;
                Ok(AdminAnswer::Audit(Listed::audit_page(records)))
            }
        }
    }

    fn begin_backup(&mut self) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let id = OperationId(self.random()?);
        self.begin(Operation::Backup { id }, None, None)
    }

    fn begin_archiving(&mut self, name: &str) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let topic = self.topic(name)?;
        let id = OperationId(self.random()?);
        self.begin(Operation::Archiving { id, topic }, Some(topic), None)
    }

    fn begin_unarchiving(&mut self, name: &str) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let topic = self.named(name)?;
        let TopicState::Archived(end) = topic.state else {
            return Err(Failure::Refused(Some(Refusal::TopicNotArchived)));
        };
        let id = OperationId(self.random()?);
        let unarchiving = Operation::Unarchiving {
            id,
            topic: topic.id,
            end,
        };
        self.begin(unarchiving, Some(topic.id), Some(end))
    }

    fn begin_restore(&mut self) -> Result<AdminAnswer, Failure> {
        self.check_begin(true)?;
        let id = OperationId(self.random()?);
        self.begin(Operation::Restore { id }, None, None)
    }

    /// Refuses to begin an operation while the connection holds one, or
    /// unless the server's mode is the one a restore, if `restore`, or any
    /// other operation needs.
    fn check_begin(&self, restore: bool) -> Result<(), Failure> {
        let refusal = if self.operation.is_some() {
            OperationRefusal::InProgress
        } else if restore && self.mode != Mode::Restore {
            OperationRefusal::NotRestoreMode
        } else if !restore && self.mode == Mode::Restore {
            OperationRefusal::RestoreMode
        } else {
            return Ok(());
        };
        Err(Failure::Operation(Some(refusal)))
    }

    fn begin(
        &mut self,
        operation: Operation,
        topic: Option<TopicId>,
        archived_end: Option<End>,
    ) -> Result<AdminAnswer, Failure> {
        self.registry
            .begin(operation)
            .map_err(|error| match error {
                BeginError::Refused(refusal) => Failure::Refused(Some(refusal)),
                error => {
                    error!(%error, "cannot record the operation");
                    Failure::Unavailable
                }
            })?;
        self.operation = Some(operation);
        info!(
            operation = %operation.id(),
            kind = operation.kind(),
            topic = operation.topic().map(tracing::field::display),
            "began an operation"
        );
        Ok(AdminAnswer::Begun(Begun {
            operation: operation.id(),
            topic,
            archived_end,
        }))
    }

    fn complete_archiving(&mut self, end: End, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Archiving { topic, .. }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        self.apply(Change::ArchiveTopic { id: topic, end }, stamp)?;
        self.operation = None;
        self.answer_topic(topic)
    }

    /// Completes the unarchiving the connection holds, trusting the admin
    /// CLI that its log is in place.
    fn complete_unarchiving(&mut self, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Unarchiving { topic, .. }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        self.apply(Change::UnarchiveTopic { id: topic }, stamp)?;
        self.operation = None;
        self.answer_topic(topic)
    }

    fn replay(&mut self, records: &[Audited]) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Restore { .. }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        let last = self.registry.replay(records).map_err(|error| match error {
            ChangeError::Refused(refusal) => Failure::Refused(Some(refusal)),
            ChangeError::Storage(error) => {
                error!(%error, "cannot replay the audit records");
                Failure::Unavailable
            }
        })?;
        Ok(AdminAnswer::Replayed { last })
    }

    fn end_replay(&mut self) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Restore { .. }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        let last = self.registry.end_replay().map_err(|error| {
            error!(%error, "cannot record the end of the replay");
            Failure::Unavailable
        })?;
        info!(last, "ended the replay");
        Ok(AdminAnswer::Replayed { last })
    }

    fn create_topic(&mut self, name: String, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let id = TopicId(self.random()?);
        let created = Change::CreateTopic {
            id,
            name: name.clone(),
        };
        self.apply(created, stamp)?;
        Ok(AdminAnswer::Topic(Topic {
            id,
            name,
            state: TopicState::Live { unarchived: None },
        }))
    }

    fn rename_topic(
        &mut self,
        name: &str,
        new_name: String,
        stamp: Stamp,
    ) -> Result<AdminAnswer, Failure> {
        let id = self.topic(name)?;
        let renamed = Change::RenameTopic { id, name: new_name };
        self.apply(renamed, stamp)?;
        self.answer_topic(id)
    }

    fn delete_topic(&mut self, name: &str, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let id = self.topic(name)?;
        self.apply(Change::DeleteTopic { id }, stamp)?;
        self.answer_topic(id)
    }

    /// Adds an identity under a fresh key pair, as [`Self::add`] does, whose
    /// private key goes back in the answer and is kept nowhere.
    fn issue(&mut self, adding: Adding, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let private_key = Zeroizing::new(self.random()?);
        let key = PublicKey::of(&private_key);
        let identity = self.add(adding, key, stamp)?;
        info!(name = identity.name, "issued an identity");
        Ok(AdminAnswer::Issued(Issued {
            identity,
            private_key,
            server_key: self.server_key,
        }))
    }

    /// Adds an identity holding `key`, a public key made on the client host,
    /// as [`Self::add`] does.
    fn grant(
        &mut self,
        adding: Adding,
        key: PublicKey,
        stamp: Stamp,
    ) -> Result<AdminAnswer, Failure> {
        Ok(AdminAnswer::Granted(Granted {
            identity: self.add(adding, key, stamp)?,
            server_key: self.server_key,
        }))
    }

    /// Adds the identity `adding` asks for, holding `key`, under a fresh id,
    /// in the transaction that revokes the live identity of its name if it
    /// asks to replace one, and returns it as added. It reads nothing once
    /// the store reports the change made: a read that failed then would
    /// lose an issued private key.
    fn add(&mut self, adding: Adding, key: PublicKey, stamp: Stamp) -> Result<Identity, Failure> {
        let write_topic = adding
            .write_topic
            .map(|topic| self.topic(&topic))
            .transpose()?;
        let allowances = adding
            .allowances
            .iter()
            .map(|(topic, capabilities)| Ok((self.topic(topic)?, *capabilities)))
            .collect::<Result<_, Failure>>()?;
        let replaced = if adding.replace {
            self.registry()?
                .live_identity(&adding.name)
                .map(|identity| identity.id)
        } else {
            None
        };
        let identity = Identity {
            id: IdentityId(self.random()?),
            name: adding.name,
            key,
            write_topic,
            allowances,
            list: adding.list,
            revoked: false,
        };
        let added = Change::AddIdentity {
            id: identity.id,
            name: identity.name.clone(),
            key,
            write_topic,
            allowances: identity.allowances.clone(),
            list: identity.list,
        };
        let changes = match replaced {
            Some(id) => vec![Change::RevokeIdentity { id }, added],
            None => vec![added],
        };
        self.apply_all(&changes, stamp)?;
        Ok(identity)
    }

    /// Answers with identity `id` as the registry holds it now.
    fn answer_identity(&self, id: IdentityId) -> Result<AdminAnswer, Failure> {
        self.identity_now(id).map(AdminAnswer::Identity)
    }

    fn identity_now(&self, id: IdentityId) -> Result<Identity, Failure> {
        self.registry()?.identity(id).cloned().ok_or_else(|| {
            error!(
                identity = %id,
                "the identity just changed is gone from the registry"
            );
            Failure::Unavailable
        })
    }

    fn apply(&mut self, change: Change, stamp: Stamp) -> Result<(), Failure> {
        self.apply_all(&[change], stamp)
    }

    fn apply_all(&mut self, changes: &[Change], stamp: Stamp) -> Result<(), Failure> {
        self.registry
            .apply_all_by(changes, stamp.at, stamp.uid)
            .map_err(|error| match error {
                ChangeError::Refused(refusal) => Failure::Refused(Some(refusal)),
                ChangeError::Storage(error) => {
                    error!(%error, "cannot change the registry");
                    Failure::Unavailable
                }
            })
    }

    fn registry(&self) -> Result<Registry, Failure> {
        self.registry.registry().map_err(|error| {
            error!(%error, "cannot read the registry");
            Failure::Unavailable
        })
    }

    /// Answers with topic `id` as the registry holds it now.
    fn answer_topic(&self, id: TopicId) -> Result<AdminAnswer, Failure> {
        let topic = self.registry()?.topic(id).cloned().ok_or_else(|| {
            error!(
                topic = %id,
                "the topic just changed is gone from the registry"
            );
            Failure::Unavailable
        })?;
        Ok(AdminAnswer::Topic(topic))
    }

    fn named(&self, name: &str) -> Result<Topic, Failure> {
        self.registry()?
            .topic_named(name)
            .cloned()
            .ok_or(Failure::Refused(Some(Refusal::UnknownTopic)))
    }

    fn topic(&self, name: &str) -> Result<TopicId, Failure> {
        self.named(name).map(|topic| topic.id)
    }

    fn identity(&self, name: &str) -> Result<Identity, Failure> {
        self.registry()?
            .live_identity(name)
            .cloned()
            .ok_or(Failure::Refused(Some(Refusal::UnknownIdentity)))
    }
}

impl Drop for Admin<'_> {
    fn drop(&mut self) {
        if let Some(operation) = self.operation.take() {
            let topic = operation.topic().map(tracing::field::display);
            match self.registry.end_operation() {
                Ok(()) => info!(
                    operation = %operation.id(),
                    kind = operation.kind(),
                    topic,
                    "ended the operation with its connection"
                ),
                Err(error) => error!(
                    %error,
                    operation = %operation.id(),
                    kind = operation.kind(),
                    topic,
                    "cannot end the operation"
                ),
            }
        }
    }
}
