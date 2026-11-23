//! The admin server's role: carries out the admin CLI's requests on the
//! topic registry, the only writer of it.

use taipe_core::index::Timestamp;
use taipe_core::log::{End, IdentityId, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Change, ChangeError, Identity, Operation, OperationId, PublicKey,
    Refusal, Registry, RegistryWrite, Topic, TopicState,
};
use taipe_wire::admin::{
    AdminAnswer, AdminRequest, Begun, Failure, Issued, Listed, OperationRefusal, PAGE,
};
use tracing::{error, info};
use zeroize::Zeroizing;

use crate::handover::{Outcome, Outcomes};

/// Carries out one admin connection's requests on `registry`, issuing
/// credentials that pin `server_key`, the server's static public key. It
/// holds the connection's operation, if one is begun, and ends it when
/// dropped.
pub struct Admin<'a> {
    registry: &'a mut dyn RegistryWrite,
    outcomes: &'a dyn Outcomes,
    server_key: [u8; 32],
    restore_mode: bool,
    operation: Option<Operation>,
}

/// Who made a request and when, as the audit log records each change.
#[derive(Clone, Copy, Debug)]
pub struct Stamp {
    /// The Unix user that sent it, when known.
    pub uid: Option<u32>,
    pub at: Timestamp,
}

impl<'a> Admin<'a> {
    /// Serves a connection, of a server in restore mode if `restore_mode`,
    /// reading in `outcomes` what the ingest worker stored of an
    /// unarchiving.
    pub fn new(
        registry: &'a mut dyn RegistryWrite,
        outcomes: &'a dyn Outcomes,
        server_key: [u8; 32],
        restore_mode: bool,
    ) -> Self {
        Self {
            registry,
            outcomes,
            server_key,
            restore_mode,
            operation: None,
        }
    }

    /// Returns whether the connection holds an operation.
    #[must_use]
    pub fn holds_operation(&self) -> bool {
        self.operation.is_some()
    }

    /// Carries out `request`, sent as `stamp` says, and returns its answer.
    pub fn answer(&mut self, request: AdminRequest, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        if request.changes() {
            if self.restore_mode {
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
            AdminRequest::Replay { records } => self.replay(records),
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
                capabilities,
                topic,
            } => self.issue(name, capabilities, topic, stamp),
            AdminRequest::GrantIdentity {
                name,
                key,
                capabilities,
                topic,
            } => Ok(AdminAnswer::Identity(self.add(
                name,
                key,
                capabilities,
                topic,
                stamp,
            )?)),
            AdminRequest::SetCapabilities { name, capabilities } => {
                let identity = self.identity(&name)?;
                let set = Change::SetCapabilities {
                    id: identity.id,
                    capabilities,
                };
                self.apply(set, stamp)?;
                Ok(AdminAnswer::Identity(Identity {
                    capabilities,
                    ..identity
                }))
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
            AdminRequest::ReadAudit { after } => {
                let records = self.registry.audit(after, PAGE + 1).map_err(|error| {
                    error!(%error, "cannot read the audit log");
                    Failure::Unavailable
                })?;
                Ok(AdminAnswer::Audit(Listed::first(records)))
            }
        }
    }

    fn begin_backup(&mut self) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let id = OperationId(random()?);
        self.begin(Operation::Backup { id }, None, None)
    }

    fn begin_archiving(&mut self, name: &str) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let topic = self.topic(name)?;
        let state = self.state(topic)?;
        if let TopicState::Archived(_) = state {
            return Err(Failure::Refused(Some(Refusal::TopicArchived)));
        }
        let id = OperationId(random()?);
        self.begin(Operation::Archiving { id, topic }, Some(topic), None)
    }

    fn begin_unarchiving(&mut self, name: &str) -> Result<AdminAnswer, Failure> {
        self.check_begin(false)?;
        let topic = self.topic(name)?;
        let TopicState::Archived(end) = self.state(topic)? else {
            return Err(Failure::Refused(Some(Refusal::TopicNotArchived)));
        };
        let id = OperationId(random()?);
        self.begin(Operation::Unarchiving { id, topic }, Some(topic), Some(end))
    }

    fn begin_restore(&mut self) -> Result<AdminAnswer, Failure> {
        self.check_begin(true)?;
        let audited = self.registry.audit(0, 1).map_err(|error| {
            error!(%error, "cannot read the audit log");
            Failure::Unavailable
        })?;
        if !audited.is_empty() {
            return Err(Failure::Operation(Some(OperationRefusal::AuditNotEmpty)));
        }
        let id = OperationId(random()?);
        self.begin(Operation::Restore { id }, None, None)
    }

    /// Refuses to begin an operation while the connection holds one, or
    /// unless the server's mode is the one a restore, if `restore`, or any
    /// other operation needs.
    fn check_begin(&self, restore: bool) -> Result<(), Failure> {
        let refusal = if self.operation.is_some() {
            OperationRefusal::InProgress
        } else if restore && !self.restore_mode {
            OperationRefusal::NotRestoreMode
        } else if !restore && self.restore_mode {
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
        self.registry.begin(operation).map_err(|error| {
            error!(%error, "cannot record the operation");
            Failure::Unavailable
        })?;
        self.operation = Some(operation);
        info!(?operation, "began an operation");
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

    /// Completes the unarchiving the connection holds once the ingest
    /// worker recorded its section stored to the end the registry recorded.
    fn complete_unarchiving(&mut self, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Unarchiving { id, topic }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        let archived = match self.registry()?.topic(topic).map(|topic| topic.state) {
            Some(TopicState::Archived(end)) => Some(end),
            _ => None,
        };
        let stored = self.outcomes.outcome(id, Some(topic)).map_err(|error| {
            error!(%error, "cannot read what the ingest worker stored");
            Failure::Unavailable
        })?;
        let ended = match stored {
            Some(Outcome::Stored { end, .. }) => end,
            _ => None,
        };
        if archived.is_none() || ended != archived {
            return Err(Failure::Operation(Some(OperationRefusal::NotStored)));
        }
        self.apply(Change::UnarchiveTopic { id: topic }, stamp)?;
        self.operation = None;
        self.answer_topic(topic)
    }

    fn replay(&mut self, records: Vec<Audited>) -> Result<AdminAnswer, Failure> {
        let Some(Operation::Restore { .. }) = self.operation else {
            return Err(Failure::Operation(Some(OperationRefusal::NoOperation)));
        };
        let mut last = None;
        for record in records {
            let seq = record.seq;
            self.registry.replay(record).map_err(|error| match error {
                ChangeError::Refused(refusal) => Failure::Refused(Some(refusal)),
                ChangeError::Storage(error) => {
                    error!(%error, "cannot replay an audit record");
                    Failure::Unavailable
                }
            })?;
            last = Some(seq);
        }
        let last = match last {
            Some(last) => last,
            None => self.last_seq()?,
        };
        Ok(AdminAnswer::Replayed { last })
    }

    fn last_seq(&self) -> Result<u64, Failure> {
        let mut last = 0;
        loop {
            let page = self.registry.audit(last, PAGE).map_err(|error| {
                error!(%error, "cannot read the audit log");
                Failure::Unavailable
            })?;
            match page.last() {
                Some(audited) => last = audited.seq,
                None => return Ok(last),
            }
        }
    }

    fn state(&self, topic: TopicId) -> Result<TopicState, Failure> {
        self.registry()?
            .topic(topic)
            .map(|topic| topic.state)
            .ok_or(Failure::Refused(Some(Refusal::UnknownTopic)))
    }

    fn create_topic(&mut self, name: String, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        let id = TopicId(random()?);
        let created = Change::CreateTopic {
            id,
            name: name.clone(),
        };
        self.apply(created, stamp)?;
        Ok(AdminAnswer::Topic(Topic {
            id,
            name,
            state: TopicState::Live,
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

    /// Adds an identity under a fresh key pair, whose private key goes back
    /// in the answer and is kept nowhere.
    fn issue(
        &mut self,
        name: String,
        capabilities: Capabilities,
        topic: Option<String>,
        stamp: Stamp,
    ) -> Result<AdminAnswer, Failure> {
        let private_key = Zeroizing::new(random()?);
        let key = PublicKey::of(&private_key);
        let identity = self.add(name, key, capabilities, topic, stamp)?;
        info!(name = identity.name, "issued an identity");
        Ok(AdminAnswer::Issued(Issued {
            identity,
            private_key,
            server_key: self.server_key,
        }))
    }

    /// Adds an identity holding `key` under a fresh id, issued the live
    /// topic named `topic` if any.
    fn add(
        &mut self,
        name: String,
        key: PublicKey,
        capabilities: Capabilities,
        topic: Option<String>,
        stamp: Stamp,
    ) -> Result<Identity, Failure> {
        let topic = topic.map(|topic| self.topic(&topic)).transpose()?;
        let id = IdentityId(random()?);
        let added = Change::AddIdentity {
            id,
            name: name.clone(),
            key,
            capabilities,
            topic,
        };
        self.apply(added, stamp)?;
        Ok(Identity {
            id,
            name,
            key,
            capabilities,
            topic,
            revoked: false,
        })
    }

    fn apply(&mut self, change: Change, stamp: Stamp) -> Result<(), Failure> {
        self.registry
            .apply_by(change, stamp.at, stamp.uid)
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
            error!(?id, "the topic just changed is gone from the registry");
            Failure::Unavailable
        })?;
        Ok(AdminAnswer::Topic(topic))
    }

    fn topic(&self, name: &str) -> Result<TopicId, Failure> {
        self.registry()?
            .topic_named(name)
            .map(|topic| topic.id)
            .ok_or(Failure::Refused(Some(Refusal::UnknownTopic)))
    }

    fn identity(&self, name: &str) -> Result<Identity, Failure> {
        self.registry()?
            .live_identity(name)
            .cloned()
            .ok_or(Failure::Refused(Some(Refusal::UnknownIdentity)))
    }
}

/// Returns random bytes from the operating system, for an id or a key.
impl Drop for Admin<'_> {
    fn drop(&mut self) {
        if let Some(operation) = self.operation.take() {
            match self.registry.end_operation() {
                Ok(()) => info!(?operation, "ended the operation with its connection"),
                Err(error) => error!(%error, ?operation, "cannot end the operation"),
            }
        }
    }
}

fn random<const N: usize>() -> Result<[u8; N], Failure> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|error| {
        error!(%error, "the operating system's random source failed");
        Failure::Unavailable
    })?;
    Ok(bytes)
}
