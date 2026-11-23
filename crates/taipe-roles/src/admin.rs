//! The admin server's role: carries out the admin CLI's requests on the
//! topic registry, the only writer of it.

use taipe_core::index::Timestamp;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Capabilities, Change, ChangeError, Identity, PublicKey, Refusal, Registry, RegistryWrite,
    Topic, TopicState,
};
use taipe_wire::admin::{AdminAnswer, AdminRequest, Failure, Issued, Listed, PAGE};
use tracing::{error, info};
use zeroize::Zeroizing;

/// Carries out admin requests on `registry`, issuing credentials that pin
/// `server_key`, the server's static public key.
pub struct Admin<'a> {
    registry: &'a mut dyn RegistryWrite,
    server_key: [u8; 32],
}

/// Who made a request and when, as the audit log records each change.
#[derive(Clone, Copy, Debug)]
pub struct Stamp {
    /// The Unix user that sent it, when known.
    pub uid: Option<u32>,
    pub at: Timestamp,
}

impl<'a> Admin<'a> {
    pub fn new(registry: &'a mut dyn RegistryWrite, server_key: [u8; 32]) -> Self {
        Self {
            registry,
            server_key,
        }
    }

    /// Carries out `request`, sent as `stamp` says, and returns its answer.
    pub fn answer(&mut self, request: AdminRequest, stamp: Stamp) -> Result<AdminAnswer, Failure> {
        match request {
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
fn random<const N: usize>() -> Result<[u8; N], Failure> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|error| {
        error!(%error, "the operating system's random source failed");
        Failure::Unavailable
    })?;
    Ok(bytes)
}
