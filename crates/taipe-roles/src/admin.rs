//! The admin server's role: carries out the admin CLI's requests on the
//! topic registry, the only writer of it.

use taipe_core::index::Timestamp;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{
    Capabilities, Change, ChangeError, Identity, PublicKey, Refusal, Registry, RegistryWrite, Topic,
};
use taipe_wire::admin::{AdminAnswer, AdminRequest, Failure, Issued, Listed, PAGE};
use taipe_wire::noise::public_key;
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
        let registry = self.registry.registry().map_err(|error| {
            error!(%error, "cannot read the registry");
            Failure::Unavailable
        })?;
        match request {
            AdminRequest::CreateTopic { name } => {
                let id = TopicId(random()?);
                let created = Change::CreateTopic {
                    id,
                    name: name.clone(),
                };
                self.apply(created, stamp)?;
                Ok(AdminAnswer::Topic(Topic {
                    id,
                    name,
                    deleted: false,
                }))
            }
            AdminRequest::RenameTopic { name, new_name } => {
                let id = Self::topic(&registry, &name)?;
                let renamed = Change::RenameTopic {
                    id,
                    name: new_name.clone(),
                };
                self.apply(renamed, stamp)?;
                Ok(AdminAnswer::Topic(Topic {
                    id,
                    name: new_name,
                    deleted: false,
                }))
            }
            AdminRequest::DeleteTopic { name } => {
                let id = Self::topic(&registry, &name)?;
                self.apply(Change::DeleteTopic { id }, stamp)?;
                Ok(AdminAnswer::Topic(Topic {
                    id,
                    name,
                    deleted: true,
                }))
            }
            AdminRequest::ListTopics { after } => Ok(AdminAnswer::Topics(page(
                registry
                    .topics()
                    .filter(|topic| after.is_none_or(|after| topic.id > after))
                    .cloned(),
            ))),
            AdminRequest::ReadAudit { after } => {
                let records = self.registry.audit(after, PAGE + 1).map_err(|error| {
                    error!(%error, "cannot read the audit log");
                    Failure::Unavailable
                })?;
                Ok(AdminAnswer::Audit(page(records.into_iter())))
            }
            identity => self.answer_identity(identity, &registry, stamp),
        }
    }

    fn answer_identity(
        &mut self,
        request: AdminRequest,
        registry: &Registry,
        stamp: Stamp,
    ) -> Result<AdminAnswer, Failure> {
        match request {
            AdminRequest::IssueIdentity {
                name,
                capabilities,
                topic,
            } => {
                let private_key = Zeroizing::new(random()?);
                let key = PublicKey(public_key(&private_key));
                let identity = self.add(registry, name, key, capabilities, topic, stamp)?;
                info!(name = identity.name, "issued an identity");
                Ok(AdminAnswer::Issued(Issued {
                    identity,
                    private_key,
                    server_key: self.server_key,
                }))
            }
            AdminRequest::GrantIdentity {
                name,
                key,
                capabilities,
                topic,
            } => Ok(AdminAnswer::Identity(self.add(
                registry,
                name,
                key,
                capabilities,
                topic,
                stamp,
            )?)),
            AdminRequest::SetCapabilities { name, capabilities } => {
                let identity = Self::identity(registry, &name)?;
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
                let identity = Self::identity(registry, &name)?;
                self.apply(Change::RevokeIdentity { id: identity.id }, stamp)?;
                Ok(AdminAnswer::Identity(Identity {
                    revoked: true,
                    ..identity
                }))
            }
            AdminRequest::ListIdentities { after } => Ok(AdminAnswer::Identities(page(
                registry
                    .identities()
                    .filter(|identity| after.is_none_or(|after| identity.id > after))
                    .cloned(),
            ))),
            AdminRequest::CreateTopic { .. }
            | AdminRequest::RenameTopic { .. }
            | AdminRequest::DeleteTopic { .. }
            | AdminRequest::ListTopics { .. }
            | AdminRequest::ReadAudit { .. } => unreachable!("answered by `answer`"),
        }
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

    /// Adds an identity holding `key` under a fresh id, issued the live
    /// topic named `topic` if any.
    fn add(
        &mut self,
        registry: &Registry,
        name: String,
        key: PublicKey,
        capabilities: Capabilities,
        topic: Option<String>,
        stamp: Stamp,
    ) -> Result<Identity, Failure> {
        let topic = topic
            .map(|topic| Self::topic(registry, &topic))
            .transpose()?;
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

    fn topic(registry: &Registry, name: &str) -> Result<TopicId, Failure> {
        registry
            .live_topic(name)
            .map(|topic| topic.id)
            .ok_or(Failure::Refused(Some(Refusal::UnknownTopic)))
    }

    fn identity(registry: &Registry, name: &str) -> Result<Identity, Failure> {
        registry
            .live_identity(name)
            .cloned()
            .ok_or(Failure::Refused(Some(Refusal::UnknownIdentity)))
    }
}

/// Returns the first [`PAGE`] of `items`, and whether more follow.
fn page<T>(items: impl Iterator<Item = T>) -> Listed<T> {
    let mut items: Vec<T> = items.take(PAGE + 1).collect();
    let more = items.len() > PAGE;
    items.truncate(PAGE);
    Listed { items, more }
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
