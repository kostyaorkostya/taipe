//! ACL: a front asks its ACL server who a handshake's key belongs to and
//! which topic each request may reach.

mod server;

use serde::{Deserialize, Serialize};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied, PublicKey};
use taipe_ipc::{Method, Protocol, Reply, Sent};

pub use server::{Config, Server};

/// The channel between a front and its ACL server.
pub struct Acl;

impl Protocol for Acl {
    const NAME: &'static str = "acl";
    type Request = Request;
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Request {
    Hello(Hello),
    Authorize(Authorize),
}

/// Asks whether a handshake from `key`, made at `timestamp` by the client's
/// clock, may be answered. `hash` is the handshake hash after the hello,
/// which a replay repeats and no other hello shares.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub key: PublicKey,
    pub timestamp: jiff::Timestamp,
    pub hash: [u8; 32],
}

/// Asks for the topic `identity` may reach with `access`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Authorize {
    pub identity: IdentityId,
    pub access: Access,
}

impl From<Hello> for Request {
    fn from(hello: Hello) -> Self {
        Self::Hello(hello)
    }
}

impl From<Authorize> for Request {
    fn from(authorize: Authorize) -> Self {
        Self::Authorize(authorize)
    }
}

impl Method<Acl> for Hello {
    type Response = Result<IdentityId, Refused>;
}

impl Method<Acl> for Authorize {
    type Response = Result<TopicId, AclError>;
}

/// What answers the ACL protocol's methods.
pub trait Service {
    fn hello(&mut self, request: Hello) -> Result<IdentityId, Refused>;
    fn authorize(&mut self, request: Authorize) -> Result<TopicId, AclError>;
}

/// Answers `request` with the `service` method it names.
///
/// # Errors
///
/// Returns what [`Reply::answer`] returns.
pub fn dispatch<'a>(
    service: &mut impl Service,
    request: Request,
    reply: Reply<'a, Acl>,
) -> Result<Sent<'a>, taipe_ipc::Error> {
    match request {
        Request::Hello(request) => reply.answer(request, |request| service.hello(request)),
        Request::Authorize(request) => reply.answer(request, |request| service.authorize(request)),
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum AclError {
    #[error(transparent)]
    Denied(#[from] Denied),
    #[error("cannot read the registry: {0}")]
    Storage(String),
}

/// Why a handshake gets no reply.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Refused {
    #[error("no identity has this key")]
    UnknownKey,
    #[error("the identity is revoked")]
    Revoked,
    #[error("the identity holds none of the accesses this listener serves")]
    NoAccess,
    #[error("the timestamp is outside the freshness window")]
    Stale,
    #[error("the hello was answered before, or is older than those still recorded")]
    Replayed,
    #[error("cannot read the registry: {0}")]
    Storage(String),
}
