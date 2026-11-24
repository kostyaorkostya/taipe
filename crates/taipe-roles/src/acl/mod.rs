//! ACL: a front asks its ACL server which identity a ticket admits and which
//! topic each request may reach.

mod server;

use serde::{Deserialize, Serialize};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied};
use taipe_ipc::{Method, Protocol, Reply, Sent};
use taipe_wire::auth::Ticket;

pub use server::{Config, Server, Tickets};

/// The channel between a front and its ACL server.
pub struct Acl;

impl Protocol for Acl {
    const NAME: &'static str = "acl";
    type Request = Request;
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Request {
    Admit(Admit),
    Authorize(Authorize),
}

/// Asks whether the connection that `ticket` names may be served, and as
/// which identity.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Admit {
    pub ticket: Ticket,
}

/// Asks for the topic `identity` may reach with `access`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Authorize {
    pub identity: IdentityId,
    pub access: Access,
}

impl From<Admit> for Request {
    fn from(admit: Admit) -> Self {
        Self::Admit(admit)
    }
}

impl From<Authorize> for Request {
    fn from(authorize: Authorize) -> Self {
        Self::Authorize(authorize)
    }
}

impl Method<Acl> for Admit {
    type Response = Result<IdentityId, Refused>;
}

impl Method<Acl> for Authorize {
    type Response = Result<TopicId, AclError>;
}

/// What answers the ACL protocol's methods.
pub trait Service {
    fn admit(&mut self, request: Admit) -> Result<IdentityId, Refused>;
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
        Request::Admit(request) => reply.answer(request, |request| service.admit(request)),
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

/// A ticket the ACL server does not admit. Why stays in the ACL server's
/// log: its front, which discards the connection without a word, learns
/// nothing about the hello it could not read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
#[error("the ticket is refused")]
pub struct Refused;
