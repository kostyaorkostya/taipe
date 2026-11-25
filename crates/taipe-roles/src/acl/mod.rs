//! ACL: a front asks its ACL server which identity a ticket admits and which
//! topic each request may reach, and tells it which connections closed.

mod server;

use serde::{Deserialize, Serialize};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied};
use taipe_ipc::{Method, Protocol, Reply, Sent};
use taipe_wire::auth::{ConnectionId, Ticket};

pub use server::{Caps, Config, Server, Tickets};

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
    Closed(Closed),
}

/// Asks whether the connection that `ticket` names may be served, and as
/// which identity. A connection accepted stays recorded until a [`Closed`]
/// names it or a newer hello fences it.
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

/// Tells the ACL server that the connection it recorded as `connection` is
/// closed.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Closed {
    pub connection: ConnectionId,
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

impl From<Closed> for Request {
    fn from(closed: Closed) -> Self {
        Self::Closed(closed)
    }
}

impl Method<Acl> for Admit {
    type Response = Result<Admitted, Refused>;
}

impl Method<Acl> for Authorize {
    type Response = Result<TopicId, AclError>;
}

impl Method<Acl> for Closed {
    type Response = ();
}

/// What answers the ACL protocol's methods.
pub trait Service {
    fn admit(&mut self, request: Admit) -> Result<Admitted, Refused>;
    fn authorize(&mut self, request: Authorize) -> Result<TopicId, AclError>;
    fn closed(&mut self, request: Closed);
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
        Request::Closed(request) => reply.answer(request, |request| service.closed(request)),
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum AclError {
    #[error(transparent)]
    Denied(#[from] Denied),
    #[error("cannot read the registry: {0}")]
    Storage(String),
}

/// What the ACL server answers a ticket it does not refuse.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Admitted {
    /// The connection is recorded as `identity`'s, and the identity's
    /// connections in `fenced` are not: their hellos are older.
    Accepted {
        identity: IdentityId,
        fenced: Vec<ConnectionId>,
    },
    /// The connection is over a cap on connections, so it is not recorded,
    /// though its hello is.
    Busy,
}

impl Admitted {
    /// Bytes an answer to [`Admit`] takes in a channel frame besides the
    /// connection ids it fences: the channel's framing of a response, the
    /// `Result` and `Admitted` tags, the identity, and the list's length as
    /// a varint of at most 10 bytes.
    const FRAMING: usize = taipe_ipc::ANSWER_FRAMING + 1 + 1 + size_of::<IdentityId>() + 10;

    /// Returns the most connections an answer to [`Admit`] can fence and
    /// still fit a channel frame of `frame` bytes.
    #[must_use]
    pub fn most_fenced(frame: usize) -> usize {
        frame.saturating_sub(Self::FRAMING) / ConnectionId::LEN
    }
}

/// A ticket the ACL server refuses. Why stays in the ACL server's
/// log: its front, which discards the connection without a word, learns
/// nothing about the hello it could not read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
#[error("the ticket is refused")]
pub struct Refused;
