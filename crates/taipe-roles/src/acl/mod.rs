//! ACL: a front asks its ACL server which identity a ticket admits and for
//! a voucher for each request, and tells it which connections closed.

mod server;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use taipe_core::log::{IdentityId, TopicId};
use taipe_ipc::{Method as Call, Protocol, Reply, Sent};
use taipe_wire::auth::{
    ConnectionId, DenialVoucher, FenceVoucher, ListVoucher, MAC_LEN, Method, Ticket, Voucher,
};
use taipe_wire::noise::HASH_LEN;

pub use server::{Caps, Config, Server, Tickets, Vouchers};

/// The channel between a front and its ACL server.
pub struct Acl;

impl Protocol for Acl {
    const NAME: &'static str = "acl";
    type Request = Request;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Request {
    Admit(Admit),
    Authorize(Authorize),
    AuthorizeList(AuthorizeList),
    Closed(Closed),
}

/// Asks whether the connection that `ticket` names may be served, and as
/// which identity. A connection accepted stays recorded until a [`Closed`]
/// names it, a newer hello fences it or the end of its lifetime passes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Admit {
    pub ticket: Ticket,
}

/// Asks for a voucher for the request of `method` and `id` on the
/// connection `connection`, whose messages, as its client sent them, hash
/// to `hash`, on `topic`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Authorize {
    pub connection: ConnectionId,
    pub method: Method,
    pub id: u64,
    pub hash: [u8; HASH_LEN],
    /// The topic the request names; `None` for a head or an append, and for
    /// a search or a show whose topic field is not 16 bytes.
    pub topic: Option<TopicId>,
}

/// Asks for a list voucher for the list request `request`, its client's
/// message as sent, length prefix included, on the connection
/// `connection`. The ACL server reads the request's id from it and hashes
/// it itself.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct AuthorizeList {
    pub connection: ConnectionId,
    pub request: Bytes,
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

impl From<AuthorizeList> for Request {
    fn from(authorize: AuthorizeList) -> Self {
        Self::AuthorizeList(authorize)
    }
}

impl From<Closed> for Request {
    fn from(closed: Closed) -> Self {
        Self::Closed(closed)
    }
}

impl Call<Acl> for Admit {
    type Response = Result<Admitted, Refused>;
}

impl Call<Acl> for Authorize {
    type Response = Result<Voucher, Unauthorized>;
}

impl Call<Acl> for AuthorizeList {
    type Response = Result<ListVoucher, Unauthorized>;
}

impl Call<Acl> for Closed {
    type Response = ();
}

/// What answers the ACL protocol's methods.
pub trait Service {
    fn admit(&mut self, request: Admit) -> Result<Admitted, Refused>;
    fn authorize(&mut self, request: Authorize) -> Result<Voucher, Unauthorized>;
    fn authorize_list(&mut self, request: AuthorizeList) -> Result<ListVoucher, Unauthorized>;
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
        Request::AuthorizeList(request) => {
            reply.answer(request, |request| service.authorize_list(request))
        }
        Request::Closed(request) => reply.answer(request, |request| service.closed(request)),
    }
}

/// Why the ACL server gives no voucher for a request. Why in more detail
/// stays in its log.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Unauthorized {
    /// The registry denies the identity the request: the denial voucher
    /// lets the worker answer it so.
    #[error("the registry denies the request")]
    Denied(DenialVoucher),
    /// The request may be allowed if sent again: the topic is being
    /// archived, or the registry could not be read.
    #[error("the request cannot be authorized now")]
    Unavailable,
    /// The request is not one the client may make on its connection: the
    /// connection is not recorded, as once it closed, was fenced or reached
    /// the end of its lifetime, its id does not follow the last, or its
    /// method is another listener's. Also a list asked with [`Authorize`],
    /// and bytes asked with [`AuthorizeList`] that are not a list request.
    #[error("the request is refused")]
    Refused,
}

/// What the ACL server answers a ticket it does not refuse.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Admitted {
    /// The connection is recorded as `identity`'s, and the identity's
    /// connections that `fences` name are not: their hellos are older.
    Accepted {
        identity: IdentityId,
        fences: Vec<FenceVoucher>,
    },
    /// The connection is over a cap on connections, so it is not recorded,
    /// though its hello is.
    Busy,
}

impl Admitted {
    /// Bytes an answer to [`Admit`] takes in a channel frame besides the
    /// fence vouchers it carries: the channel's framing of a response, the
    /// `Result` and `Admitted` tags, the identity, and the list's length as
    /// a varint of at most 10 bytes.
    const FRAMING: usize = taipe_ipc::ANSWER_FRAMING + 1 + 1 + size_of::<IdentityId>() + 10;
    /// Bytes a fence voucher takes at most: the connection id, the hello's
    /// timestamp as a varint of at most 10 bytes, and the tag.
    const FENCE: usize = ConnectionId::LEN + 10 + MAC_LEN;

    /// Returns the most connections an answer to [`Admit`] can fence and
    /// still fit a channel frame of `frame` bytes.
    #[must_use]
    pub fn most_fenced(frame: usize) -> usize {
        frame.saturating_sub(Self::FRAMING) / Self::FENCE
    }
}

/// A ticket the ACL server refuses. Why stays in the ACL server's
/// log: its front, which discards the connection without a word, learns
/// nothing about the hello it could not read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
#[error("the ticket is refused")]
pub struct Refused;
