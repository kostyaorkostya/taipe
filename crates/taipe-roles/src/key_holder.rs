//! Key holder: the process beside a front that holds the server's private
//! keys. It answers the hellos its front reads, with a reply carrying the
//! connection's request and response keys, and mints a ticket for each
//! hello it answers, for the ACL server to admit.

use std::io::{Read, Write};

use serde::{Deserialize, Serialize};
use taipe_ipc::{IncarnationId, Method, Monotonic, Protocol, serve};
use taipe_wire::auth::{ConnectionId, ConnectionKeyRoot, Ticket, TicketKey};
use taipe_wire::noise::{Answer, Limits, ServerKeys};
use tracing::error;

/// The channel between a front and its key holder.
pub struct KeyHolder;

impl Protocol for KeyHolder {
    const NAME: &'static str = "key-holder";
    const SECRET_RESPONSES: bool = true;
    type Request = Request;
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Request {
    Handshake(Handshake),
}

/// Asks the key holder to answer `hello`, a hello as the front's reader
/// passes it on, under the keys whose indices are `candidates`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Handshake {
    pub hello: Vec<u8>,
    pub candidates: Vec<u32>,
}

impl From<Handshake> for Request {
    fn from(handshake: Handshake) -> Self {
        Self::Handshake(handshake)
    }
}

impl Method<KeyHolder> for Handshake {
    /// `None` if the key holder does not answer the hello: see
    /// [`ServerKeys::answer`].
    type Response = Option<Handshaken>;
}

/// An answered hello: the answer the front replies and serves the
/// connection from, and the ticket it hands the ACL server.
#[derive(Serialize, Deserialize)]
pub struct Handshaken {
    pub answer: Answer,
    pub ticket: Ticket,
}

/// Answers one front's hellos to the listener of `L`'s service.
pub struct Server<L> {
    keys: ServerKeys,
    ticket_key: TicketKey,
    root: ConnectionKeyRoot,
    limits: L,
}

impl<L: Limits> Server<L> {
    /// Answers hellos to `keys` with replies announcing `limits` and each
    /// connection's request and response keys, derived from `root`, and
    /// seals their tickets under `ticket_key`.
    pub fn new(
        keys: ServerKeys,
        ticket_key: TicketKey,
        root: ConnectionKeyRoot,
        limits: L,
    ) -> Self {
        Self {
            keys,
            ticket_key,
            root,
            limits,
        }
    }

    /// Answers the front's requests on `stream` until it closes. Blocks the
    /// calling thread.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &self,
        stream: &mut (impl Read + Write),
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<KeyHolder>(
            stream,
            None,
            incarnation,
            max_frame,
            |request, reply| match request {
                Request::Handshake(handshake) => reply.answer(handshake, |handshake| {
                    self.handshake(&handshake, Monotonic::now())
                }),
            },
        )
    }

    /// Answers `request` as [`Handshake`] asks, minting its ticket at `now`.
    pub fn handshake(&self, request: &Handshake, now: Monotonic) -> Option<Handshaken> {
        let mut connection = [0; ConnectionId::LEN];
        let mut nonce = [0; Ticket::NONCE_LEN];
        if let Err(error) =
            getrandom::fill(&mut connection).and_then(|()| getrandom::fill(&mut nonce))
        {
            error!(%error, "cannot draw a ticket's connection id and nonce");
            return None;
        }
        let connection = ConnectionId(connection);
        let connection_keys = self.root.keys(connection);
        let answered = match self.keys.answer(
            &request.hello,
            &request.candidates,
            &self.limits,
            &connection_keys,
        ) {
            Ok(answered) => answered?,
            Err(error) => {
                error!(%error, "cannot answer a hello");
                return None;
            }
        };
        let ticket = Ticket::seal(
            &self.ticket_key,
            nonce,
            connection,
            L::LISTENER,
            now.0,
            &answered.hello,
        );
        Some(Handshaken {
            answer: answered.answer,
            ticket,
        })
    }
}
