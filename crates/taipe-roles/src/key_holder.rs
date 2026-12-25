//! Key holder: the process beside a front that holds the server's private
//! keys. It answers the hellos its front reads, with a reply carrying the
//! connection's request and response keys, its lifetime and the key
//! holder's start nonce, and mints a ticket for each hello it answers, for
//! the ACL server to admit.

use std::cmp::Ordering;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use serde::{Deserialize, Serialize};
use taipe_ipc::{IncarnationId, Method, Protocol, Reply, Sent, Stream, serve_ticking};
use taipe_wire::auth::{ConnectionId, ConnectionKeyRoot, Ticket, TicketKey};
use taipe_wire::noise::{Answer, Limits, ServerKeys, StartNonce};
use taipe_wire::{Random, RandomError};
use tracing::error;

use crate::heartbeat::{Beating, ProcessHeartbeat};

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

/// Asks the key holder to answer `hello`, the bytes of a hello the front's
/// reader holds, under the keys whose indices are `candidates`.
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
    /// [`ServerKeys::open`], and a hello longer than it opened as.
    type Response = Option<Handshaken>;
}

/// What the key holder makes of a hello it opened.
#[derive(Serialize, Deserialize)]
pub enum Handshaken {
    /// The hello is `len` bytes long, more than the front passed, and
    /// decrypted under the key whose index is `key`. Nothing was drawn or
    /// minted for it.
    Longer { key: u32, len: usize },
    /// The answer the front replies and serves the connection from, and the
    /// ticket it hands the ACL server.
    Answered { answer: Answer, ticket: Ticket },
}

/// Answers one front's hellos to the listener of `L`'s service.
pub struct Server<L> {
    keys: ServerKeys,
    ticket_key: TicketKey,
    root: ConnectionKeyRoot,
    limits: L,
    /// The connection TTL, in nanoseconds.
    ttl: u64,
    start_nonce: StartNonce,
    random: Arc<dyn Random + Send + Sync>,
}

impl<L: Limits> Server<L> {
    /// Answers hellos to `keys` with replies announcing `limits`, each
    /// connection's request and response keys, derived from `root`, its
    /// lifetime, drawn between half of `ttl` and `ttl`, and the start nonce
    /// it draws now, and seals their tickets under `ticket_key`. It draws
    /// what it needs from `random`.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] if it cannot draw the start nonce.
    pub fn new(
        keys: ServerKeys,
        ticket_key: TicketKey,
        root: ConnectionKeyRoot,
        limits: L,
        ttl: Duration,
        random: Arc<dyn Random + Send + Sync>,
    ) -> Result<Self, RandomError> {
        Ok(Self {
            keys,
            ticket_key,
            root,
            limits,
            ttl: u64::try_from(ttl.as_nanos()).unwrap_or(u64::MAX),
            start_nonce: StartNonce::draw(L::LISTENER, &*random)?,
            random,
        })
    }

    /// Answers the front's requests on `stream` until it closes, beating
    /// `heartbeat` at least `every` while it waits and serving from its
    /// first tick. Blocks the calling thread.
    ///
    /// # Errors
    ///
    /// Returns what [`serve_ticking`] returns.
    pub fn serve(
        &self,
        stream: &mut dyn Stream,
        incarnation: IncarnationId,
        max_frame: usize,
        clock: &dyn Clock,
        heartbeat: &dyn ProcessHeartbeat,
        every: Duration,
    ) -> Result<(), taipe_ipc::Error> {
        serve_ticking::<KeyHolder>(
            stream,
            None,
            incarnation,
            max_frame,
            clock,
            &mut Beating::serving(heartbeat, every),
            |request, reply| self.dispatch(request, reply, clock),
        )
    }

    /// Answers `request` through `reply`, minting tickets at `clock`'s time.
    ///
    /// # Errors
    ///
    /// Returns what [`Reply::answer`] returns.
    pub fn dispatch<'a>(
        &self,
        request: Request,
        reply: Reply<'a, KeyHolder>,
        clock: &dyn Clock,
    ) -> Result<Sent<'a>, taipe_ipc::Error> {
        match request {
            Request::Handshake(handshake) => reply.answer(handshake, |handshake| {
                self.handshake(&handshake, clock.now())
            }),
        }
    }

    /// Answers `request` as [`Handshake`] asks, minting its ticket at `now`.
    pub fn handshake(&self, request: &Handshake, now: Instant) -> Option<Handshaken> {
        let opened = self
            .keys
            .open::<L>(&request.hello, &request.candidates, &self.random)?;
        match request.hello.len().cmp(&opened.len) {
            Ordering::Greater => return None,
            Ordering::Less => {
                return Some(Handshaken::Longer {
                    key: opened.key,
                    len: opened.len,
                });
            }
            Ordering::Equal => {}
        }
        let mut connection = [0; ConnectionId::LEN];
        let mut nonce = [0; Ticket::NONCE_LEN];
        let mut lifetime = [0; size_of::<u64>()];
        let drawn = self
            .random
            .fill(&mut connection)
            .and_then(|()| self.random.fill(&mut nonce))
            .and_then(|()| self.random.fill(&mut lifetime));
        let lifetime = match drawn {
            Ok(()) => self.lifetime(u64::from_le_bytes(lifetime)),
            Err(error) => {
                error!(%error, "cannot draw a ticket's connection id, lifetime and nonce");
                return None;
            }
        };
        let connection = ConnectionId(connection);
        let connection_keys = self.root.keys(connection);
        let answered = match opened.reply(
            &self.limits,
            &connection_keys,
            lifetime,
            self.start_nonce,
            &*self.random,
        ) {
            Ok(answered) => answered,
            Err(error) => {
                error!(%error, "cannot answer a hello");
                return None;
            }
        };
        let ticket = Ticket::seal(
            &self.ticket_key,
            nonce,
            connection,
            lifetime,
            L::LISTENER,
            now.as_nanos(),
            &answered.hello,
        );
        Some(Handshaken::Answered {
            answer: answered.answer,
            ticket,
        })
    }

    /// Returns the lifetime `random` draws, in nanoseconds: uniform between
    /// half the TTL and the TTL, but for a bias of at most the TTL in 2⁶⁴.
    fn lifetime(&self, random: u64) -> u64 {
        let half = self.ttl / 2;
        half + random % (self.ttl - half + 1)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use taipe_wire::OsRandom;
    use taipe_wire::noise::ServerKey;
    use taipe_wire::query;
    use zeroize::Zeroizing;

    use super::*;

    fn server_key() -> ServerKey {
        ServerKey::new(Zeroizing::new([42; 32]))
    }

    fn server(ttl: Duration) -> Server<query::Limits> {
        Server::new(
            server_key().into(),
            TicketKey::new(Zeroizing::new([5; TicketKey::LEN])),
            ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN])),
            query::Limits { max_in_flight: 1 },
            ttl,
            Arc::new(OsRandom),
        )
        .unwrap()
    }

    proptest! {
        #[test]
        fn a_lifetime_lies_between_half_the_ttl_and_the_ttl(ttl: u64, random: u64) {
            let lifetime = server(Duration::from_nanos(ttl)).lifetime(random);
            prop_assert!(ttl / 2 <= lifetime && lifetime <= ttl, "{lifetime}");
        }
    }

    #[test]
    fn draws_reach_half_the_ttl_and_the_ttl_then_wrap_around() {
        for ttl in [0, 1, 2, 3, 120_000_000_000, u64::MAX] {
            let server = server(Duration::from_nanos(ttl));
            let span = ttl - ttl / 2;
            assert_eq!(server.lifetime(0), ttl / 2, "{ttl}");
            assert_eq!(server.lifetime(span), ttl, "{ttl}");
            assert_eq!(server.lifetime(span + 1), ttl / 2, "{ttl}");
        }
    }

    #[test]
    fn a_ttl_longer_than_a_u64_of_nanoseconds_draws_up_to_the_longest_one() {
        let server = server(Duration::MAX);
        assert_eq!(server.lifetime(u64::MAX / 2 + 1), u64::MAX);
    }
}
