use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::num::NonZeroUsize;
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied, Registry, RegistryRead};
use taipe_ipc::{IncarnationId, Monotonic, serve};
use taipe_wire::auth::{ConnectionId, Listener, Ticket, TicketKey, Unopened};
use taipe_wire::noise::{HASH_LEN, Hello, KEY_LEN};
use tracing::{debug, error, info};

use super::{Acl, AclError, Admit, Admitted, Authorize, Closed, Refused, Service, dispatch};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// What the front's requests may take; every other access is denied.
    /// Set by the server for each listener rather than configured, as it
    /// keeps the two listeners' identities apart.
    #[serde(skip)]
    pub accesses: Vec<Access>,
    /// How far a handshake's timestamp may be from the server's clock, such
    /// as `2m`.
    #[serde(
        default = "Config::default_freshness",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub freshness: Duration,
    /// Hellos recorded per identity within the freshness window. Past them
    /// the oldest is forgotten, and no hello as old as it is accepted.
    #[serde(default = "Config::default_recorded")]
    pub recorded: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            accesses: Vec::new(),
            freshness: Self::default_freshness(),
            recorded: Self::default_recorded(),
        }
    }
}

impl Config {
    fn default_freshness() -> Duration {
        Duration::from_secs(120)
    }

    fn default_recorded() -> usize {
        256
    }
}

/// What an ACL server opens and checks tickets with, given by the server
/// rather than configured.
pub struct Tickets {
    /// The ticket key of its group's start, which its key holder seals
    /// tickets under.
    pub key: TicketKey,
    /// The listener of its front.
    pub listener: Listener,
    /// How long a ticket is admitted after it was minted: the longest a
    /// front gives a handshake.
    pub handshake_timeout: Duration,
    /// The public key of the server's primary key; an identity whose hello
    /// was to any other is reported.
    pub primary: [u8; KEY_LEN],
}

/// The caps on the connections an ACL server records, taken from its
/// front's section of the configuration.
#[derive(Clone, Copy, Debug)]
pub struct Caps {
    /// Connections recorded at once.
    pub connections: NonZeroUsize,
    /// Connections recorded at once for one identity.
    pub per_identity: NonZeroUsize,
}

/// Answers one front's tickets and requests from the registry, read again
/// whenever it changed, and records the connections it admits until each
/// is closed or fenced.
pub struct Server<'a> {
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    accesses: Vec<Access>,
    freshness: Duration,
    recorded: usize,
    tickets: Tickets,
    started: jiff::Timestamp,
    accepted: HashMap<IdentityId, Accepted>,
    /// Identities reported as reaching the server through a previous key.
    on_previous: HashSet<IdentityId>,
    table: Table,
}

/// Why a ticket is refused, which only the ACL server's log tells.
#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error(transparent)]
    Unopened(#[from] Unopened),
    #[error("the ticket was minted longer ago than a handshake may take")]
    Late,
    #[error("the ticket is for another listener")]
    OtherListener,
    #[error("the ticket's connection is recorded already")]
    Recorded,
    #[error("the timestamp is outside the freshness window")]
    Stale,
    #[error("no identity has this key")]
    UnknownKey,
    #[error("the identity is revoked")]
    Revoked,
    #[error("the identity holds none of the accesses this listener serves")]
    NoAccess,
    #[error("the hello was recorded before, or is older than those still recorded")]
    Replayed,
    #[error("cannot read the registry: {0}")]
    Storage(String),
}

/// The hellos of one identity it recorded: those still in the freshness
/// window, and a horizon at or below which every other one lies.
struct Accepted {
    horizon: jiff::Timestamp,
    hellos: BTreeSet<(jiff::Timestamp, [u8; HASH_LEN])>,
}

impl Accepted {
    /// Records `hello`, unless it was recorded before or lies at or below the
    /// horizon. Hellos older than `oldest`, and the oldest past `cap`, are
    /// forgotten, raising the horizon to each.
    fn record(&mut self, hello: &Hello, oldest: jiff::Timestamp, cap: usize) -> bool {
        while self.hellos.first().is_some_and(|&(at, _)| at < oldest) {
            self.forget_oldest();
        }
        if hello.timestamp <= self.horizon || !self.hellos.insert((hello.timestamp, hello.hash)) {
            return false;
        }
        while self.hellos.len() > cap {
            self.forget_oldest();
        }
        true
    }

    fn forget_oldest(&mut self) {
        if let Some((at, _)) = self.hellos.pop_first() {
            self.horizon = self.horizon.max(at);
        }
    }
}

/// The connection table: the connections recorded, each with its identity
/// and its hello's timestamp, within the caps.
struct Table {
    caps: Caps,
    /// Whether a hello fences its identity's connections whose hellos are
    /// older, as on the ingest listener.
    fencing: bool,
    /// The identity of each connection recorded.
    connections: HashMap<ConnectionId, IdentityId>,
    /// Each identity's connections recorded, with their hellos' timestamps.
    by_identity: HashMap<IdentityId, Vec<(ConnectionId, jiff::Timestamp)>>,
}

impl Table {
    fn new(caps: Caps, fencing: bool) -> Self {
        Self {
            caps,
            fencing,
            connections: HashMap::new(),
            by_identity: HashMap::new(),
        }
    }

    fn contains(&self, connection: ConnectionId) -> bool {
        self.connections.contains_key(&connection)
    }

    /// Records `connection` as `identity`'s, its hello sent at `hello`,
    /// fencing the identity's connections whose hellos are older, unless
    /// that leaves more connections recorded than a cap allows.
    fn record(
        &mut self,
        connection: ConnectionId,
        identity: IdentityId,
        hello: jiff::Timestamp,
    ) -> Admitted {
        let live = self
            .by_identity
            .get(&identity)
            .map_or(&[][..], Vec::as_slice);
        let fenced: Vec<ConnectionId> = if self.fencing {
            live.iter()
                .filter(|&&(_, at)| at < hello)
                .map(|&(fenced, _)| fenced)
                .collect()
        } else {
            Vec::new()
        };
        if self.connections.len() - fenced.len() >= self.caps.connections.get()
            || live.len() - fenced.len() >= self.caps.per_identity.get()
        {
            return Admitted::Busy;
        }
        for &fenced in &fenced {
            self.forget(fenced);
        }
        self.connections.insert(connection, identity);
        self.by_identity
            .entry(identity)
            .or_default()
            .push((connection, hello));
        Admitted::Accepted { identity, fenced }
    }

    /// Deletes `connection` from the connections recorded, if it is there.
    fn forget(&mut self, connection: ConnectionId) {
        let Some(identity) = self.connections.remove(&connection) else {
            return;
        };
        let of_identity = self
            .by_identity
            .get_mut(&identity)
            .expect("a recorded connection is listed under its identity");
        of_identity.retain(|&(recorded, _)| recorded != connection);
        if of_identity.is_empty() {
            self.by_identity.remove(&identity);
        }
    }
}

impl<'a> Server<'a> {
    /// Starts a server that admits only tickets that open with `tickets` and
    /// hellos newer than `started`, recording connections up to `caps`.
    pub fn new(
        registry: &'a mut dyn RegistryRead,
        config: Config,
        tickets: Tickets,
        caps: Caps,
        started: jiff::Timestamp,
    ) -> Self {
        Self {
            registry,
            seen: Registry::default(),
            accesses: config.accesses,
            freshness: config.freshness,
            recorded: config.recorded,
            table: Table::new(caps, tickets.listener == Listener::Ingest),
            tickets,
            started,
            accepted: HashMap::new(),
            on_previous: HashSet::new(),
        }
    }

    /// Answers the front's requests on `stream` until it closes.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Acl>(stream, None, incarnation, max_frame, |request, reply| {
            dispatch(self, request, reply)
        })
    }

    /// Answers `admit` as [`Service::admit`] does, with `now` as the server's
    /// clock and `clock` as the time on the clock tickets are minted by.
    ///
    /// # Errors
    ///
    /// Returns [`Refused`] if the ticket is not admitted.
    pub fn admit_at(
        &mut self,
        Admit { ticket }: &Admit,
        now: jiff::Timestamp,
        clock: Monotonic,
    ) -> Result<Admitted, Refused> {
        match self.check_ticket(ticket, now, clock) {
            Ok((identity, hello)) => Ok(self.record(ticket.connection, identity, &hello)),
            Err(refusal) => {
                Self::report_refusal("admit", &refusal, matches!(refusal, Refusal::Storage(_)));
                Err(Refused)
            }
        }
    }

    fn check_ticket(
        &mut self,
        ticket: &Ticket,
        now: jiff::Timestamp,
        clock: Monotonic,
    ) -> Result<(IdentityId, Hello), Refusal> {
        self.refresh().map_err(Refusal::Storage)?;
        let hello = ticket.open(&self.tickets.key)?;
        let age = Duration::from_nanos(clock.0.saturating_sub(ticket.minted));
        if age > self.tickets.handshake_timeout {
            return Err(Refusal::Late);
        }
        if self.table.contains(ticket.connection) {
            return Err(Refusal::Recorded);
        }
        if ticket.listener != self.tickets.listener {
            return Err(Refusal::OtherListener);
        }
        if now.duration_since(hello.timestamp).unsigned_abs() > self.freshness {
            return Err(Refusal::Stale);
        }
        let identity = self
            .seen
            .identity_by_key(&hello.key)
            .ok_or(Refusal::UnknownKey)?;
        if identity.revoked {
            return Err(Refusal::Revoked);
        }
        if !self
            .accesses
            .iter()
            .any(|&access| identity.capabilities.allows(access))
        {
            return Err(Refusal::NoAccess);
        }
        let id = identity.id;
        let oldest = now
            .checked_sub(self.freshness)
            .unwrap_or(jiff::Timestamp::MIN);
        let started = self.started;
        let accepted = self.accepted.entry(id).or_insert_with(|| Accepted {
            horizon: started,
            hellos: BTreeSet::new(),
        });
        if !accepted.record(&hello, oldest, self.recorded) {
            return Err(Refusal::Replayed);
        }
        Ok((id, hello))
    }

    /// Records `connection` in the connection table, and reports a previous
    /// key if the table accepts it.
    fn record(
        &mut self,
        connection: ConnectionId,
        identity: IdentityId,
        hello: &Hello,
    ) -> Admitted {
        let admitted = self.table.record(connection, identity, hello.timestamp);
        if let Admitted::Accepted { .. } = admitted {
            self.report_previous(identity, &hello.server);
        }
        admitted
    }

    /// Reports `identity` the first time it is admitted through a previous
    /// key, `server` being the key its hello was to, so that the operator
    /// knows whom dropping that key would cut off.
    fn report_previous(&mut self, identity: IdentityId, server: &[u8; KEY_LEN]) {
        if *server != self.tickets.primary && self.on_previous.insert(identity) {
            info!(
                ?identity,
                server_key = hex::encode(server),
                "an identity pins a previous key"
            );
        }
    }

    fn refresh(&mut self) -> Result<(), String> {
        if let Some(registry) = self.registry.refresh().map_err(|error| error.to_string())? {
            self.seen = registry;
        }
        Ok(())
    }

    fn report_refusal(method: &str, refused: &dyn std::error::Error, failed: bool) {
        if failed {
            error!(method, error = %refused, "request failed");
        } else {
            debug!(method, error = %refused, "request refused");
        }
    }
}

impl Service for Server<'_> {
    fn admit(&mut self, request: Admit) -> Result<Admitted, Refused> {
        self.admit_at(&request, jiff::Timestamp::now(), Monotonic::now())
    }

    fn closed(&mut self, Closed { connection }: Closed) {
        self.table.forget(connection);
    }

    fn authorize(
        &mut self,
        Authorize { identity, access }: Authorize,
    ) -> Result<TopicId, AclError> {
        let authorized = self.refresh().map_err(AclError::Storage).and_then(|()| {
            if self.accesses.contains(&access) {
                Ok(self.seen.authorize(identity, access)?)
            } else {
                Err(Denied::Lacks(access).into())
            }
        });
        if let Err(refused) = &authorized {
            Self::report_refusal(
                "authorize",
                refused,
                matches!(refused, AclError::Storage(_)),
            );
        }
        authorized
    }
}
