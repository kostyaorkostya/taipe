use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied, Registry, RegistryRead};
use taipe_ipc::{IncarnationId, Monotonic, serve};
use taipe_wire::auth::{Listener, Ticket, TicketKey, Unopened};
use taipe_wire::noise::{HASH_LEN, Hello, KEY_LEN};
use tracing::{debug, error, info};

use super::{Acl, AclError, Admit, Authorize, Refused, Service, dispatch};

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

/// Answers one front's tickets and requests from the registry, read again
/// whenever it changed.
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
    #[error("the timestamp is outside the freshness window")]
    Stale,
    #[error("no identity has this key")]
    UnknownKey,
    #[error("the identity is revoked")]
    Revoked,
    #[error("the identity holds none of the accesses this listener serves")]
    NoAccess,
    #[error("the hello was admitted before, or is older than those still recorded")]
    Replayed,
    #[error("cannot read the registry: {0}")]
    Storage(String),
}

/// The hellos of one identity that were admitted: those still in the
/// freshness window, and a horizon at or below which every other one lies.
struct Accepted {
    horizon: jiff::Timestamp,
    hellos: BTreeSet<(jiff::Timestamp, [u8; HASH_LEN])>,
}

impl Accepted {
    /// Records `hello`, unless it was admitted before or lies at or below the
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

impl<'a> Server<'a> {
    /// Starts a server that admits only tickets that open with `tickets` and
    /// hellos newer than `started`.
    pub fn new(
        registry: &'a mut dyn RegistryRead,
        config: Config,
        tickets: Tickets,
        started: jiff::Timestamp,
    ) -> Self {
        Self {
            registry,
            seen: Registry::default(),
            accesses: config.accesses,
            freshness: config.freshness,
            recorded: config.recorded,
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
    ) -> Result<IdentityId, Refused> {
        match self.check_ticket(ticket, now, clock) {
            Ok((identity, hello)) => {
                self.report_previous(identity, &hello.server);
                Ok(identity)
            }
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
    fn admit(&mut self, request: Admit) -> Result<IdentityId, Refused> {
        self.admit_at(&request, jiff::Timestamp::now(), Monotonic::now())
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
