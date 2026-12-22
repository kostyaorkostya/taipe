use std::collections::{BTreeSet, HashMap, HashSet};

use std::num::NonZeroUsize;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use serde::Deserialize;
use taipe_core::log::IdentityId;
use taipe_core::registry::{Access, Capability, Denied, Registry, RegistryRead};
use taipe_ipc::{Handler, IncarnationId, Reply, Sent, Share, Stream, Tick};
use taipe_wire::auth::{
    Authorized, ConnectionId, DenialVoucher, ListVoucher, Listener, Method, Ticket, TicketKey,
    Unopened, Voucher, VoucherKey,
};
use taipe_wire::noise::{HASH_LEN, Hello, KEY_LEN};
use taipe_wire::query::ListArgs;
use tracing::{debug, error, info};

use crate::heartbeat::{Beating, ProcessHeartbeat};

use super::{
    Acl, Admit, Admitted, Authorize, AuthorizeList, Closed, Refused, Request, Service,
    Unauthorized, dispatch,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The capabilities the listener serves: a hello is admitted only from
    /// an identity holding one. Set by the server for each listener rather
    /// than configured, as it keeps the two listeners' identities apart.
    #[serde(skip)]
    pub capabilities: Vec<Capability>,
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
            capabilities: Vec::new(),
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

/// What an ACL server issues vouchers with: its group's voucher key and how
/// long vouchers hold.
pub struct Vouchers {
    /// The voucher key of its group's start, which its worker checks
    /// vouchers with.
    pub key: VoucherKey,
    /// How long a search's voucher holds once issued: the search budget.
    pub search: Duration,
    /// How long a show's voucher holds once issued: the show budget.
    pub show: Duration,
    /// How long a head's or an append's voucher holds past the end of its
    /// connection's lifetime: the ingest front's drain timeout.
    pub drain: Duration,
}

impl Vouchers {
    /// Returns when the voucher for a request of `method` issued at `now`
    /// on a connection whose lifetime ends at `lifetime_end` expires, in
    /// nanoseconds of `CLOCK_MONOTONIC`, or the last nanosecond a `u64`
    /// holds if that is later.
    fn expiry(&self, method: Method, lifetime_end: u64, now: Instant) -> u64 {
        let (from, holds) = match method {
            Method::Head | Method::Append => (lifetime_end, self.drain),
            Method::Search => (now.as_nanos(), self.search),
            Method::Show | Method::List => (now.as_nanos(), self.show),
        };
        from.saturating_add(u64::try_from(holds.as_nanos()).unwrap_or(u64::MAX))
    }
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
/// is closed or fenced or its lifetime ends.
pub struct Server<'a> {
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    capabilities: Vec<Capability>,
    freshness: Duration,
    recorded: usize,
    tickets: Tickets,
    vouchers: Vouchers,
    started: jiff::Timestamp,
    clock: &'a dyn Clock,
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
    #[error("the ticket's connection is past the end of its lifetime")]
    LifetimeEnded,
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
    #[error("the identity holds none of the capabilities this listener serves")]
    NoAccess,
    #[error("the hello was recorded before, or is older than those still recorded")]
    Replayed,
    #[error("cannot read the registry: {0}")]
    Storage(String),
}

/// Why a request gets no voucher, which only the ACL server's log tells in
/// full.
#[derive(Debug, thiserror::Error)]
enum Unvouched {
    #[error("the connection is not recorded")]
    Unrecorded,
    #[error("request {id} does not follow request {last}")]
    Stale { id: u64, last: u64 },
    #[error("the method is another listener's")]
    OtherListener,
    #[error("a list is authorized only as a list")]
    ListAsRequest,
    #[error("the bytes are not one list request")]
    NotAList,
    #[error("the list breaks a rule: {0}")]
    Invalid(String),
    #[error(transparent)]
    Denied(Denied),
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

/// The connection table: the connections recorded, each with its identity,
/// its hello's timestamp, the end of its lifetime and its last id, within
/// the caps.
struct Table {
    caps: Caps,
    /// Whether a hello fences its identity's connections whose hellos are
    /// older, as on the ingest listener.
    fencing: bool,
    connections: HashMap<ConnectionId, Entry>,
    /// Each identity's connections recorded, with their hellos' timestamps.
    by_identity: HashMap<IdentityId, Vec<(ConnectionId, jiff::Timestamp)>>,
    /// The connections recorded, by the ends of their lifetimes.
    lifetime_ends: BTreeSet<(u64, ConnectionId)>,
}

/// A connection recorded: its identity, the end of its lifetime in
/// nanoseconds of `CLOCK_MONOTONIC`, and the id of its last request that
/// got past the connection's and the id's checks.
struct Entry {
    identity: IdentityId,
    lifetime_end: u64,
    last_id: Option<u64>,
}

impl Table {
    fn new(caps: Caps, fencing: bool) -> Self {
        Self {
            caps,
            fencing,
            connections: HashMap::new(),
            by_identity: HashMap::new(),
            lifetime_ends: BTreeSet::new(),
        }
    }

    fn contains(&self, connection: ConnectionId) -> bool {
        self.connections.contains_key(&connection)
    }

    /// Records `connection` as `identity`'s, its hello sent at `hello`,
    /// its lifetime ending at `lifetime_end`, fencing the identity's
    /// connections whose hellos are older, and returns those it fenced,
    /// unless that leaves more connections recorded than a cap allows: then
    /// `None`.
    fn record(
        &mut self,
        connection: ConnectionId,
        identity: IdentityId,
        hello: jiff::Timestamp,
        lifetime_end: u64,
    ) -> Option<Vec<ConnectionId>> {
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
            return None;
        }
        for &fenced in &fenced {
            self.forget(fenced);
        }
        self.connections.insert(
            connection,
            Entry {
                identity,
                lifetime_end,
                last_id: None,
            },
        );
        self.lifetime_ends.insert((lifetime_end, connection));
        self.by_identity
            .entry(identity)
            .or_default()
            .push((connection, hello));
        Some(fenced)
    }

    /// Deletes `connection` from the connections recorded, if it is there.
    fn forget(&mut self, connection: ConnectionId) {
        let Some(Entry {
            identity,
            lifetime_end,
            ..
        }) = self.connections.remove(&connection)
        else {
            return;
        };
        self.lifetime_ends.remove(&(lifetime_end, connection));
        let of_identity = self
            .by_identity
            .get_mut(&identity)
            .expect("a recorded connection is listed under its identity");
        of_identity.retain(|&(recorded, _)| recorded != connection);
        if of_identity.is_empty() {
            self.by_identity.remove(&identity);
        }
    }

    /// Deletes the connections whose lifetimes end at or before `now`.
    fn sweep(&mut self, now: Instant) {
        while let Some(&(lifetime_end, connection)) = self.lifetime_ends.first()
            && lifetime_end <= now.as_nanos()
        {
            self.lifetime_ends.pop_first();
            self.forget(connection);
        }
    }
}

impl<'a> Server<'a> {
    /// Starts a server that admits only tickets that open with `tickets` and
    /// hellos newer than `started`, recording connections up to `caps` until
    /// the end of each one's lifetime at the latest, and issues vouchers with
    /// `vouchers`, telling the time by `clock`.
    pub fn new(
        registry: &'a mut dyn RegistryRead,
        config: Config,
        tickets: Tickets,
        vouchers: Vouchers,
        caps: Caps,
        started: jiff::Timestamp,
        clock: &'a dyn Clock,
    ) -> Self {
        Self {
            registry,
            seen: Registry::default(),
            capabilities: config.capabilities,
            freshness: config.freshness,
            recorded: config.recorded,
            table: Table::new(caps, tickets.listener == Listener::Ingest),
            tickets,
            vouchers,
            started,
            clock,
            accepted: HashMap::new(),
            on_previous: HashSet::new(),
        }
    }

    /// Answers the front's requests on `stream` until it closes, beating
    /// `heartbeat` at least `every` while it waits. It serves once it has
    /// read the registry, which it tries again at each tick until it can.
    ///
    /// # Errors
    ///
    /// Returns what [`taipe_ipc::serve`] returns, and the error of a poll.
    pub fn serve(
        &mut self,
        stream: &mut dyn Stream,
        incarnation: IncarnationId,
        max_frame: usize,
        heartbeat: &dyn ProcessHeartbeat,
        every: Duration,
    ) -> Result<(), taipe_ipc::Error> {
        let clock = self.clock;
        let mut serving = Serving {
            server: self,
            beating: Beating::new(heartbeat, every),
            read: false,
        };
        let mut channels = taipe_ipc::Server::new(clock);
        channels.channel::<Acl>(stream, incarnation, Share::WHOLE, None, max_frame)?;
        channels
            .serve(&mut serving)
            .map(|_| ())
            .map_err(|failed| *failed.error)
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
        clock: Instant,
    ) -> Result<Admitted, Refused> {
        self.table.sweep(clock);
        match self.check_ticket(ticket, now, clock) {
            Ok((identity, hello)) => Ok(self.record(ticket, identity, &hello)),
            Err(refusal) => {
                Self::report_refusal("admit", &refusal, matches!(refusal, Refusal::Storage(_)));
                Err(Refused)
            }
        }
    }

    /// Answers `request` as [`Service::authorize`] does, with `now` as the
    /// time on the clock vouchers expire by.
    ///
    /// # Errors
    ///
    /// Returns [`Unauthorized`] if the request gets no voucher.
    pub fn authorize_at(
        &mut self,
        request: &Authorize,
        now: Instant,
    ) -> Result<Voucher, Unauthorized> {
        self.table.sweep(now);
        self.voucher(request, now).map_err(|unvouched| {
            self.unauthorized("authorize", &unvouched, |key| {
                key.deny(
                    request.connection,
                    request.topic,
                    request.method,
                    request.id,
                    request.hash,
                )
            })
        })
    }

    /// Answers `request` as [`Service::authorize_list`] does, with `now` as
    /// the time on the clock list vouchers expire by.
    ///
    /// # Errors
    ///
    /// Returns [`Unauthorized`] if the request gets no list voucher.
    pub fn authorize_list_at(
        &mut self,
        request: &AuthorizeList,
        now: Instant,
    ) -> Result<ListVoucher, Unauthorized> {
        self.table.sweep(now);
        let connection = request.connection;
        let Some((id, hash, list)) = ListArgs::read(&request.request) else {
            Self::report_refusal("authorize_list", &Unvouched::NotAList, false);
            return Err(Unauthorized::Refused);
        };
        self.list_voucher(connection, id, hash, list, now)
            .map_err(|unvouched| {
                self.unauthorized("authorize_list", &unvouched, |key| {
                    key.deny(connection, None, Method::List, id, hash)
                })
            })
    }

    /// Reports why a request asked with `call` gets no voucher or list
    /// voucher, and returns the answer that says so, with the denial voucher
    /// `deny` makes under the voucher key if the registry denies the request.
    fn unauthorized(
        &self,
        call: &str,
        unvouched: &Unvouched,
        deny: impl FnOnce(&VoucherKey) -> DenialVoucher,
    ) -> Unauthorized {
        Self::report_refusal(call, unvouched, matches!(unvouched, Unvouched::Storage(_)));
        match unvouched {
            Unvouched::Unrecorded
            | Unvouched::Stale { .. }
            | Unvouched::OtherListener
            | Unvouched::ListAsRequest
            | Unvouched::NotAList => Unauthorized::Refused,
            Unvouched::Denied(Denied::BeingArchived) | Unvouched::Storage(_) => {
                Unauthorized::Unavailable
            }
            Unvouched::Denied(_) | Unvouched::Invalid(_) => {
                Unauthorized::Denied(deny(&self.vouchers.key))
            }
        }
    }

    /// Checks the connection of the list of `id` and the id, recording the
    /// id, then the registry and the list, and returns its list voucher.
    fn list_voucher(
        &mut self,
        connection: ConnectionId,
        id: u64,
        hash: [u8; HASH_LEN],
        list: Result<ListArgs, String>,
        now: Instant,
    ) -> Result<ListVoucher, Unvouched> {
        let (identity, lifetime_end) = self.record_id(connection, Method::List, id)?;
        self.refresh().map_err(Unvouched::Storage)?;
        let ListArgs { after } = list.map_err(Unvouched::Invalid)?;
        let page = self.seen.list(identity, after).map_err(Unvouched::Denied)?;
        let expiry = self.vouchers.expiry(Method::List, lifetime_end, now);
        Ok(self.vouchers.key.list(connection, id, hash, expiry, page))
    }

    /// Checks that `connection` is recorded and that `id` follows its last
    /// id, records `id` as its last, then checks that its listener serves
    /// `method`, and returns its identity and the end of its lifetime.
    fn record_id(
        &mut self,
        connection: ConnectionId,
        method: Method,
        id: u64,
    ) -> Result<(IdentityId, u64), Unvouched> {
        let entry = self
            .table
            .connections
            .get_mut(&connection)
            .ok_or(Unvouched::Unrecorded)?;
        if let Some(last) = entry.last_id.filter(|&last| id <= last) {
            return Err(Unvouched::Stale { id, last });
        }
        entry.last_id = Some(id);
        if method.listener() != self.tickets.listener {
            return Err(Unvouched::OtherListener);
        }
        Ok((entry.identity, entry.lifetime_end))
    }

    /// Checks the connection and the id of `request`, recording the id, and
    /// then the method and the registry, and returns its voucher.
    fn voucher(&mut self, request: &Authorize, now: Instant) -> Result<Voucher, Unvouched> {
        let Authorize {
            connection,
            method,
            id,
            hash,
            topic: named,
        } = *request;
        let (identity, lifetime_end) = self.record_id(connection, method, id)?;
        let access = method.access().ok_or(Unvouched::ListAsRequest)?;
        self.refresh().map_err(Unvouched::Storage)?;
        let topic = self
            .seen
            .authorize(identity, access, named)
            .map_err(Unvouched::Denied)?;
        let expiry = self.vouchers.expiry(method, lifetime_end, now);
        Ok(self.vouchers.key.issue(Authorized {
            connection,
            identity,
            topic,
            named: access != Access::Write && named.is_some(),
            method,
            id,
            hash,
            expiry,
        }))
    }

    fn check_ticket(
        &mut self,
        ticket: &Ticket,
        now: jiff::Timestamp,
        clock: Instant,
    ) -> Result<(IdentityId, Hello), Refusal> {
        self.refresh().map_err(Refusal::Storage)?;
        let hello = ticket.open(&self.tickets.key)?;
        let age = Duration::from_nanos(clock.as_nanos().saturating_sub(ticket.minted));
        if age > self.tickets.handshake_timeout {
            return Err(Refusal::Late);
        }
        if ticket.lifetime_end() <= clock.as_nanos() {
            return Err(Refusal::LifetimeEnded);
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
            .capabilities
            .iter()
            .any(|&capability| self.seen.holds(identity, capability))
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

    /// Records the connection `ticket` names in the connection table, and,
    /// if the table accepts it, reports a previous key and gives a fence
    /// voucher for each connection `hello` fenced.
    fn record(&mut self, ticket: &Ticket, identity: IdentityId, hello: &Hello) -> Admitted {
        let recorded = self.table.record(
            ticket.connection,
            identity,
            hello.timestamp,
            ticket.lifetime_end(),
        );
        let Some(connections) = recorded else {
            return Admitted::Busy;
        };
        self.report_previous(identity, &hello.server);
        let at = u64::try_from(hello.timestamp.as_nanosecond())
            .expect("an opened ticket's timestamp is a u64 of nanoseconds since the epoch");
        let fences = connections
            .into_iter()
            .map(|fenced| self.vouchers.key.fence(fenced, at))
            .collect();
        Admitted::Accepted { identity, fences }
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

/// An ACL server serving its front: its ticks beat, and read the registry
/// until it has been read once.
struct Serving<'s, 'a> {
    server: &'s mut Server<'a>,
    beating: Beating<'s>,
    read: bool,
}

impl Handler<Acl> for Serving<'_, '_> {
    fn handle<'r>(
        &mut self,
        request: Request,
        reply: Reply<'r, Acl>,
    ) -> Result<Sent<'r>, taipe_ipc::Error> {
        dispatch(self.server, request, reply)
    }
}

impl Tick for Serving<'_, '_> {
    fn tick(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        self.beating.tick(now)?;
        if !self.read && self.server.refresh().is_ok() {
            self.read = true;
            self.beating.serve();
        }
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        self.beating.next_tick(now)
    }
}

impl Service for Server<'_> {
    fn admit(&mut self, request: Admit) -> Result<Admitted, Refused> {
        self.admit_at(&request, self.clock.wall(), self.clock.now())
    }

    fn closed(&mut self, Closed { connection }: Closed) {
        self.table.forget(connection);
    }

    fn authorize(&mut self, request: Authorize) -> Result<Voucher, Unauthorized> {
        self.authorize_at(&request, self.clock.now())
    }

    fn authorize_list(&mut self, request: AuthorizeList) -> Result<ListVoucher, Unauthorized> {
        self.authorize_list_at(&request, self.clock.now())
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use zeroize::Zeroizing;

    use super::*;

    fn vouchers(search: Duration, show: Duration, drain: Duration) -> Vouchers {
        Vouchers {
            key: VoucherKey::new(Zeroizing::new([4; VoucherKey::LEN])),
            search,
            show,
            drain,
        }
    }

    proptest! {
        #[test]
        fn a_voucher_expires_as_long_after_its_start_as_it_holds_or_at_the_last_u64(
            lifetime_end: u64,
            now: u64,
            search: u64,
            show: u64,
            drain: u64,
        ) {
            let vouchers = vouchers(
                Duration::from_nanos(search),
                Duration::from_nanos(show),
                Duration::from_nanos(drain),
            );
            for (method, from, holds) in [
                (Method::Head, lifetime_end, drain),
                (Method::Append, lifetime_end, drain),
                (Method::Search, now, search),
                (Method::Show, now, show),
                (Method::List, now, show),
            ] {
                let expected = (u128::from(from) + u128::from(holds)).min(u128::from(u64::MAX));
                let expiry = vouchers.expiry(method, lifetime_end, Instant::from_nanos(now));
                prop_assert_eq!(u128::from(expiry), expected, "{:?}", method);
            }
        }
    }

    #[test]
    fn a_voucher_held_longer_than_a_u64_of_nanoseconds_expires_at_the_last_one() {
        let vouchers = vouchers(Duration::MAX, Duration::MAX, Duration::MAX);
        for method in [
            Method::Head,
            Method::Append,
            Method::Search,
            Method::Show,
            Method::List,
        ] {
            assert_eq!(
                vouchers.expiry(method, 0, Instant::from_nanos(0)),
                u64::MAX,
                "{method:?}"
            );
        }
    }
}
