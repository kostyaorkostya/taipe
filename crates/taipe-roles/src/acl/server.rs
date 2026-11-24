use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Write};
use std::time::Duration;

use serde::Deserialize;
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Access, Denied, Registry, RegistryRead};
use taipe_ipc::{IncarnationId, serve};
use tracing::{debug, error};

use super::{Acl, AclError, Authorize, Hello, Refused, Service, dispatch};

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

/// Answers one front's handshakes and requests from the registry, read again
/// whenever it changed.
pub struct Server<'a> {
    registry: &'a mut dyn RegistryRead,
    seen: Registry,
    accesses: Vec<Access>,
    freshness: Duration,
    recorded: usize,
    started: jiff::Timestamp,
    accepted: HashMap<IdentityId, Accepted>,
}

/// The hellos of one identity that were answered: those still in the
/// freshness window, and a horizon at or below which every other one lies.
struct Accepted {
    horizon: jiff::Timestamp,
    hellos: BTreeSet<(jiff::Timestamp, [u8; 32])>,
}

impl Accepted {
    /// Records `hello`, unless it was answered before or lies at or below the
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
    /// Starts a server that accepts only handshakes newer than `started`.
    pub fn new(
        registry: &'a mut dyn RegistryRead,
        config: Config,
        started: jiff::Timestamp,
    ) -> Self {
        Self {
            registry,
            seen: Registry::default(),
            accesses: config.accesses,
            freshness: config.freshness,
            recorded: config.recorded,
            started,
            accepted: HashMap::new(),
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

    /// Answers `hello` as [`Service::hello`] does, with `now` as the server's
    /// clock.
    ///
    /// # Errors
    ///
    /// Returns [`Refused`] if the handshake gets no reply.
    pub fn hello_at(&mut self, hello: Hello, now: jiff::Timestamp) -> Result<IdentityId, Refused> {
        let accepted = self.check_hello(&hello, now);
        if let Err(refused) = &accepted {
            Self::report_refusal("hello", refused, matches!(refused, Refused::Storage(_)));
        }
        accepted
    }

    fn check_hello(&mut self, hello: &Hello, now: jiff::Timestamp) -> Result<IdentityId, Refused> {
        self.refresh().map_err(Refused::Storage)?;
        let identity = self
            .seen
            .identity_by_key(&hello.key)
            .ok_or(Refused::UnknownKey)?;
        if identity.revoked {
            return Err(Refused::Revoked);
        }
        if !self
            .accesses
            .iter()
            .any(|&access| identity.capabilities.allows(access))
        {
            return Err(Refused::NoAccess);
        }
        if now.duration_since(hello.timestamp).unsigned_abs() > self.freshness {
            return Err(Refused::Stale);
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
        if !accepted.record(hello, oldest, self.recorded) {
            return Err(Refused::Replayed);
        }
        Ok(id)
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
    fn hello(&mut self, request: Hello) -> Result<IdentityId, Refused> {
        self.hello_at(request, jiff::Timestamp::now())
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
