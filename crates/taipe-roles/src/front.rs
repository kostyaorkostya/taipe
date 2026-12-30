//! What the ingest and query fronts share: accepting connections, capping
//! and timing their handshakes, passing hellos on to the key holder and
//! tickets and requests to the ACL server, telling the ACL server which
//! connections closed, sealing and opening frames, and draining when the
//! front stops.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt::{self, Display};
use std::future::{self, Future};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
use compio::runtime::CancelToken;
use futures_channel::oneshot;
use futures_util::future::{Either, select};
use local_event::Event;
use serde::Deserialize;
use taipe_core::log::IdentityId;
use taipe_ipc::{Client, Method, Unanswered};
use taipe_wire::Random;
use taipe_wire::auth::{ConnectionId, FenceVoucher, Ticket};
use taipe_wire::message::MAX_MESSAGE;
use taipe_wire::noise::{HelloReader, KEY_LEN, Transport};
use tracing::{debug, warn};

use crate::acl::{Acl, Admit, Admitted, Closed, Refused, Unauthorized};
use crate::fair::{Fair, Turn};
use crate::key_holder::{Handshake, Handshaken, KeyHolder};

/// Bytes read from an established connection at once.
const READ_CHUNK: usize = 16 << 10;
/// Bytes read from a connection still shaking hands at once: more than a
/// hello's worth, which is about 2.5 KiB, so a handshake costs little.
const HANDSHAKE_CHUNK: usize = 4 << 10;
/// Capacity past which a connection's buffers are given back once used, so
/// that a large answer leaves nothing behind.
const KEPT_CAPACITY: usize = MAX_MESSAGE;
/// How long the accept loop waits after the listener failed, as when the
/// process is out of descriptors, before it accepts again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Where a front's connections come from: a TCP listener, or in tests one
/// that needs no network.
pub trait Listener {
    /// A connection, whose halves must make progress independently, as
    /// those of `UnixStream` and `TcpStream` do.
    type Stream: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite> + 'static;

    /// Returns the next connection, with where it came from, or `Ok(None)` once
    /// the listener has ended permanently.
    fn accept(&self) -> impl Future<Output = io::Result<Option<(Self::Stream, Source)>>>;
}

impl Listener for TcpListener {
    type Stream = TcpStream;

    async fn accept(&self) -> io::Result<Option<(TcpStream, Source)>> {
        let (stream, address) = Self::accept(self).await?;
        Ok(Some((stream, address.ip().into())))
    }
}

/// Where a connection comes from: an IPv4 address, the /64 an IPv6 address is
/// in, or the web server.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Source {
    V4(Ipv4Addr),
    /// The upper 64 bits of the address.
    V6(u64),
    Web,
}

impl Source {
    fn prefix(self) -> Prefix {
        match self {
            Self::V4(address) => Prefix::V4(address.to_bits() >> 8),
            Self::V6(upper) => Prefix::V6(upper >> 16),
            Self::Web => Prefix::Web,
        }
    }
}

/// The network a [`Source`] is in, as far as sharing the key holder between
/// sources goes: an IPv4 /24, an IPv6 /48, or a prefix of its own for the web
/// server, so that a network holding many addresses gets no more of it than
/// one holding a single address.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum Prefix {
    /// The upper 24 bits of the address.
    V4(u32),
    /// The upper 48 bits of the address.
    V6(u64),
    Web,
}

impl From<IpAddr> for Source {
    /// An IPv4 address that a dual-stack socket reports mapped into IPv6 is
    /// its IPv4 address, as every such address shares one /64.
    fn from(address: IpAddr) -> Self {
        match address.to_canonical() {
            IpAddr::V4(address) => Self::V4(address),
            IpAddr::V6(address) => Self::V6((address.to_bits() >> 64) as u64),
        }
    }
}

impl Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V4(address) => address.fmt(f),
            Self::V6(prefix) => write!(f, "{}/64", Ipv6Addr::from_bits(u128::from(*prefix) << 64)),
            Self::Web => f.write_str("web"),
        }
    }
}

/// How a front accepts connections and lets them go: the `accepting`
/// section of either front's configuration.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accepting {
    /// Handshakes in progress at once, past which the front stops accepting.
    #[serde(default = "Accepting::default_max_handshakes")]
    pub max_handshakes: NonZeroUsize,
    /// Handshakes in progress at once from one source, past which a new
    /// connection from it is closed unread. Over TCP a source is an IPv4
    /// address or an IPv6 /64.
    #[serde(default = "Accepting::default_max_handshakes_per_source")]
    pub max_handshakes_per_source: NonZeroUsize,
    /// The least time a connection is given for its handshake, such as `30s`.
    /// The time itself is drawn once per server, between this and the most.
    #[serde(
        default = "Accepting::default_handshake_timeout_min",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_min: Duration,
    /// The most time a connection is given for its handshake, such as `90s`.
    #[serde(
        default = "Accepting::default_handshake_timeout_max",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub handshake_timeout_max: Duration,
    /// How long a stopping front waits for its connections to finish what
    /// they read before it drops them, such as `10s`.
    #[serde(
        default = "Accepting::default_drain_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub drain_timeout: Duration,
    /// How long one write to a client may take before the front drops the
    /// connection, such as `30s`: a client that stops reading holds its
    /// connection and buffers no longer.
    #[serde(
        default = "Accepting::default_write_timeout",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub write_timeout: Duration,
}

impl Default for Accepting {
    fn default() -> Self {
        Self {
            max_handshakes: Self::default_max_handshakes(),
            max_handshakes_per_source: Self::default_max_handshakes_per_source(),
            handshake_timeout_min: Self::default_handshake_timeout_min(),
            handshake_timeout_max: Self::default_handshake_timeout_max(),
            drain_timeout: Self::default_drain_timeout(),
            write_timeout: Self::default_write_timeout(),
        }
    }
}

/// Why an [`Accepting`] section is refused.
#[derive(Debug, thiserror::Error)]
#[error("accepting.handshake_timeout_min must not be longer than handshake_timeout_max")]
pub struct HandshakeTimeout;

impl Accepting {
    /// Checks what the fields' types cannot.
    ///
    /// # Errors
    ///
    /// Returns [`HandshakeTimeout`] if the least handshake timeout exceeds the
    /// most.
    pub fn validate(&self) -> Result<(), HandshakeTimeout> {
        if self.handshake_timeout_min > self.handshake_timeout_max {
            return Err(HandshakeTimeout);
        }
        Ok(())
    }

    fn default_max_handshakes() -> NonZeroUsize {
        const { NonZeroUsize::new(128).unwrap() }
    }

    fn default_max_handshakes_per_source() -> NonZeroUsize {
        const { NonZeroUsize::new(16).unwrap() }
    }

    fn default_handshake_timeout_min() -> Duration {
        Duration::from_secs(30)
    }

    fn default_handshake_timeout_max() -> Duration {
        Duration::from_secs(90)
    }

    fn default_drain_timeout() -> Duration {
        Duration::from_secs(10)
    }

    fn default_write_timeout() -> Duration {
        Duration::from_secs(30)
    }

    /// Draws the time a connection is given for its handshake, once per
    /// server, so that how long a bad hello is held tells nothing about the
    /// hello and does not vary between connections for a prober to sample.
    fn handshake_timeout(&self, random: &dyn Random) -> Duration {
        let spread = self
            .handshake_timeout_max
            .saturating_sub(self.handshake_timeout_min);
        let spread_ms = u64::try_from(spread.as_millis()).unwrap_or(u64::MAX);
        let mut bytes = [0; size_of::<u64>()];
        let drawn = random.fill(&mut bytes).map_or(0, |()| {
            u64::from_le_bytes(bytes) % spread_ms.saturating_add(1)
        });
        self.handshake_timeout_min + Duration::from_millis(drawn)
    }
}

/// The state of a front that its connections share, whatever protocol they
/// speak past the handshake.
pub(crate) struct Gate {
    /// The public keys of the server's keys, the primary key first. A hello
    /// is passed to the key holder with each as a candidate, so only their
    /// count is read.
    keys: Vec<[u8; KEY_LEN]>,
    key_holder: Rc<KeyHolderCalls>,
    fences: Rc<Fences>,
    accepting: Accepting,
    handshake_timeout: Duration,
    /// Fired when the front stops: handshakes in progress end, and a
    /// connection that completes one is closed at once.
    stopping: CancelToken,
    /// Fired when the drain times out: every connection ends where it is.
    aborting: CancelToken,
    /// Connections the accept loop serves, until each task ends.
    tasks: Cell<usize>,
    task_ended: Event,
    random: Rc<dyn Random>,
    clock: Rc<dyn Clock>,
}

impl Gate {
    /// Reads hellos to the server's keys whose public keys are `keys`, the
    /// primary key first, and answers those `key_holder` answers once `acl`
    /// admits their tickets. Hellos from sources admitted recently, at most
    /// `max_recent` of them, go to the key holder first; an admission counts
    /// as recent for an hour, or for `connection_ttl` if that is longer. It
    /// draws the handshake timeout and the transports' padding from `random`,
    /// and tells the time by `clock`.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part its front hands the gate"
    )]
    pub fn new(
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<Acl>,
        accepting: Accepting,
        max_recent: usize,
        connection_ttl: Duration,
        random: Rc<dyn Random>,
        clock: Rc<dyn Clock>,
    ) -> Self {
        let recent = Recent::new(max_recent, connection_ttl);
        Self {
            keys,
            key_holder: KeyHolderCalls::new(
                key_holder,
                recent,
                accepting.max_handshakes.get(),
                Rc::clone(&clock),
            ),
            fences: Rc::new(Fences {
                acl,
                connections: RefCell::default(),
                calls: Cell::new(0),
                admitting: RefCell::default(),
                taken: Event::new(),
            }),
            accepting,
            handshake_timeout: accepting.handshake_timeout(&*random),
            stopping: CancelToken::new(),
            aborting: CancelToken::new(),
            tasks: Cell::new(0),
            task_ended: Event::new(),
            random,
            clock,
        }
    }

    /// Asks the ACL server for a voucher for `request`, an
    /// [`Authorize`](crate::acl::Authorize) or an
    /// [`AuthorizeList`](crate::acl::AuthorizeList), as
    /// [`Fences::authorize`] does.
    pub fn authorize<M, V>(
        &self,
        request: M,
    ) -> impl Future<Output = Result<Result<V, Unauthorized>, taipe_ipc::Error>> + use<M, V>
    where
        M: Method<Acl, Response = Result<V, Unauthorized>>,
    {
        self.fences.authorize(request)
    }

    /// Returns the clock the front tells the time by.
    pub fn clock(&self) -> &Rc<dyn Clock> {
        &self.clock
    }

    /// Returns how long one write to a client may take.
    pub fn write_timeout(&self) -> Duration {
        self.accepting.write_timeout
    }

    /// Returns whether the front is stopping, so that a connection that
    /// completes its handshake now is closed at once.
    pub fn is_stopping(&self) -> bool {
        self.stopping.is_cancelled()
    }
}

/// A front past the handshake: what it does with each connection its gate
/// lets in.
pub(crate) trait Front: 'static {
    fn gate(&self) -> &Gate;

    /// Serves the connection of `identity` from `source`, whose handshake
    /// just completed and which the ACL server recorded, until it ends.
    /// `reply` is handshake message 2, to send before the first frame.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part the gate hands an established connection"
    )]
    fn established(
        &self,
        identity: IdentityId,
        source: Source,
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> impl Future<Output = io::Result<()>>;

    /// Sends `reply`, handshake message 2, to a connection from `source`
    /// over a cap on connections, then ends it as busy.
    fn busy(
        &self,
        source: Source,
        transport: Transport,
        reply: Vec<u8>,
        writer: impl AsyncWrite,
    ) -> impl Future<Output = io::Result<()>>;

    /// Ends every open connection once it has answered what it read, as the
    /// server is going away.
    fn shut_down(&self);

    /// Accepts connections on `listener` and serves each on a task of its
    /// own, until `stop` resolves; then drains them.
    ///
    /// Each gets the server's handshake timeout from when it is accepted. At
    /// the cap on handshakes in progress the front stops accepting, so that
    /// new connections wait in the listener's backlog holding nothing; past
    /// the cap for one source a new connection from it is closed before
    /// anything is read from it, which tells a prober only that it opened
    /// too many.
    async fn accept_until<L: Listener>(self: &Rc<Self>, listener: L, stop: impl Future<Output = ()>)
    where
        Self: Sized,
    {
        let gate = self.gate();
        let handshakes = Rc::new(Handshakes {
            max_per_source: gate.accepting.max_handshakes_per_source.get(),
            count: Cell::new(0),
            by_source: RefCell::default(),
            ended: Event::new(),
        });
        let mut stop = pin!(stop);
        loop {
            let room = until(&handshakes.ended, || {
                handshakes.count.get() < gate.accepting.max_handshakes.get()
            });
            if let Either::Right(((), _)) = select(pin!(room), stop.as_mut()).await {
                return self.drain().await;
            }
            let accepted = match select(pin!(listener.accept()), stop.as_mut()).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right(((), _)) => return self.drain().await,
            };
            let (stream, source) = match accepted {
                Ok(Some(accepted)) => accepted,
                Ok(None) => return self.drain().await,
                Err(error) => {
                    warn!(%error, "cannot accept a connection");
                    compio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            };
            let Some(slot) = HandshakeSlot::take(&handshakes, source) else {
                debug!(%source, "too many handshakes from one source");
                continue;
            };
            let deadline = gate.clock.now() + gate.handshake_timeout;
            let task = TaskGuard::new(self);
            compio::runtime::spawn(async move {
                if let Err(error) = task.0.serve(stream, deadline, slot).await {
                    debug!(%source, %error, "connection failed");
                }
            })
            .detach();
        }
    }

    /// Stops the accept loop's connections: those shaking hands close at
    /// once, the others end once they have answered what they read. Those
    /// still open after the drain timeout are dropped where they are.
    /// Returns once none is left.
    async fn drain(&self) {
        let gate = self.gate();
        gate.stopping.clone().cancel();
        self.shut_down();
        let drained = until(&gate.task_ended, || gate.tasks.get() == 0);
        if compio::time::timeout(gate.accepting.drain_timeout, drained)
            .await
            .is_ok()
        {
            return;
        }
        warn!(
            connections = gate.tasks.get(),
            "dropping connections still open after the drain timeout"
        );
        gate.aborting.clone().cancel();
        until(&gate.task_ended, || gate.tasks.get() == 0).await;
    }

    /// Serves a connection on `stream` until it ends or the drain timeout
    /// drops it, counting it among the handshakes in progress through `slot`
    /// until its handshake ends. The handshake must complete by `deadline`,
    /// or the connection closes as it would after a bad hello.
    async fn serve<S: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>>(
        &self,
        stream: S,
        deadline: Instant,
        slot: HandshakeSlot,
    ) -> io::Result<()> {
        let gate = self.gate();
        let served = async {
            let (mut reader, writer) = stream.split();
            let source = slot.source;
            let handshake = compio::time::timeout(
                deadline.saturating_duration_since(gate.clock.now()),
                gate.handshake(&mut reader, deadline, source),
            );
            let established = match select(pin!(handshake), gate.stopping.clone().wait()).await {
                Either::Left((Ok(established), _)) => established?,
                Either::Left((Err(_), _)) | Either::Right(_) => None,
            };
            drop(slot);
            let Some((admission, transport, reply)) = established else {
                return Ok(());
            };
            match admission {
                Admission::Accepted { identity, recorded } => {
                    self.established(identity, source, recorded, transport, reply, reader, writer)
                        .await
                }
                Admission::Busy => self.busy(source, transport, reply, writer).await,
            }
        };
        match select(pin!(served), gate.aborting.clone().wait()).await {
            Either::Left((served, _)) => served,
            Either::Right(((), _)) => Ok(()),
        }
    }
}

impl Gate {
    /// Reads the client's hello and, once the key holder answers it and the
    /// ACL server answers its ticket and does not refuse it, returns the ACL
    /// server's answer with the transport and message 2. A hello that is bad
    /// or refused, or after which the client sends bytes before its reply,
    /// gets no reply: everything after it is read and discarded until the
    /// client hangs up, when this returns `None`.
    async fn handshake(
        &self,
        reader: &mut impl AsyncRead,
        deadline: Instant,
        source: Source,
    ) -> io::Result<Option<Established>> {
        let hello = RefCell::new(HelloReader::default());
        let arrived = Event::new();
        let reading = async {
            let mut chunk = Vec::with_capacity(HANDSHAKE_CHUNK);
            loop {
                chunk.clear();
                let BufResult(read, back) = reader.read(chunk).await;
                chunk = back;
                if read? == 0 {
                    return io::Result::Ok(());
                }
                hello.borrow_mut().push(&chunk);
                arrived.notify_all();
            }
        };
        let answering = async {
            until(&arrived, || hello.borrow().is_reached()).await;
            match self.answer(&hello, &arrived, deadline, source).await {
                Some(established) => established,
                None => future::pending().await,
            }
        };
        // Dropping `reading` once a hello is admitted can drop a read in
        // progress with bytes in it: only a client that breaks the protocol
        // sends any before the reply.
        match select(pin!(reading), pin!(answering)).await {
            Either::Left((read, _)) => read.map(|()| None),
            Either::Right((established, _)) => Ok(Some(established)),
        }
    }

    /// Has the key holder answer the hello `hello` holds, whose Noise
    /// message has arrived, by `deadline`, under every key and then, once
    /// the hello is whole if it was not, under the key it decrypted under;
    /// then has the ACL server admit its ticket, unless bytes arrived past
    /// the hello before either answered. An acceptance counts `source` among
    /// the sources admitted recently. Returns `None` if the hello gets no
    /// reply.
    async fn answer(
        &self,
        hello: &RefCell<HelloReader>,
        arrived: &Event,
        deadline: Instant,
        source: Source,
    ) -> Option<Established> {
        let every = (0..).zip(&self.keys).map(|(index, _)| index).collect();
        let (answer, ticket) = match self.call(hello, every, deadline, source).await? {
            Handshaken::Answered { answer, ticket } => (answer, ticket),
            Handshaken::Longer { key, len } => {
                hello.borrow_mut().told(len);
                until(arrived, || {
                    let hello = hello.borrow();
                    hello.is_whole() || hello.is_discarding()
                })
                .await;
                let Handshaken::Answered { answer, ticket } =
                    self.call(hello, vec![key], deadline, source).await?
                else {
                    return None;
                };
                (answer, ticket)
            }
        };
        if hello.borrow().is_discarding() {
            debug!(%source, "bytes arrived after a hello, before its reply");
            return None;
        }
        let admission = self.admit(ticket).await;
        if let Ok(Ok(Admission::Accepted { .. })) = admission {
            self.key_holder.admitted(source);
        }
        match admission {
            Ok(Ok(_)) if hello.borrow().is_discarding() => {
                debug!(%source, "bytes arrived after a hello, before its reply");
                None
            }
            Ok(Ok(admission)) => {
                let (transport, reply) = answer.into_parts(Rc::clone(&self.random));
                Some((admission, transport, reply))
            }
            Ok(Err(Refused)) => {
                debug!(%source, "hello refused");
                None
            }
            Err(error) => {
                warn!(%error, "the ACL server did not answer a ticket");
                None
            }
        }
    }

    /// Has the key holder answer the bytes `hello` holds when the call's
    /// turn comes, under the keys whose indices are `candidates`, by
    /// `deadline`. Returns `None` if it does not answer, or if `hello` is
    /// discarding by then. An answer with a ticket tells `hello` that the
    /// hello is as long as the bytes passed.
    async fn call(
        &self,
        hello: &RefCell<HelloReader>,
        candidates: Vec<u32>,
        deadline: Instant,
        source: Source,
    ) -> Option<Handshaken> {
        let passed = Cell::new(0);
        let held = || {
            let hello = hello.borrow();
            passed.set(hello.held().len());
            (!hello.is_discarding()).then(|| hello.held().to_vec())
        };
        match self
            .key_holder
            .call(candidates, &held, deadline, source)
            .await
        {
            Ok(Some(answered @ Handshaken::Answered { .. })) => {
                hello.borrow_mut().told(passed.get());
                Some(answered)
            }
            Ok(handshaken) => handshaken,
            Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)) => None,
            Err(error) => {
                warn!(%error, "the key holder did not answer a hello");
                None
            }
        }
    }

    /// Asks the ACL server to admit `ticket` on a task of its own, which
    /// runs to the answer even once nobody waits for it, so that a connection
    /// the ACL server records is reported closed whatever became of its
    /// handshake.
    fn admit(
        &self,
        ticket: Ticket,
    ) -> impl Future<Output = Result<Result<Admission, Refused>, taipe_ipc::Error>> + use<> {
        let connection = ticket.connection;
        let lifetime_end = Instant::from_nanos(ticket.lifetime_end());
        let fence = self.fences.listed(connection);
        let number = self.fences.number();
        self.fences.admitting.borrow_mut().insert(number);
        let call = self.fences.acl.call(Admit { ticket });
        let fences = Rc::clone(&self.fences);
        let (answer, answered) = oneshot::channel();
        compio::runtime::spawn(async move {
            let admission = fences.admitted(connection, lifetime_end, fence, call.await);
            fences.admitting.borrow_mut().remove(&number);
            fences.taken.notify_all();
            let _ = answer.send(admission);
        })
        .detach();
        async move {
            answered
                .await
                .expect("a ticket being admitted runs while anyone waits for its answer")
        }
    }
}

/// What the ACL server answered a ticket it did not refuse, as the front
/// holds it.
enum Admission {
    Accepted {
        identity: IdentityId,
        recorded: Recorded,
    },
    Busy,
}

/// Each connection whose ticket is with the ACL server or was accepted, with
/// what fencing it sets, and the channel to the ACL server, with the
/// `Admit`s on it whose answers are not taken yet.
struct Fences {
    acl: Client<Acl>,
    connections: RefCell<HashMap<ConnectionId, Rc<Fence>>>,
    /// How many `Admit`s, `Authorize`s and `AuthorizeList`s were asked:
    /// each call's number, in the order the calls are made, which is the
    /// order of their answers.
    calls: Cell<u64>,
    /// The numbers of the `Admit`s whose answers are not taken yet.
    admitting: RefCell<BTreeSet<u64>>,
    /// Notified when an `Admit`'s answer is taken.
    taken: Event,
}

impl Fences {
    /// Asks the ACL server for a voucher or a list voucher for `request`
    /// before returning, so that calls are made in the order of these
    /// calls. A refusal is returned only once the answers of the `Admit`s
    /// asked before it are taken: a connection one of them fenced then shows
    /// as fenced.
    fn authorize<M, V>(
        self: &Rc<Self>,
        request: M,
    ) -> impl Future<Output = Result<Result<V, Unauthorized>, taipe_ipc::Error>> + use<M, V>
    where
        M: Method<Acl, Response = Result<V, Unauthorized>>,
    {
        let fences = Rc::clone(self);
        let call = fences.number();
        let answer = fences.acl.call(request);
        async move {
            let answer = answer.await;
            if let Ok(Err(Unauthorized::Refused)) = answer {
                until(&fences.taken, || {
                    fences
                        .admitting
                        .borrow()
                        .first()
                        .is_none_or(|&admit| admit > call)
                })
                .await;
            }
            answer
        }
    }

    /// Returns the number of the call about to be made.
    fn number(&self) -> u64 {
        let number = self.calls.get();
        self.calls.set(number + 1);
        number
    }

    /// Lists `connection` before its ticket is passed on, so that an answer
    /// fencing it finds it whichever of the two answers is taken first.
    fn listed(&self, connection: ConnectionId) -> Rc<Fence> {
        let fence = Rc::new(Fence {
            token: CancelToken::new(),
            voucher: Cell::new(None),
        });
        self.connections
            .borrow_mut()
            .insert(connection, Rc::clone(&fence));
        fence
    }

    /// Takes the ACL server's `answer` to the ticket of `connection`, whose
    /// lifetime ends at `lifetime_end`, listed with `fence`: fences each
    /// connection an acceptance gives a fence voucher for, and keeps
    /// `connection` listed only if it is accepted.
    fn admitted(
        self: &Rc<Self>,
        connection: ConnectionId,
        lifetime_end: Instant,
        fence: Rc<Fence>,
        answer: Result<Result<Admitted, Refused>, taipe_ipc::Error>,
    ) -> Result<Result<Admission, Refused>, taipe_ipc::Error> {
        let admission = match answer {
            Ok(Ok(Admitted::Accepted { identity, fences })) => {
                let connections = self.connections.borrow();
                for voucher in fences {
                    if let Some(fence) = connections.get(&voucher.connection) {
                        fence.voucher.set(Some(voucher));
                        fence.token.clone().cancel();
                    }
                }
                return Ok(Ok(Admission::Accepted {
                    identity,
                    recorded: Recorded {
                        fences: Rc::clone(self),
                        connection,
                        lifetime_end,
                        fence,
                    },
                }));
            }
            Ok(Ok(Admitted::Busy)) => Ok(Ok(Admission::Busy)),
            Ok(Err(refused)) => Ok(Err(refused)),
            Err(error) => Err(error),
        };
        self.connections.borrow_mut().remove(&connection);
        admission
    }
}

/// What fencing a connection sets: its fence voucher, then its token.
struct Fence {
    token: CancelToken,
    voucher: Cell<Option<FenceVoucher>>,
}

/// A connection the ACL server recorded, until it is dropped, which tells
/// the ACL server that it closed.
pub(crate) struct Recorded {
    fences: Rc<Fences>,
    connection: ConnectionId,
    lifetime_end: Instant,
    fence: Rc<Fence>,
}

impl Recorded {
    /// Returns the id the key holder drew for the connection.
    pub fn connection(&self) -> ConnectionId {
        self.connection
    }

    /// Returns the end of the connection's lifetime: when its ticket was
    /// minted plus the lifetime the key holder drew for it.
    pub fn lifetime_end(&self) -> Instant {
        self.lifetime_end
    }

    /// Returns the fence voucher the ACL server gave for the connection,
    /// once it has fenced it.
    pub async fn fenced(&self) -> FenceVoucher {
        self.fence.token.clone().wait().await;
        self.fence
            .voucher
            .get()
            .expect("a fence's token is cancelled only once its voucher is set")
    }
}

impl Drop for Recorded {
    fn drop(&mut self) {
        self.fences
            .connections
            .borrow_mut()
            .remove(&self.connection);
        // The call is queued before `call` returns, and dropping its answer
        // cancels nothing on a client connected without a cancels table.
        drop(self.fences.acl.call(Closed {
            connection: self.connection,
        }));
    }
}

/// Lists a front's connection for closing until it is dropped, which
/// happens too when a drain that timed out drops the connection's task.
pub(crate) struct Listed<'a, S> {
    connections: &'a RefCell<HashMap<ConnectionId, Rc<Connection<S>>>>,
    id: ConnectionId,
}

impl<'a, S> Listed<'a, S> {
    pub fn new(
        connections: &'a RefCell<HashMap<ConnectionId, Rc<Connection<S>>>>,
        id: ConnectionId,
        connection: &Rc<Connection<S>>,
    ) -> Self {
        connections.borrow_mut().insert(id, Rc::clone(connection));
        Self { connections, id }
    }
}

impl<S> Drop for Listed<'_, S> {
    fn drop(&mut self) {
        self.connections.borrow_mut().remove(&self.id);
    }
}

/// A front's calls to its key holder: one in flight, the others waiting in
/// a [`HelloQueue`]. A waiting call leaves with its connection's handshake;
/// the call in flight runs to its answer or its deadline.
struct KeyHolderCalls {
    client: Client<KeyHolder>,
    hellos: RefCell<HelloQueue>,
    in_flight: Cell<bool>,
    /// Notified when a call leaves the queue or its answer arrives.
    changed: Event,
    clock: Rc<dyn Clock>,
}

impl KeyHolderCalls {
    /// Returns calls on `client` that serve first the hellos of the sources
    /// `recent` holds, and keep the debts of at most `max_idle` idle sources,
    /// and as many idle prefixes in each group, queueing them by `clock`.
    fn new(
        client: Client<KeyHolder>,
        recent: Recent,
        max_idle: usize,
        clock: Rc<dyn Clock>,
    ) -> Rc<Self> {
        Rc::new(Self {
            client,
            hellos: RefCell::new(HelloQueue::new(recent, max_idle)),
            in_flight: Cell::new(false),
            changed: Event::new(),
            clock,
        })
    }

    /// Calls the key holder with the hello `hello` gives when the call's
    /// turn comes, under the keys whose indices are `candidates`, charging
    /// one trial decryption for each. A call whose `hello` gives `None`
    /// leaves the queue unmade and answers `None`.
    async fn call(
        self: &Rc<Self>,
        candidates: Vec<u32>,
        hello: &dyn Fn() -> Option<Vec<u8>>,
        deadline: Instant,
        source: Source,
    ) -> Result<Option<Handshaken>, taipe_ipc::Error> {
        let charge = candidates.len() as u64;
        let turn = self
            .hellos
            .borrow_mut()
            .push(source, charge, self.clock.now());
        let waiting = Waiting { calls: self, turn };
        until(&self.changed, || {
            !self.in_flight.get() && self.hellos.borrow().first() == Some(turn)
        })
        .await;
        let Some(hello) = hello() else {
            return Ok(None);
        };
        let started = self.hellos.borrow_mut().pop();
        drop(waiting);
        self.in_flight.set(true);
        let call = self
            .client
            .call_by(Handshake { hello, candidates }, deadline, &*self.clock);
        let (answer, answered) = oneshot::channel();
        let calls = Rc::clone(self);
        compio::runtime::spawn(async move {
            let _ = answer.send(call.await);
            calls.hellos.borrow_mut().settle(started);
            calls.in_flight.set(false);
            calls.changed.notify_all();
        })
        .detach();
        answered
            .await
            .expect("a call in flight runs while anyone waits for its answer")
    }

    /// Counts `source` among the sources admitted recently, from now.
    fn admitted(&self, source: Source) {
        self.hellos
            .borrow_mut()
            .recent
            .admitted(source, self.clock.now());
    }
}

/// A call's place among the waiting ones, given up when it is dropped.
struct Waiting<'a> {
    calls: &'a KeyHolderCalls,
    turn: Turn,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.calls.hellos.borrow_mut().remove(self.turn);
        self.calls.changed.notify_all();
    }
}

/// Hellos waiting for the key holder. Those from sources admitted recently
/// go before any other. Within each of the two groups, prefixes share the
/// key holder fairly, then the sources of each prefix, a hello costing one
/// trial decryption per candidate; the hellos of one source go in the order
/// they were queued.
///
/// A source or prefix with no hello held keeps its debt, so that sending one
/// hello at a time gains it nothing. Anyone can make up new sources, so the
/// debts kept are bounded: at most `max_idle` idle sources over both groups,
/// and at most `max_idle` idle prefixes in each group. Past a bound the queue
/// forgets idle sources first, each the one with the least debt in the
/// prefix with the most idle sources, a prefix of the other group before one
/// of the recent group with as many; then idle prefixes, each the one with
/// the least debt in its group, with its sources. A source or prefix with no
/// debt kept starts no earlier than any forgotten from its prefix or group,
/// so that being forgotten gains it nothing either.
struct HelloQueue {
    recent_hellos: Tier,
    other_hellos: Tier,
    places: HashMap<Turn, Place>,
    recent: Recent,
    max_idle: usize,
    next: Turn,
}

/// Hellos by prefix, then by source, each with its charge.
type Tier = Fair<Prefix, Fair<Source, VecDeque<(Turn, u64)>>>;

#[derive(Clone, Copy)]
struct Place {
    recent: bool,
    source: Source,
}

/// A hello passed on to the key holder: where it waited, and what it was
/// charged.
#[derive(Clone, Copy)]
struct Started {
    place: Place,
    charged: u64,
}

impl HelloQueue {
    /// How far behind the latest start a prefix or source back from idle
    /// starts, in trial decryptions.
    const LAG: u64 = 1;

    fn new(recent: Recent, max_idle: usize) -> Self {
        Self {
            recent_hellos: Fair::new(Self::LAG),
            other_hellos: Fair::new(Self::LAG),
            places: HashMap::new(),
            recent,
            max_idle,
            next: Turn::default(),
        }
    }

    /// Queues a hello from `source` that costs `charge` trial decryptions,
    /// among the recent ones if `source` was admitted recently as of `now`.
    fn push(&mut self, source: Source, charge: u64, now: Instant) -> Turn {
        let turn = self.next.advance();
        let place = Place {
            recent: self.recent.contains(source, now),
            source,
        };
        self.tier_mut(place.recent)
            .enter(source.prefix(), || Fair::new(Self::LAG))
            .enter(source, VecDeque::new)
            .push_back((turn, charge));
        self.places.insert(turn, place);
        turn
    }

    fn first(&self) -> Option<Turn> {
        self.next_up().map(|(turn, _)| turn)
    }

    /// Takes the hello to pass on next out of the queue.
    fn pop(&mut self) -> Started {
        let (turn, started) = self.next_up().expect("a hello is queued");
        let Started { place, charged } = started;
        self.tier_mut(place.recent)
            .start(place.source.prefix(), charged)
            .start(place.source, charged)
            .pop_front();
        self.places.remove(&turn);
        started
    }

    /// Returns the hello to pass on next, with where it waits and its
    /// charge.
    fn next_up(&self) -> Option<(Turn, Started)> {
        let recent = self.recent_hellos.ready() > 0;
        let tier = self.tier(recent);
        let prefix = tier.first()?;
        let sources = tier.child(prefix).expect("a busy prefix has a flow");
        let source = sources.first().expect("a busy prefix has a busy source");
        let &(turn, charged) = sources
            .child(source)
            .and_then(VecDeque::front)
            .expect("a busy source has a hello");
        let place = Place { recent, source };
        Some((turn, Started { place, charged }))
    }

    /// Ends a hello passed on, once the key holder has answered it.
    fn settle(&mut self, Started { place, charged }: Started) {
        let prefix = place.source.prefix();
        let tier = self.tier_mut(place.recent);
        tier.child_mut(prefix)
            .expect("a prefix with a hello passed on has a flow")
            .settle(place.source, charged, charged);
        tier.settle(prefix, charged, charged);
        self.trim();
    }

    /// Takes `turn` out of the queue, unless it was passed on already.
    fn remove(&mut self, turn: Turn) {
        let Some(place) = self.places.remove(&turn) else {
            return;
        };
        let prefix = place.source.prefix();
        let tier = self.tier_mut(place.recent);
        let sources = tier
            .child_mut(prefix)
            .expect("a prefix with a hello waiting has a flow");
        sources
            .child_mut(place.source)
            .expect("a source with a hello waiting has a flow")
            .retain(|&(waiting, _)| waiting != turn);
        sources.leave(place.source);
        tier.leave(prefix);
        self.trim();
    }

    /// Forgets idle sources and prefixes past the bounds.
    fn trim(&mut self) {
        while self.idle_sources() > self.max_idle {
            let (_, recent, prefix) = [true, false]
                .into_iter()
                .flat_map(|recent| {
                    self.tier(recent)
                        .children()
                        .map(move |(prefix, sources)| (sources.idle(), recent, prefix))
                })
                .max_by_key(|&(idle, recent, prefix)| (idle, !recent, prefix))
                .expect("a prefix keeps the idle sources");
            self.tier_mut(recent)
                .child_mut(prefix)
                .expect("a prefix with idle sources has a flow")
                .evict();
        }
        let max_idle = self.max_idle;
        for recent in [true, false] {
            let tier = self.tier_mut(recent);
            while tier.idle() > max_idle {
                tier.evict();
            }
        }
    }

    fn idle_sources(&self) -> usize {
        [&self.recent_hellos, &self.other_hellos]
            .into_iter()
            .flat_map(Fair::children)
            .map(|(_, sources)| sources.idle())
            .sum()
    }

    fn tier(&self, recent: bool) -> &Tier {
        if recent {
            &self.recent_hellos
        } else {
            &self.other_hellos
        }
    }

    fn tier_mut(&mut self, recent: bool) -> &mut Tier {
        if recent {
            &mut self.recent_hellos
        } else {
            &mut self.other_hellos
        }
    }
}

/// The sources whose hellos were admitted within `window`, at most `bound`
/// of them: past it, the one admitted longest ago leaves.
struct Recent {
    bound: usize,
    window: Duration,
    admitted: HashMap<Source, Instant>,
    by_admission: BTreeSet<(Instant, Source)>,
}

impl Recent {
    /// The shortest window, whatever the connection TTL.
    const LEAST_WINDOW: Duration = Duration::from_hours(1);

    /// Returns an empty set of at most `bound` sources, each kept for the
    /// longer of [`Self::LEAST_WINDOW`] and `connection_ttl`, so that a client
    /// reconnecting as its connection's lifetime ends is still recent.
    fn new(bound: usize, connection_ttl: Duration) -> Self {
        Self {
            bound,
            window: connection_ttl.max(Self::LEAST_WINDOW),
            admitted: HashMap::new(),
            by_admission: BTreeSet::new(),
        }
    }

    fn admitted(&mut self, source: Source, now: Instant) {
        if let Some(before) = self.admitted.insert(source, now) {
            self.by_admission.remove(&(before, source));
        }
        self.by_admission.insert((now, source));
        if self.by_admission.len() > self.bound {
            let (_, oldest) = self
                .by_admission
                .pop_first()
                .expect("more sources than the bound");
            self.admitted.remove(&oldest);
        }
    }

    fn contains(&self, source: Source, now: Instant) -> bool {
        self.admitted
            .get(&source)
            .is_some_and(|&at| now.saturating_duration_since(at) < self.window)
    }
}

/// An admitted connection: what the ACL server admitted it as, its
/// transport, and message 2, to send before the first frame.
type Established = (Admission, Transport, Vec<u8>);

/// The handshakes in progress through one accept loop, in all and by source.
struct Handshakes {
    max_per_source: usize,
    count: Cell<usize>,
    by_source: RefCell<HashMap<Source, usize>>,
    /// Notified when a handshake ends, so that the accept loop can go on.
    ended: Event,
}

/// Counts a connection among the handshakes in progress until it is
/// dropped.
pub(crate) struct HandshakeSlot {
    handshakes: Rc<Handshakes>,
    source: Source,
}

impl HandshakeSlot {
    /// Counts a handshake from `source`, unless that source has as many in
    /// progress as it may.
    fn take(handshakes: &Rc<Handshakes>, source: Source) -> Option<Self> {
        let mut by_source = handshakes.by_source.borrow_mut();
        let count = by_source.entry(source).or_default();
        if *count >= handshakes.max_per_source {
            return None;
        }
        *count += 1;
        handshakes.count.set(handshakes.count.get() + 1);
        Some(Self {
            handshakes: Rc::clone(handshakes),
            source,
        })
    }
}

impl Drop for HandshakeSlot {
    fn drop(&mut self) {
        let mut by_source = self.handshakes.by_source.borrow_mut();
        if let Some(count) = by_source.get_mut(&self.source) {
            *count -= 1;
            if *count == 0 {
                by_source.remove(&self.source);
            }
        }
        self.handshakes.count.set(self.handshakes.count.get() - 1);
        self.handshakes.ended.notify_all();
    }
}

/// Counts a connection task of the accept loop until the task ends, holding
/// the front for it.
struct TaskGuard<F: Front>(Rc<F>);

impl<F: Front> TaskGuard<F> {
    fn new(front: &Rc<F>) -> Self {
        let gate = front.gate();
        gate.tasks.set(gate.tasks.get() + 1);
        Self(Rc::clone(front))
    }
}

impl<F: Front> Drop for TaskGuard<F> {
    fn drop(&mut self) {
        let gate = self.0.gate();
        gate.tasks.set(gate.tasks.get() - 1);
        gate.task_ended.notify_all();
    }
}

/// Returns once `ready` holds, checking it again each time `event` fires.
pub(crate) async fn until(event: &Event, mut ready: impl FnMut() -> bool) {
    loop {
        let fired = event.listen();
        if ready() {
            return;
        }
        fired.await;
    }
}

/// A protocol's server end of one connection, as a sans-IO state machine.
pub(crate) trait Session {
    /// Why the server ends a connection.
    type Reason;

    fn push(&mut self, bytes: &[u8]);
    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered.
    fn close(&mut self, reason: Self::Reason);
    fn drain_output(&mut self, out: &mut Vec<u8>);
    fn wants_input(&self) -> bool;
    fn is_finished(&self) -> bool;
    /// Reads the end of the client's stream, returning why it was cut short
    /// if it was.
    fn eof(&mut self) -> Result<(), String>;
    /// Returns why the connection is closing or ended, or `None` while open.
    fn close_reason(&self) -> Option<&'static str>;
}

/// Single-bucket token rate limiter driven by an injected monotonic clock.
pub(crate) struct ReportRateLimit {
    burst: u64,
    refill_nanos: u64,
    tokens: u64,
    last_refill: Option<Instant>,
    suppressed: u64,
}

impl ReportRateLimit {
    /// Creates a full bucket of `burst` tokens refilling one token per
    /// `refill_interval`.
    ///
    /// # Panics
    ///
    /// Panics if `refill_interval` is zero or exceeds `u64::MAX` nanoseconds.
    pub(crate) fn new(burst: NonZeroU64, refill_interval: Duration) -> Self {
        let refill_nanos = u64::try_from(refill_interval.as_nanos())
            .expect("refill_interval fits in u64 nanoseconds");
        assert!(refill_nanos > 0, "refill_interval must be positive");
        let burst = burst.get();
        Self {
            burst,
            refill_nanos,
            tokens: burst,
            last_refill: None,
            suppressed: 0,
        }
    }

    /// Consumes a token at `now`, returning the number of events skipped
    /// since the previous emit (`Some(suppressed)`), or `None` when
    /// throttled.
    pub(crate) fn allow(&mut self, now: Instant) -> Option<u64> {
        self.refill(now);
        if self.tokens > 0 {
            self.tokens -= 1;
            Some(std::mem::take(&mut self.suppressed))
        } else {
            self.suppressed = self.suppressed.saturating_add(1);
            None
        }
    }

    fn refill(&mut self, now: Instant) {
        let Some(last) = self.last_refill else {
            self.last_refill = Some(now);
            return;
        };
        let elapsed_nanos = now.as_nanos().saturating_sub(last.as_nanos());
        let added = elapsed_nanos / self.refill_nanos;
        if added == 0 {
            return;
        }
        self.tokens = self.tokens.saturating_add(added).min(self.burst);
        if self.tokens == self.burst {
            self.last_refill = Some(now);
        } else {
            self.last_refill = Some(Instant::from_nanos(
                last.as_nanos() + added * self.refill_nanos,
            ));
        }
    }
}

/// Emits a connection's close report on drop, including when a drain-timeout
/// abort drops the connection task mid-await.
pub(crate) struct CloseGuard<'a, S: Session, F: FnOnce(&'static str, u64, Instant)> {
    clock: &'a dyn Clock,
    connection: Rc<Connection<S>>,
    started: Instant,
    emit: Option<F>,
}

impl<'a, S: Session, F: FnOnce(&'static str, u64, Instant)> CloseGuard<'a, S, F> {
    pub(crate) fn new(
        clock: &'a dyn Clock,
        connection: Rc<Connection<S>>,
        started: Instant,
        emit: F,
    ) -> Self {
        Self {
            clock,
            connection,
            started,
            emit: Some(emit),
        }
    }
}

impl<S: Session, F: FnOnce(&'static str, u64, Instant)> Drop for CloseGuard<'_, S, F> {
    fn drop(&mut self) {
        if let Some(emit) = self.emit.take() {
            let now = self.clock.now();
            let duration_ms =
                u64::try_from(now.saturating_duration_since(self.started).as_millis())
                    .unwrap_or(u64::MAX);
            let reason = self
                .connection
                .server
                .borrow()
                .close_reason()
                .unwrap_or("failed");
            emit(reason, duration_ms, now);
        }
    }
}

/// One open connection, shared by the tasks that serve it and by the front,
/// which may close it.
pub(crate) struct Connection<S> {
    pub server: RefCell<S>,
    transport: RefCell<Transport>,
    /// Handshake message 2, until the first write sends it ahead of the
    /// server's frames.
    reply: RefCell<Option<Vec<u8>>>,
    /// Bytes of frames being written: reading pauses while they are more
    /// than a message, as answers queued behind them would be. Left set if a
    /// write is dropped mid-frame, which is how [`Connection::cut`] knows not
    /// to write.
    sending: Cell<usize>,
    /// Notified when the server may want input again.
    pub readable: Event,
    /// Notified when the server may have output, or have finished.
    pub writable: Event,
}

impl<S: Session> Connection<S> {
    /// How long the last message of a connection cut short may take to
    /// write: about what a socket with room takes at once.
    pub(crate) const CUT_WRITE: Duration = Duration::from_millis(100);

    pub fn new(server: S, transport: Transport, reply: Vec<u8>) -> Self {
        Self {
            server: RefCell::new(server),
            transport: RefCell::new(transport),
            reply: RefCell::new(Some(reply)),
            sending: Cell::new(0),
            readable: Event::new(),
            writable: Event::new(),
        }
    }

    /// Wakes the tasks serving the connection, as after its server changed.
    pub fn wake(&self) {
        self.readable.notify_all();
        self.writable.notify_all();
    }

    /// Ends the connection with `reason` once it has answered what it read.
    pub fn close(&self, reason: S::Reason) {
        self.server.borrow_mut().close(reason);
        self.wake();
    }

    /// Closes the connection with `reason` once `at` passes by `clock`, as
    /// [`Self::close`] does.
    pub async fn close_at(&self, at: Instant, reason: S::Reason, clock: &dyn Clock) {
        compio::time::sleep(at.saturating_duration_since(clock.now())).await;
        self.close(reason);
    }

    fn wants_input(&self) -> bool {
        self.sending.get() <= MAX_MESSAGE && self.server.borrow().wants_input()
    }

    /// Reads requests while the server wants them, calling `take` before
    /// every read to take every request the server has read whole: requests
    /// can arrive faster than the cap admits them, so some stay buffered until
    /// answers make room, and a client that sent its last requests and its
    /// end would otherwise wait forever for answers to requests never taken.
    pub async fn read(
        &self,
        identity: IdentityId,
        mut reader: impl AsyncRead,
        mut take: impl FnMut(),
    ) -> io::Result<()> {
        let mut data = Vec::new();
        loop {
            take();
            self.writable.notify_all();
            if self.server.borrow().is_finished() {
                return Ok(());
            }
            if !self.wants_input() {
                until(&self.readable, || {
                    self.wants_input() || self.server.borrow().is_finished()
                })
                .await;
                continue;
            }
            let inbound = self.transport.borrow_mut().inbound(READ_CHUNK);
            let BufResult(read, inbound) = reader.append(inbound).await;
            self.transport.borrow_mut().received(inbound);
            if read? == 0 {
                if let Err(error) = self.transport.borrow().end() {
                    debug!(%identity, %error, "connection cut inside a frame");
                }
                if let Err(error) = self.server.borrow_mut().eof() {
                    debug!(%identity, %error, "connection cut short");
                }
                self.writable.notify_all();
                return Ok(());
            }
            data.clear();
            if let Err(error) = self.transport.borrow_mut().open(&mut data) {
                debug!(%identity, %error, "a frame failed");
                return Err(io::Error::other(error));
            }
            self.server.borrow_mut().push(&data);
        }
    }

    /// Cuts the connection short, once its tasks are dropped, with `ended`,
    /// a server holding only its last message: whatever `self.server` still
    /// had to send is dropped. Writes that message and shuts `writer`,
    /// unless a frame was being written when the tasks were dropped. Fails
    /// if the socket does not take the message within [`Self::CUT_WRITE`].
    pub async fn cut(&self, ended: S, writer: impl AsyncWrite) -> io::Result<()> {
        *self.server.borrow_mut() = ended;
        if self.sending.get() != 0 {
            return Ok(());
        }
        self.write(writer, Self::CUT_WRITE).await
    }

    /// Writes the server's output, sealed into frames, until it finishes,
    /// then shuts `writer`. Fails once one write takes longer than
    /// `timeout`, as for a client that stopped reading.
    pub async fn write(&self, mut writer: impl AsyncWrite, timeout: Duration) -> io::Result<()> {
        let mut plaintext = Vec::new();
        let mut batch = Vec::new();
        loop {
            let writable = self.writable.listen();
            if let Some(reply) = self.reply.borrow_mut().take() {
                batch = reply;
            }
            let finished = {
                let mut server = self.server.borrow_mut();
                server.drain_output(&mut plaintext);
                server.is_finished()
            };
            if !plaintext.is_empty() {
                self.readable.notify_all();
                self.transport
                    .borrow_mut()
                    .seal(&plaintext, &mut batch)
                    .map_err(io::Error::other)?;
                plaintext.clear();
                plaintext.shrink_to(KEPT_CAPACITY);
            }
            let wrote = !batch.is_empty();
            if wrote {
                self.sending.set(batch.len());
                let BufResult(written, back) =
                    compio::time::timeout(timeout, writer.write_all(batch))
                        .await
                        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?;
                batch = back;
                written?;
                batch.clear();
                batch.shrink_to(KEPT_CAPACITY);
                self.sending.set(0);
                self.readable.notify_all();
            }
            if finished {
                return writer.shutdown().await;
            }
            if !wrote {
                writable.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::io::{Read, Write};
    use std::os::unix::net;
    use std::sync::mpsc;
    use std::thread;

    use proptest::prelude::*;
    use proptest::test_runner::TestCaseError;
    use taipe_ipc::IncarnationId;
    use taipe_wire::auth::{ConnectionKeyRoot, ConnectionKeys, TicketKey, VoucherKey};
    use taipe_wire::ingest::{self, Budget, IngestServer, Reason};
    use taipe_wire::noise::{self, ClientHandshake, Established, ServerKey};
    use taipe_wire::query;
    use zeroize::Zeroizing;

    use super::*;

    use crate::acl::{Authorize, Request};
    use crate::key_holder;
    use taipe_core::clock::SystemClock;
    use taipe_wire::auth::Voucher;

    const INCARNATION: IncarnationId = IncarnationId([3; 32]);
    const MAX_FRAME: usize = 1 << 16;
    const OLDER: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
    const NEWER: ConnectionId = ConnectionId([2; ConnectionId::LEN]);

    fn root() -> ConnectionKeyRoot {
        ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
    }

    /// Returns an ACL server that answers each ticket with `admitted`, which
    /// is set if it is asked to admit any, answers each `Closed`, is asked
    /// nothing else, and tells the test which connection each `Closed`
    /// names.
    async fn acl(admitted: Option<Admitted>) -> (Client<Acl>, mpsc::Receiver<ConnectionId>) {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let (closed_tx, closed) = mpsc::channel();
        thread::spawn(move || {
            taipe_ipc::serve::<Acl>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                |request, reply| match request {
                    Request::Admit(admit) => {
                        let admitted = admitted.clone().expect("asked to admit");
                        reply.answer(admit, |_| Ok(admitted))
                    }
                    Request::Closed(closed) => {
                        let _ = closed_tx.send(closed.connection);
                        reply.answer(closed, |_| ())
                    }
                    Request::Authorize(authorize) => panic!("{authorize:?} is not asked of a gate"),
                    Request::AuthorizeList(list) => panic!("{list:?} is not asked of a gate"),
                },
            )
        });
        let stream = compio::net::UnixStream::from_std(ours).unwrap();
        let (acl, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        (acl, closed)
    }

    /// Returns fences on [`acl`]`(None)`, and the connections it is told
    /// closed.
    async fn fences() -> (Rc<Fences>, mpsc::Receiver<ConnectionId>) {
        let (acl, closed) = acl(None).await;
        let fences = Rc::new(Fences {
            acl,
            connections: RefCell::default(),
            calls: Cell::new(0),
            admitting: RefCell::default(),
            taken: Event::new(),
        });
        (fences, closed)
    }

    /// Waits for the ACL server to be told `count` connections closed, and
    /// returns them in the order told.
    async fn told_closed(closed: &mpsc::Receiver<ConnectionId>, count: usize) -> Vec<ConnectionId> {
        let told = async {
            let mut told = Vec::new();
            while told.len() < count {
                match closed.try_recv() {
                    Ok(connection) => told.push(connection),
                    Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
                }
            }
            told
        };
        compio::time::timeout(Duration::from_secs(10), told)
            .await
            .expect("the ACL server is told within the limit")
    }

    /// The timestamp of the fencing hello in the answers of [`accepted`].
    const HELLO: u64 = 1_700_000_000_000_000_000;

    fn accepted(fenced: Vec<ConnectionId>) -> Admitted {
        let key = VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]));
        Admitted::Accepted {
            identity: IdentityId([7; 16]),
            fences: fenced
                .into_iter()
                .map(|connection| key.fence(connection, HELLO))
                .collect(),
        }
    }

    /// The connection TTL of the tests' key holders.
    const TTL: Duration = Duration::from_mins(30);

    /// Returns the end of a lifetime no test reaches.
    fn far_lifetime_end() -> Instant {
        SystemClock.now() + TTL
    }

    fn recorded(admission: Result<Result<Admission, Refused>, taipe_ipc::Error>) -> Recorded {
        let Ok(Ok(Admission::Accepted { recorded, .. })) = admission else {
            panic!("the connection is not accepted");
        };
        recorded
    }

    #[compio::test]
    async fn an_answer_fencing_a_connection_whose_own_answer_is_taken_later_fences_it() {
        let (fences, closed) = fences().await;
        let older = fences.listed(OLDER);
        let newer = fences.listed(NEWER);
        let newer = recorded(fences.admitted(
            NEWER,
            far_lifetime_end(),
            newer,
            Ok(Ok(accepted(vec![OLDER]))),
        ));
        let older = recorded(fences.admitted(
            OLDER,
            far_lifetime_end(),
            older,
            Ok(Ok(accepted(Vec::new()))),
        ));
        assert!(older.fence.token.is_cancelled());
        assert_eq!(
            older
                .fence
                .voucher
                .get()
                .map(|voucher| (voucher.connection, voucher.hello)),
            Some((OLDER, HELLO))
        );
        assert!(!newer.fence.token.is_cancelled());
        drop(older);
        drop(newer);
        assert!(fences.connections.borrow().is_empty());
        assert_eq!(told_closed(&closed, 2).await, [OLDER, NEWER]);
    }

    #[compio::test]
    async fn a_ticket_not_accepted_leaves_its_connection_unlisted_and_unfenceable() {
        let (fences, closed) = fences().await;
        for answer in [
            Ok(Ok(Admitted::Busy)),
            Ok(Err(Refused)),
            Err(taipe_ipc::Error::Closed),
        ] {
            let fence = fences.listed(OLDER);
            let admission = fences.admitted(OLDER, far_lifetime_end(), fence.clone(), answer);
            assert!(!matches!(admission, Ok(Ok(Admission::Accepted { .. }))));
            assert!(fences.connections.borrow().is_empty());
            let newer = fences.listed(NEWER);
            drop(recorded(fences.admitted(
                NEWER,
                far_lifetime_end(),
                newer,
                Ok(Ok(accepted(vec![OLDER]))),
            )));
            assert!(!fence.token.is_cancelled());
        }
        assert_eq!(told_closed(&closed, 3).await, [NEWER; 3]);
    }

    /// Returns fences on an ACL server that answers every `Authorize` with
    /// `answer` and tells the test each it is asked, and is asked nothing
    /// else, and the task that drives the channel to it.
    async fn authorizing(
        answer: Result<Voucher, Unauthorized>,
    ) -> (
        Rc<Fences>,
        mpsc::Receiver<Authorize>,
        compio::runtime::JoinHandle<Result<(), taipe_ipc::Error>>,
    ) {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let (asked_tx, asked) = mpsc::channel();
        thread::spawn(move || {
            taipe_ipc::serve::<Acl>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                |request, reply| {
                    let Request::Authorize(authorize) = request else {
                        panic!("{request:?} is not asked");
                    };
                    asked_tx.send(authorize.clone()).unwrap();
                    reply.answer(authorize, |_| answer)
                },
            )
        });
        let stream = compio::net::UnixStream::from_std(ours).unwrap();
        let (acl, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);
        let fences = Rc::new(Fences {
            acl,
            connections: RefCell::default(),
            calls: Cell::new(0),
            admitting: RefCell::default(),
            taken: Event::new(),
        });
        (fences, asked, driver)
    }

    fn authorize(id: u64) -> Authorize {
        Authorize {
            connection: OLDER,
            method: taipe_wire::auth::Method::Append,
            id,
            hash: [7; 32],
            topic: None,
        }
    }

    #[compio::test]
    async fn authorize_asks_the_acl_server_before_its_answer_is_awaited() {
        let (fences, asked, driver) = authorizing(Err(Unauthorized::Unavailable)).await;
        drop(fences.authorize(authorize(1)));
        drop(fences);
        let _ = driver.await;
        assert_eq!(asked.try_recv(), Ok(authorize(1)));
    }

    #[compio::test]
    async fn a_refusal_is_returned_only_once_the_admits_asked_before_it_are_taken() {
        let (fences, _asked, driver) = authorizing(Err(Unauthorized::Refused)).await;
        driver.detach();
        let admit = fences.number();
        fences.admitting.borrow_mut().insert(admit);
        let mut refused = pin!(fences.authorize(authorize(1)));
        let waited = compio::time::timeout(Duration::from_millis(200), refused.as_mut()).await;
        assert!(
            waited.is_err(),
            "a refusal came back with an admit before it untaken"
        );
        fences.admitting.borrow_mut().remove(&admit);
        fences.taken.notify_all();
        assert!(matches!(
            refused.await.unwrap().unwrap_err(),
            Unauthorized::Refused
        ));
    }

    #[compio::test]
    async fn a_refusal_waits_for_no_admit_asked_after_it() {
        let (fences, _asked, driver) = authorizing(Err(Unauthorized::Refused)).await;
        driver.detach();
        let refused = fences.authorize(authorize(1));
        let admit = fences.number();
        fences.admitting.borrow_mut().insert(admit);
        let answer = compio::time::timeout(Duration::from_secs(10), refused).await;
        assert!(matches!(
            answer.unwrap().unwrap().unwrap_err(),
            Unauthorized::Refused
        ));
    }

    #[compio::test]
    async fn an_answer_other_than_a_refusal_waits_for_no_admit() {
        let key = VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]));
        let denial = key.deny(OLDER, None, taipe_wire::auth::Method::Append, 1, [7; 32]);
        let (fences, _asked, driver) = authorizing(Err(Unauthorized::Denied(denial))).await;
        driver.detach();
        let admit = fences.number();
        fences.admitting.borrow_mut().insert(admit);
        let answer = compio::time::timeout(Duration::from_secs(10), fences.authorize(authorize(1)));
        assert!(matches!(
            answer.await.unwrap().unwrap().unwrap_err(),
            Unauthorized::Denied(_)
        ));
    }

    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 8,
    };

    fn session() -> IngestServer {
        IngestServer::new(
            LIMITS,
            Budget::new(
                1 << 20,
                Duration::from_secs(1),
                std::rc::Rc::new(taipe_wire::OsRandom),
            ),
        )
    }

    /// Returns a handshake its key holder answered with `limits`, as its
    /// client holds it, and the server's transport and reply.
    fn handshaken<L: noise::Limits>(limits: L) -> (ClientHandshake<L>, Transport, Vec<u8>) {
        let key = ServerKey::new(Zeroizing::new([42; 32]));
        let server = *key.public();
        let ticket_key = TicketKey::new(Zeroizing::new([5; TicketKey::LEN]));
        let key_holder = key_holder::Server::new(
            key.into(),
            ticket_key,
            root(),
            limits,
            TTL,
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap();
        let (client, hello) = ClientHandshake::<L>::start(
            &[7; 32],
            &server,
            jiff::Timestamp::now(),
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap();
        let mut reader = HelloReader::default();
        reader.push(&hello);
        let handshake = Handshake {
            hello: reader.held().to_vec(),
            candidates: vec![0],
        };
        let Some(Handshaken::Answered { answer, .. }) =
            key_holder.handshake(&handshake, SystemClock.now())
        else {
            panic!("the hello is answered");
        };
        let (transport, reply) = answer.into_parts(std::rc::Rc::new(taipe_wire::OsRandom));
        (client, transport, reply)
    }

    /// Returns an ingest connection as a front holds one once its handshake
    /// is done.
    fn connection() -> Connection<IngestServer> {
        let (_, transport, reply) = handshaken(LIMITS);
        Connection::new(session(), transport, reply)
    }

    /// Returns a client of a server that greets it and then reads and drops
    /// whatever it sends.
    async fn answering_nothing<P: taipe_ipc::Protocol>() -> Client<P> {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let mut hello = Vec::new();
        taipe_ipc::frame::write_frame(&mut hello, MAX_FRAME, |out| {
            out.extend_from_slice(&INCARNATION.0);
            out.extend_from_slice(P::NAME.as_bytes());
            Ok(())
        })
        .unwrap();
        theirs.write_all(&hello).unwrap();
        thread::spawn(move || std::io::copy(&mut theirs, &mut std::io::sink()));
        let stream = compio::net::UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<P>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        client
    }

    /// Has `front`, once stopping, take a connection whose handshake its
    /// client did with `client`, and returns what the client reads of it
    /// after the reply, opened, once it ends.
    async fn established_while_stopping<L: noise::Limits>(
        front: &impl Front,
        (mut client, transport, reply): (ClientHandshake<L>, Transport, Vec<u8>),
    ) -> (L, ConnectionKeys, Vec<u8>) {
        let (fences, _closed) = fences().await;
        let listed = fences.listed(OLDER);
        let recorded = recorded(fences.admitted(
            OLDER,
            far_lifetime_end(),
            listed,
            Ok(Ok(accepted(Vec::new()))),
        ));
        front.gate().stopping.clone().cancel();
        let (ours, mut peer) = net::UnixStream::pair().unwrap();
        let ours = compio::net::UnixStream::from_std(ours).unwrap();
        let (reader, writer) = ours.split();
        let established = front.established(
            IdentityId([7; 16]),
            SOURCE,
            recorded,
            transport,
            reply.clone(),
            reader,
            writer,
        );
        compio::time::timeout(Duration::from_secs(10), established)
            .await
            .expect("a connection taken while its front stops ends at once")
            .unwrap();
        let mut written = Vec::new();
        peer.read_to_end(&mut written).unwrap();
        let rest = written.strip_prefix(&reply[..]).expect("the reply first");
        client.push(&reply);
        let Established {
            mut transport,
            limits,
            keys: key,
            ..
        } = client.finish().unwrap().unwrap();
        transport.push(rest);
        let mut opened = Vec::new();
        transport.open(&mut opened).unwrap();
        (limits, key, opened)
    }

    #[compio::test]
    async fn an_ingest_connection_taken_while_its_front_stops_ends_at_once_as_shutting_down() {
        let config = crate::ingest::front::Config::default();
        let front = crate::ingest::front::Front::new(
            config,
            TTL,
            vec![[42; 32]],
            answering_nothing().await,
            fences().await.0.acl.clone(),
            answering_nothing().await,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
        )
        .unwrap();
        let handshaken = handshaken(config.limits());
        let (limits, key, opened) = Box::pin(established_while_stopping(&front, handshaken)).await;
        let mut client = ingest::IngestClient::new(limits, key);
        client.push(&opened);
        assert_eq!(
            client.next_event().unwrap(),
            Some(ingest::Event::End(Reason::Shutdown))
        );
    }

    #[compio::test]
    async fn a_query_connection_taken_while_its_front_stops_ends_at_once_as_shutting_down() {
        let config = crate::query::front::Config::default();
        let front = crate::query::front::Front::new(
            config,
            TTL,
            vec![[42; 32]],
            answering_nothing().await,
            fences().await.0.acl.clone(),
            vec![answering_nothing().await],
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            std::rc::Rc::new(taipe_metrics::MemoryMetrics::new()),
        )
        .unwrap();
        let handshaken = handshaken(config.limits());
        let (limits, key, opened) = Box::pin(established_while_stopping(&front, handshaken)).await;
        let mut client = query::QueryClient::new(limits, key);
        client.push(&opened);
        assert_eq!(
            client.next_event().unwrap(),
            Some(query::Event::End(query::Reason::Shutdown))
        );
    }

    fn fenced() -> IngestServer {
        let mut fenced = session();
        fenced.fence();
        fenced.fenced(Some(ingest::fenced(&root().response_key(OLDER), HELLO)));
        fenced
    }

    #[compio::test]
    async fn a_connection_cut_between_frames_writes_its_reply_then_its_last_message() {
        let (mut client, transport, reply) = handshaken(LIMITS);
        let connection = Connection::new(session(), transport, reply.clone());
        client.push(&reply);
        let Established {
            mut transport,
            limits,
            keys: key,
            ..
        } = client.finish().unwrap().unwrap();
        let mut ended = session();
        ended.fence();
        ended.fenced(Some(ingest::fenced(&key.response, HELLO)));
        let (ours, mut peer) = net::UnixStream::pair().unwrap();
        let ours = compio::net::UnixStream::from_std(ours).unwrap();
        connection.cut(ended, ours).await.unwrap();
        let mut written = Vec::new();
        peer.read_to_end(&mut written).unwrap();
        let rest = written.strip_prefix(&reply[..]).expect("the reply first");
        transport.push(rest);
        let mut opened = Vec::new();
        transport.open(&mut opened).unwrap();
        let mut ingest = ingest::IngestClient::new(limits, key);
        ingest.push(&opened);
        assert!(matches!(
            ingest.next_event().unwrap(),
            Some(ingest::Event::Fenced { .. })
        ));
        assert_eq!(ingest.next_event().unwrap(), None);
    }

    #[compio::test]
    async fn a_connection_cut_while_a_frame_is_being_written_writes_nothing_more() {
        let connection = connection();
        let (ours, mut peer) = net::UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();
        let mut filled = 0;
        while let Ok(written) = (&ours).write(&[0; 4096]) {
            filled += written;
        }
        let mut ours = compio::net::UnixStream::from_std(ours).unwrap();
        let writing = connection.write(&mut ours, Duration::from_secs(10));
        assert!(
            compio::time::timeout(Duration::from_millis(50), writing)
                .await
                .is_err()
        );
        connection.cut(fenced(), ours).await.unwrap();
        compio::time::sleep(Duration::from_millis(50)).await;
        peer.set_nonblocking(true).unwrap();
        let mut read = 0;
        while let Ok(more) = peer.read(&mut [0; 4096]) {
            if more == 0 {
                break;
            }
            read += more;
        }
        assert_eq!(read, filled);
    }

    fn source(address: &str) -> Source {
        address.parse::<IpAddr>().unwrap().into()
    }

    #[test]
    fn addresses_group_into_sources_and_their_sources_into_prefixes() {
        let v4 = source("192.0.2.1");
        assert_eq!(source("::ffff:192.0.2.1"), v4);
        assert_ne!(source("192.0.2.200"), v4);
        assert_eq!(source("192.0.2.200").prefix(), v4.prefix());
        assert_ne!(source("192.0.3.1").prefix(), v4.prefix());

        let v6 = source("2001:db8:1:2::1");
        assert_eq!(source("2001:db8:1:2:ffff:ffff:ffff:ffff"), v6);
        assert_ne!(source("2001:db8:1:3::1"), v6);
        assert_eq!(source("2001:db8:1:ffff::1").prefix(), v6.prefix());
        assert_ne!(source("2001:db8:2:2::1").prefix(), v6.prefix());
        assert_ne!(
            source("2001:db8:1:2::1").prefix(),
            source("0.0.0.0").prefix()
        );
    }

    const MAX_IDLE: usize = 8;

    fn queue() -> HelloQueue {
        HelloQueue::new(Recent::new(1, TTL), MAX_IDLE)
    }

    /// Passes the next hello on, has the key holder answer it, and returns
    /// it with its source.
    fn serve(queue: &mut HelloQueue) -> (Turn, Source) {
        let turn = queue.first().expect("a hello waits");
        let started = queue.pop();
        queue.settle(started);
        (turn, started.place.source)
    }

    fn served(queue: &mut HelloQueue, count: usize) -> Vec<Source> {
        (0..count).map(|_| serve(queue).1).collect()
    }

    fn push(queue: &mut HelloQueue, from: Source, count: usize) {
        for _ in 0..count {
            queue.push(from, 1, SystemClock.now());
        }
    }

    /// Serves `count` hellos, calling `after` after each with the queue and
    /// the source of the hello, and returns how many each source got,
    /// checking [`watermarks_within`] for charges of up to 2 after each.
    fn tally(
        queue: &mut HelloQueue,
        count: usize,
        mut after: impl FnMut(&mut HelloQueue, Source),
    ) -> HashMap<Source, usize> {
        let mut tally = HashMap::new();
        for _ in 0..count {
            let (_, from) = serve(queue);
            *tally.entry(from).or_default() += 1;
            after(queue, from);
            assert!(watermarks_within(queue, 2));
        }
        tally
    }

    #[test]
    fn a_flooding_source_does_not_delay_another() {
        let (flood, other) = (source("192.0.2.1"), source("192.0.2.2"));
        let mut queue = queue();
        push(&mut queue, flood, 50);
        push(&mut queue, other, 1);
        assert_eq!(served(&mut queue, 2), [flood, other]);
    }

    #[test]
    fn another_prefix_is_served_between_the_hellos_of_a_flooding_one() {
        let mut queue = queue();
        for host in 1..=8 {
            push(&mut queue, source(&format!("192.0.2.{host}")), 3);
        }
        let other = source("198.51.100.1");
        push(&mut queue, other, 3);
        let order = served(&mut queue, 6);
        assert_eq!(order.iter().filter(|&&from| from == other).count(), 3);
        for pair in order.chunks(2) {
            assert_ne!(pair[0].prefix(), pair[1].prefix(), "{order:?}");
        }
    }

    #[test]
    fn the_64s_of_one_48_share_its_part_with_another_48() {
        let (first, second) = (source("2001:db8:1:1::1"), source("2001:db8:1:2::1"));
        let other = source("2001:db8:2:1::1");
        let mut queue = queue();
        push(&mut queue, first, 2);
        push(&mut queue, second, 2);
        push(&mut queue, other, 2);
        assert_eq!(
            served(&mut queue, 6),
            [first, other, second, other, first, second]
        );
    }

    #[test]
    fn a_hello_costs_its_source_one_trial_decryption_per_candidate() {
        let (costly, cheap) = (source("192.0.2.1"), source("192.0.2.2"));
        let mut queue = queue();
        for _ in 0..3 {
            queue.push(costly, 2, SystemClock.now());
        }
        push(&mut queue, cheap, 6);
        assert_eq!(
            served(&mut queue, 6),
            [costly, cheap, cheap, costly, cheap, cheap]
        );
    }

    #[test]
    fn a_source_back_from_idle_gets_no_more_than_the_lag_ahead() {
        for (busy, back) in [
            (source("192.0.2.1"), source("198.51.100.1")),
            (source("192.0.2.1"), source("192.0.2.2")),
        ] {
            let mut queue = queue();
            push(&mut queue, back, 1);
            push(&mut queue, busy, 20);
            assert_eq!(served(&mut queue, 1), [back]);
            assert!(served(&mut queue, 10).iter().all(|&from| from == busy));
            push(&mut queue, back, 5);
            assert_eq!(served(&mut queue, 3), [back, back, busy]);
        }
    }

    #[test]
    fn a_source_sending_one_hello_at_a_time_gets_no_more_than_its_share() {
        let paced = source("203.0.113.1");
        let mut queue = queue();
        for prefix in 0..10 {
            push(&mut queue, source(&format!("10.{prefix}.0.1")), 200);
        }
        let mut since = Some(3);
        let tally = tally(&mut queue, 1100, |queue, from| {
            since = match since {
                _ if from == paced => Some(0),
                Some(3) => {
                    queue.push(paced, 1, SystemClock.now());
                    None
                }
                since => since.map(|since| since + 1),
            };
        });
        assert!(tally[&paced].abs_diff(1100 / 11) <= 2, "{}", tally[&paced]);
    }

    #[test]
    fn a_source_that_queues_its_next_hello_as_its_last_is_answered_alternates_with_a_backlogged_one()
     {
        let (chained, backlogged) = (source("192.0.2.1"), source("198.51.100.1"));
        let mut queue = queue();
        push(&mut queue, backlogged, 200);
        queue.push(chained, 1, SystemClock.now());
        let tally = tally(&mut queue, 200, |queue, from| {
            if from == chained {
                queue.push(chained, 1, SystemClock.now());
            }
        });
        assert_eq!((tally[&chained], tally[&backlogged]), (100, 100));
    }

    #[test]
    fn a_source_sending_one_hello_of_two_candidates_at_a_time_gets_half_the_calls_of_one_with_one()
    {
        let (costly, cheap) = (source("192.0.2.1"), source("198.51.100.1"));
        let charges = HashMap::from([(costly, 2), (cheap, 1)]);
        let mut queue = queue();
        queue.push(costly, 2, SystemClock.now());
        queue.push(cheap, 1, SystemClock.now());
        let tally = tally(&mut queue, 300, |queue, from| {
            queue.push(from, charges[&from], SystemClock.now());
        });
        assert_eq!((tally[&costly], tally[&cheap]), (100, 200));
    }

    /// A prefix that keeps one hello queued, each from a made-up /64 of its
    /// /48 that sends two: once idle, those sources keep a debt that their
    /// prefix's own clock never wears off.
    #[derive(Default)]
    struct Fill {
        hellos: usize,
    }

    impl Fill {
        /// Queues the fill's next hello.
        fn next(&mut self, queue: &mut HelloQueue) {
            let from = source(&format!("2001:db8:f:{:x}::1", self.hellos / 2));
            queue.push(from, 1, SystemClock.now());
            self.hellos += 1;
        }

        fn is(from: Source) -> bool {
            from.prefix() == source("2001:db8:f::").prefix()
        }

        /// Starts a fill in `queue`; a `parked` one first leaves
        /// [`MAX_IDLE`] sources idle with their debt.
        fn start(queue: &mut HelloQueue, parked: bool) -> Self {
            let mut fill = Self::default();
            if parked {
                for _ in 0..2 * MAX_IDLE {
                    fill.next(queue);
                }
                while queue.first().is_some() {
                    serve(queue);
                }
            }
            fill.next(queue);
            fill
        }
    }

    #[test]
    fn a_fill_of_idle_sources_gives_a_source_sending_one_hello_at_a_time_no_more_than_its_share() {
        for parked in [false, true] {
            let paced = source("203.0.113.1");
            let mut queue = queue();
            let mut fill = Fill::start(&mut queue, parked);
            for prefix in 0..10 {
                push(&mut queue, source(&format!("10.{prefix}.0.1")), 400);
            }
            let mut since = Some(3);
            let tally = tally(&mut queue, 3300, |queue, from| {
                if Fill::is(from) {
                    fill.next(queue);
                }
                since = match since {
                    _ if from == paced => Some(0),
                    Some(3) => {
                        queue.push(paced, 1, SystemClock.now());
                        None
                    }
                    since => since.map(|since| since + 1),
                };
            });
            assert!(
                tally[&paced].abs_diff(3300 / 12) <= 3,
                "{parked}: {}",
                tally[&paced]
            );
        }
    }

    #[test]
    fn a_fill_of_idle_sources_leaves_a_chained_source_alternating_with_a_backlogged_one() {
        for parked in [false, true] {
            let (chained, backlogged) = (source("192.0.2.1"), source("198.51.100.1"));
            let mut queue = queue();
            let mut fill = Fill::start(&mut queue, parked);
            push(&mut queue, backlogged, 400);
            queue.push(chained, 1, SystemClock.now());
            let tally = tally(&mut queue, 900, |queue, from| {
                if Fill::is(from) {
                    fill.next(queue);
                } else if from == chained {
                    queue.push(chained, 1, SystemClock.now());
                }
            });
            let (chained, backlogged) = (tally[&chained], tally[&backlogged]);
            assert!(
                chained.abs_diff(backlogged) <= 2,
                "{parked}: {chained}:{backlogged}"
            );
        }
    }

    #[test]
    fn hellos_from_a_recent_source_go_first_until_an_hour_after_its_admission() {
        let (recent, other) = (source("192.0.2.1"), source("198.51.100.1"));
        let admitted = SystemClock.now();
        let mut queue = queue();
        queue.recent.admitted(recent, admitted);
        let first = queue.push(other, 1, admitted);
        let within = queue.push(recent, 1, admitted + Duration::from_secs(3599));
        let after = queue.push(recent, 1, admitted + Duration::from_hours(1));
        let order: Vec<_> = (0..3).map(|_| serve(&mut queue).0).collect();
        assert_eq!(order, [within, first, after]);
    }

    #[test]
    fn hellos_from_a_recent_source_go_first_until_a_connection_ttl_longer_than_an_hour_has_passed()
    {
        let (recent, other) = (source("192.0.2.1"), source("198.51.100.1"));
        let ttl = Duration::from_hours(3);
        let admitted = SystemClock.now();
        let mut queue = HelloQueue::new(Recent::new(1, ttl), MAX_IDLE);
        queue.recent.admitted(recent, admitted);
        let first = queue.push(other, 1, admitted);
        let within = queue.push(
            recent,
            1,
            admitted + ttl.saturating_sub(Duration::from_secs(1)),
        );
        let after = queue.push(recent, 1, admitted + ttl);
        let order: Vec<_> = (0..3).map(|_| serve(&mut queue).0).collect();
        assert_eq!(order, [within, first, after]);
    }

    #[test]
    fn past_its_bound_the_source_admitted_longest_ago_is_no_longer_recent() {
        let [a, b, c] = ["192.0.2.1", "192.0.2.2", "192.0.2.3"].map(source);
        let start = SystemClock.now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut recent = Recent::new(2, TTL);
        recent.admitted(a, at(0));
        recent.admitted(b, at(1));
        recent.admitted(a, at(2));
        recent.admitted(c, at(3));
        assert!(recent.contains(a, at(4)));
        assert!(!recent.contains(b, at(4)));
        assert!(recent.contains(c, at(4)));
    }

    /// Returns how many prefixes and sources `queue` keeps flows for, both
    /// tiers counted together.
    fn kept(queue: &HelloQueue) -> usize {
        [&queue.recent_hellos, &queue.other_hellos]
            .into_iter()
            .map(|tier| {
                let sources: usize = tier
                    .children()
                    .map(|(_, sources)| sources.children().count())
                    .sum();
                tier.children().count() + sources
            })
            .sum()
    }

    /// Returns how many prefixes and sources, tier by tier, the hellos
    /// waiting in `queue` and the one `started` come from.
    fn held(queue: &HelloQueue, started: Option<Started>) -> usize {
        let places: Vec<_> = queue
            .places
            .values()
            .chain(started.as_ref().map(|started| &started.place))
            .collect();
        let prefixes: HashSet<_> = places
            .iter()
            .map(|place| (place.recent, place.source.prefix()))
            .collect();
        let sources: HashSet<_> = places
            .iter()
            .map(|place| (place.recent, place.source))
            .collect();
        prefixes.len() + sources.len()
    }

    /// Returns how many idle sources `queue` keeps, then how many idle
    /// prefixes in the recent group and in the other.
    fn idle(queue: &HelloQueue) -> (usize, usize, usize) {
        (
            queue.idle_sources(),
            queue.recent_hellos.idle(),
            queue.other_hellos.idle(),
        )
    }

    #[test]
    fn the_queue_keeps_flows_for_the_hellos_it_holds_and_at_most_its_idle_bounds_more() {
        let mut sources: Vec<_> = (0..100)
            .map(|n| source(&format!("2001:db8:1:{n:x}::1")))
            .collect();
        sources.extend((0..100).map(|n| source(&format!("10.{n}.0.1"))));
        sources.extend((0..100).map(|n| source(&format!("2001:db8:{:x}::1", n + 2))));
        let now = SystemClock.now();
        let mut queue = HelloQueue::new(Recent::new(sources.len(), TTL), MAX_IDLE);
        for &from in sources.iter().step_by(3) {
            queue.recent.admitted(from, now);
        }
        let turns: Vec<_> = sources
            .iter()
            .map(|&from| queue.push(from, 2, now))
            .collect();
        let within = |queue: &HelloQueue, started| {
            let (sources, recent, other) = idle(queue);
            kept(queue) <= held(queue, started) + 3 * MAX_IDLE
                && watermarks_within(queue, 2)
                && sources <= MAX_IDLE
                && recent <= MAX_IDLE
                && other <= MAX_IDLE
        };
        for &turn in turns.iter().step_by(2) {
            queue.remove(turn);
            assert!(within(&queue, None));
        }
        while queue.first().is_some() {
            let started = queue.pop();
            assert!(within(&queue, Some(started)));
            queue.settle(started);
            assert!(within(&queue, None));
        }
        assert!(kept(&queue) <= 3 * MAX_IDLE);
    }

    /// Returns whether the watermark of every [`Fair`] in `queue` is at
    /// most the lag and `max_charge` ahead of its floor.
    fn watermarks_within(queue: &HelloQueue, max_charge: u64) -> bool {
        let within = |watermark: u64, now: u64| {
            watermark.saturating_sub(now.saturating_sub(HelloQueue::LAG))
                <= HelloQueue::LAG + max_charge
        };
        [&queue.recent_hellos, &queue.other_hellos]
            .into_iter()
            .all(|tier| {
                within(tier.watermark(), tier.now())
                    && tier
                        .children()
                        .all(|(_, sources)| within(sources.watermark(), sources.now()))
            })
    }

    #[test]
    fn past_its_bound_the_idle_source_with_the_least_debt_of_the_prefix_with_the_most_is_forgotten()
    {
        let busy = source("192.0.2.200");
        let host = |n: u8| source(&format!("192.0.2.{}", 100 - n));
        let other = source("198.51.100.1");
        let mut queue = queue();
        push(&mut queue, busy, 21);
        served(&mut queue, 21);
        for n in 0..7 {
            queue.push(host(n), 2 * u64::from(n) + 1, SystemClock.now());
        }
        served(&mut queue, 7);
        assert_eq!(idle(&queue), (MAX_IDLE, 0, 1));
        push(&mut queue, other, 1);
        served(&mut queue, 1);
        assert_eq!(idle(&queue), (MAX_IDLE, 0, 2));
        let sources = queue.other_hellos.child(busy.prefix()).unwrap();
        assert!(sources.child(host(0)).is_none());
        assert!((1..7).all(|n| sources.child(host(n)).is_some()));
        assert!(sources.child(busy).is_some());
        assert_eq!((sources.now(), sources.watermark()), (20, 20));
        assert!(queue.other_hellos.child(other.prefix()).is_some());
    }

    #[test]
    fn past_its_groups_bound_the_idle_prefix_with_the_least_debt_is_forgotten_with_its_sources() {
        let busy = source("10.200.0.1");
        let v4 = |n: u8| source(&format!("10.{}.0.1", 100 - n));
        let mut queue = queue();
        push(&mut queue, busy, 21);
        served(&mut queue, 21);
        for n in 0..7 {
            queue.push(v4(n), 2 * u64::from(n) + 1, SystemClock.now());
        }
        served(&mut queue, 7);
        assert_eq!(idle(&queue), (MAX_IDLE, 0, MAX_IDLE));
        queue.push(v4(7), 15, SystemClock.now());
        served(&mut queue, 1);
        assert_eq!(idle(&queue), (MAX_IDLE - 1, 0, MAX_IDLE));
        let kept = |from: Source| queue.other_hellos.child(from.prefix()).is_some();
        assert!(!kept(v4(0)));
        assert!((1..8).all(|n| kept(v4(n))));
        assert!(kept(busy));
        let other = &queue.other_hellos;
        assert_eq!((other.now(), other.watermark()), (20, 20));
        assert_eq!(queue.recent_hellos.watermark(), 0);
    }

    #[test]
    fn past_its_bound_an_idle_source_of_the_other_group_is_forgotten_before_a_recent_one() {
        let recent = |n| source(&format!("2001:db8:{n:x}::1"));
        let other = source("198.51.100.1");
        let now = SystemClock.now();
        let mut queue = HelloQueue::new(Recent::new(MAX_IDLE, TTL), MAX_IDLE);
        for n in 0..8 {
            queue.recent.admitted(recent(n), now);
            queue.push(recent(n), 1, now);
        }
        queue.push(other, 1, now);
        served(&mut queue, 9);
        assert_eq!(idle(&queue), (MAX_IDLE, MAX_IDLE, 1));
        let sources = queue.other_hellos.child(other.prefix()).unwrap();
        assert!(sources.child(other).is_none());
        assert!((0..8).all(|n| {
            let sources = queue.recent_hellos.child(recent(n).prefix()).unwrap();
            sources.child(recent(n)).is_some()
        }));
    }

    #[test]
    fn a_prefix_that_held_many_sources_keeps_room_only_for_those_it_still_keeps() {
        let from = |n: u16| source(&format!("2001:db8:f:{n:x}::1"));
        for keep_one in [false, true] {
            let mut queue = queue();
            let turns: Vec<_> = (0..300)
                .map(|n| queue.push(from(n), 1, SystemClock.now()))
                .collect();
            served(&mut queue, 2);
            for &turn in &turns[2 + usize::from(keep_one)..] {
                queue.remove(turn);
            }
            let sources = queue.other_hellos.child(from(0).prefix()).unwrap();
            let kept = sources.children().count();
            assert_eq!(kept, 2 + usize::from(keep_one));
            assert!(
                sources.capacity() <= 4 * kept + 3,
                "{keep_one}: {}",
                sources.capacity()
            );
        }
    }

    #[test]
    fn under_normal_load_a_new_prefix_is_served_next_and_nothing_is_forgotten() {
        let mut queue = queue();
        let backlogged: Vec<_> = (0..10)
            .map(|prefix| source(&format!("10.{prefix}.0.1")))
            .collect();
        for &from in &backlogged {
            push(&mut queue, from, 2);
        }
        for n in 0..200 {
            let from = serve(&mut queue).1;
            if backlogged.contains(&from) {
                push(&mut queue, from, 1);
            }
            if n >= 20 && n % 8 == 0 {
                let new = source(&format!("2001:db8:{n:x}::1"));
                push(&mut queue, new, 1);
                assert_eq!(serve(&mut queue).1, new);
                assert_eq!(queue.other_hellos.watermark(), 0);
            }
        }
    }

    /// How many calls the backlogged and the attacking prefixes of
    /// [`queue_under_attack`] get, and how far the latest start of their
    /// group moves, over the last half of the calls.
    #[derive(Debug, PartialEq)]
    struct UnderAttack {
        backlogged: Vec<usize>,
        attackers: usize,
        moved: u64,
    }

    /// Serves 4000 hellos from 10 prefixes that keep two hellos queued, a
    /// new prefix that sends one hello every fourth call, and `attackers`
    /// prefixes that each send their next hello `delay` calls after their
    /// last is answered.
    fn queue_under_attack(max_idle: usize, attackers: u8, delay: usize) -> UnderAttack {
        const CALLS: usize = 4000;
        let backlogged: Vec<_> = (0..10)
            .map(|prefix| source(&format!("10.{prefix}.0.1")))
            .collect();
        let attacking: Vec<_> = (0..attackers)
            .map(|n| source(&format!("172.16.{n}.1")))
            .collect();
        let mut queue = HelloQueue::new(Recent::new(1, TTL), max_idle);
        for &from in &backlogged {
            push(&mut queue, from, 2);
        }
        let mut due = BTreeMap::from([(0, attacking.clone())]);
        let mut under_attack = UnderAttack {
            backlogged: vec![0; backlogged.len()],
            attackers: 0,
            moved: 0,
        };
        let mut start = 0;
        for call in 0..CALLS {
            for from in due.remove(&call).unwrap_or_default() {
                push(&mut queue, from, 1);
            }
            if call % 4 == 0 {
                push(&mut queue, source(&format!("2001:db8:{call:x}::1")), 1);
            }
            let late = call >= CALLS / 2;
            if call == CALLS / 2 {
                start = queue.other_hellos.now();
            }
            let from = serve(&mut queue).1;
            if let Some(index) = backlogged.iter().position(|&held| held == from) {
                push(&mut queue, from, 1);
                under_attack.backlogged[index] += usize::from(late);
            } else if attacking.contains(&from) {
                due.entry(call + delay).or_default().push(from);
                under_attack.attackers += usize::from(late);
            }
            assert!(watermarks_within(&queue, 1));
        }
        under_attack.moved = queue.other_hellos.now() - start;
        under_attack
    }

    #[test]
    fn prefixes_that_come_back_once_their_debt_would_be_forgotten_gain_nothing_over_backlogged_ones()
     {
        let attackers = u8::try_from(MAX_IDLE - 1).unwrap();
        let delay = MAX_IDLE + 2;
        let bounded = queue_under_attack(MAX_IDLE, attackers, delay);
        let unbounded = queue_under_attack(usize::MAX, attackers, delay);
        let near = |bounded: usize, unbounded: usize| bounded.abs_diff(unbounded) <= 2;
        assert!(
            (bounded.backlogged.iter())
                .zip(&unbounded.backlogged)
                .all(|(&bounded, &unbounded)| near(bounded, unbounded) && bounded >= 80),
            "{bounded:?} {unbounded:?}"
        );
        assert!(
            near(bounded.attackers, unbounded.attackers),
            "{bounded:?} {unbounded:?}"
        );
        assert!(bounded.moved >= 80, "{bounded:?}");
    }

    #[test]
    fn a_hello_taken_out_of_the_queue_is_never_passed_on() {
        let (a, b) = (source("192.0.2.1"), source("198.51.100.1"));
        let mut queue = queue();
        let now = SystemClock.now();
        let gone = queue.push(a, 1, now);
        let kept = queue.push(a, 1, now);
        let other = queue.push(b, 1, now);
        queue.remove(gone);
        let mut order = Vec::new();
        while queue.first().is_some() {
            order.push(serve(&mut queue).0);
        }
        assert_eq!(order, [kept, other]);
        queue.remove(kept);
        assert!(queue.places.is_empty());
    }

    #[derive(Clone, Debug)]
    enum Step {
        Push(usize, u64),
        Remove(usize),
        Pop,
        Settle,
        Admit(usize),
        Wait(u64),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (0..SOURCES.len(), 1..4_u64).prop_map(|(from, charge)| Step::Push(from, charge)),
            (0..64_usize).prop_map(Step::Remove),
            Just(Step::Pop),
            Just(Step::Settle),
            (0..SOURCES.len()).prop_map(Step::Admit),
            (0..40_u64).prop_map(Step::Wait),
        ]
    }

    const SOURCES: [&str; 8] = [
        "192.0.2.1",
        "192.0.2.2",
        "198.51.100.1",
        "203.0.113.1",
        "2001:db8:1:1::1",
        "2001:db8:1:2::1",
        "2001:db8:2:1::1",
        "2001:db8:3:1::1",
    ];

    /// Passes the next hello of `queue` on, checking it waits in `waiting`,
    /// that no hello from a recent source waits if it is not from one, and
    /// that it is not in `passed_on` yet.
    fn pass_on(
        queue: &mut HelloQueue,
        waiting: &mut BTreeMap<Turn, bool>,
        passed_on: &mut BTreeSet<Turn>,
    ) -> Result<Started, TestCaseError> {
        let turn = queue.first().expect("a hello waits");
        let recent = waiting.remove(&turn).expect("the hello waits");
        prop_assert!(recent || !waiting.values().any(|&recent| recent));
        prop_assert!(passed_on.insert(turn));
        Ok(queue.pop())
    }

    proptest! {
        #[test]
        fn every_hello_queued_and_not_taken_out_is_passed_on_once_recent_ones_first(
            steps in proptest::collection::vec(step(), 1..200),
        ) {
            let sources = SOURCES.map(source);
            let mut queue = HelloQueue::new(Recent::new(4, TTL), 3);
            let mut now = SystemClock.now();
            let mut waiting = BTreeMap::new();
            let mut taken_out = BTreeSet::new();
            let mut passed_on = BTreeSet::new();
            let mut running = None;
            for step in steps {
                match step {
                    Step::Push(from, charge) => {
                        let turn = queue.push(sources[from], charge, now);
                        waiting.insert(turn, queue.recent.contains(sources[from], now));
                    }
                    Step::Remove(at) => {
                        let outstanding: Vec<_> = waiting.keys().chain(&passed_on).copied().collect();
                        if let Some(&turn) = outstanding.get(at % outstanding.len().max(1)) {
                            queue.remove(turn);
                            if waiting.remove(&turn).is_some() {
                                taken_out.insert(turn);
                            }
                        }
                    }
                    Step::Pop => {
                        if running.is_none() && !waiting.is_empty() {
                            running = Some(pass_on(&mut queue, &mut waiting, &mut passed_on)?);
                        }
                    }
                    Step::Settle => {
                        if let Some(started) = running.take() {
                            queue.settle(started);
                        }
                    }
                    Step::Admit(from) => queue.recent.admitted(sources[from], now),
                    Step::Wait(minutes) => now += Duration::from_secs(minutes * 60),
                }
                prop_assert_eq!(queue.places.len(), waiting.len());
                prop_assert_eq!(queue.first().is_some(), !waiting.is_empty());
                prop_assert!(kept(&queue) <= held(&queue, running) + 3 * 3);
                prop_assert!(idle(&queue).0 <= 3 && idle(&queue).1 <= 3 && idle(&queue).2 <= 3);
                prop_assert!(watermarks_within(&queue, 3));
            }
            if let Some(started) = running.take() {
                queue.settle(started);
            }
            while !waiting.is_empty() {
                let started = pass_on(&mut queue, &mut waiting, &mut passed_on)?;
                queue.settle(started);
                prop_assert!(kept(&queue) <= held(&queue, None) + 3 * 3);
            }
            prop_assert!(queue.first().is_none());
            prop_assert!(passed_on.is_disjoint(&taken_out));
        }
    }

    /// A key holder that tells the test each hello it is asked to answer, and
    /// answers that no key decrypts it once the test says `go`.
    struct Held {
        client: Client<KeyHolder>,
        seen: mpsc::Receiver<Vec<u8>>,
        go: mpsc::Sender<()>,
    }

    impl Held {
        async fn start() -> Self {
            let (ours, mut theirs) = net::UnixStream::pair().unwrap();
            let (seen_tx, seen) = mpsc::channel();
            let (go, go_rx) = mpsc::channel();
            thread::spawn(move || {
                taipe_ipc::serve::<KeyHolder>(
                    &mut theirs,
                    None,
                    INCARNATION,
                    MAX_FRAME,
                    &taipe_core::clock::SystemClock,
                    |request, reply| {
                        let key_holder::Request::Handshake(handshake) = request;
                        seen_tx.send(handshake.hello.clone()).unwrap();
                        go_rx.recv().unwrap();
                        reply.answer(handshake, |_| None)
                    },
                )
            });
            let stream = compio::net::UnixStream::from_std(ours).unwrap();
            let (client, driver) = Client::<KeyHolder>::connect(stream, INCARNATION, MAX_FRAME)
                .await
                .unwrap();
            compio::runtime::spawn(driver).detach();
            Self { client, seen, go }
        }

        /// Waits until it is asked to answer a hello, and returns the hello.
        async fn asked(&self) -> Vec<u8> {
            let asked = async {
                loop {
                    match self.seen.try_recv() {
                        Ok(hello) => return hello,
                        Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
                    }
                }
            };
            compio::time::timeout(Duration::from_secs(10), asked)
                .await
                .expect("the key holder is asked within the limit")
        }
    }

    const SOURCE: Source = Source::V4(Ipv4Addr::new(192, 0, 2, 1));

    /// Calls the key holder through `calls` on a task of its own with the
    /// hello `[hello]` and `candidates`, from [`SOURCE`].
    fn call(
        calls: &Rc<KeyHolderCalls>,
        hello: u8,
        candidates: Vec<u32>,
        deadline: Instant,
    ) -> compio::runtime::JoinHandle<Result<Option<Handshaken>, taipe_ipc::Error>> {
        let calls = Rc::clone(calls);
        compio::runtime::spawn(async move {
            compio::time::timeout(
                deadline.saturating_duration_since(SystemClock.now()),
                calls.call(candidates, &|| Some(vec![hello]), deadline, SOURCE),
            )
            .await
            .unwrap_or(Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)))
        })
    }

    fn later() -> Instant {
        SystemClock.now() + Duration::from_secs(10)
    }

    /// Waits until `count` hellos wait in `calls`' queue.
    async fn waiting(calls: &KeyHolderCalls, count: usize) {
        let waited = async {
            while calls.hellos.borrow().places.len() != count {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        compio::time::timeout(Duration::from_secs(10), waited)
            .await
            .expect("the hellos are queued within the limit");
    }

    #[compio::test]
    async fn hellos_of_one_source_waiting_for_the_key_holder_are_passed_on_in_the_order_they_arrived()
     {
        let held = Held::start().await;
        let calls = KeyHolderCalls::new(
            held.client.clone(),
            Recent::new(1, TTL),
            MAX_IDLE,
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        );
        let in_flight = call(&calls, 0, vec![0], later());
        assert_eq!(held.asked().await, [0]);
        let first = call(&calls, 1, vec![0], later());
        waiting(&calls, 1).await;
        let abandoned = call(&calls, 2, vec![0], later());
        waiting(&calls, 2).await;
        let second = call(&calls, 3, vec![0], later());
        waiting(&calls, 3).await;
        assert!(abandoned.cancel().await.is_none());
        waiting(&calls, 2).await;
        held.go.send(()).unwrap();
        assert!(matches!(in_flight.await.unwrap(), Ok(None)));
        assert_eq!(held.asked().await, [1]);
        held.go.send(()).unwrap();
        assert!(matches!(first.await.unwrap(), Ok(None)));
        assert_eq!(held.asked().await, [3]);
        held.go.send(()).unwrap();
        assert!(matches!(second.await.unwrap(), Ok(None)));
    }

    #[compio::test]
    async fn a_waiting_call_whose_hello_is_gone_by_its_turn_leaves_the_queue_unmade() {
        let held = Held::start().await;
        let calls = KeyHolderCalls::new(
            held.client.clone(),
            Recent::new(1, TTL),
            MAX_IDLE,
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        );
        let in_flight = call(&calls, 0, vec![0], later());
        assert_eq!(held.asked().await, [0]);
        let gone = {
            let calls = Rc::clone(&calls);
            compio::runtime::spawn(
                async move { calls.call(vec![0], &|| None, later(), SOURCE).await },
            )
        };
        waiting(&calls, 1).await;
        let next = call(&calls, 2, vec![0], later());
        waiting(&calls, 2).await;
        held.go.send(()).unwrap();
        assert!(matches!(in_flight.await.unwrap(), Ok(None)));
        assert!(matches!(gone.await.unwrap(), Ok(None)));
        assert_eq!(held.asked().await, [2]);
        held.go.send(()).unwrap();
        assert!(matches!(next.await.unwrap(), Ok(None)));
    }

    #[compio::test]
    async fn a_waiting_hello_whose_deadline_passes_is_never_passed_on() {
        let held = Held::start().await;
        let calls = KeyHolderCalls::new(
            held.client.clone(),
            Recent::new(1, TTL),
            MAX_IDLE,
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        );
        let in_flight = call(&calls, 0, vec![0], later());
        assert_eq!(held.asked().await, [0]);
        let expiring = call(
            &calls,
            1,
            vec![0],
            SystemClock.now() + Duration::from_millis(50),
        );
        assert!(matches!(
            expiring.await.unwrap(),
            Err(taipe_ipc::Error::Unanswered(Unanswered::Expired))
        ));
        assert!(calls.hellos.borrow().places.is_empty());
        let next = call(&calls, 2, vec![0], later());
        waiting(&calls, 1).await;
        held.go.send(()).unwrap();
        assert!(matches!(in_flight.await.unwrap(), Ok(None)));
        assert_eq!(held.asked().await, [2]);
        held.go.send(()).unwrap();
        assert!(matches!(next.await.unwrap(), Ok(None)));
    }

    #[compio::test]
    async fn a_hello_is_charged_one_trial_decryption_per_candidate() {
        let held = Held::start().await;
        let calls = KeyHolderCalls::new(
            held.client.clone(),
            Recent::new(1, TTL),
            MAX_IDLE,
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        );
        let in_flight = call(&calls, 0, vec![0], later());
        assert_eq!(held.asked().await, [0]);
        let waiting_call = call(&calls, 1, vec![0, 2, 5], later());
        waiting(&calls, 1).await;
        let (_, Started { charged, .. }) = calls.hellos.borrow().next_up().unwrap();
        assert_eq!(charged, 3);
        drop(waiting_call);
        held.go.send(()).unwrap();
        assert!(matches!(in_flight.await.unwrap(), Ok(None)));
    }

    /// Has a gate on `SOURCE` pass a hello on to a key holder and its ticket
    /// to an ACL server that answers `admitted`. Returns the gate, what the
    /// hello came to, and the connections the ACL server is told closed.
    async fn answered(
        admitted: Admitted,
    ) -> (
        Gate,
        Option<super::Established>,
        mpsc::Receiver<ConnectionId>,
    ) {
        let key = ServerKey::new(Zeroizing::new([42; 32]));
        let server = *key.public();
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        thread::spawn(move || {
            let ticket_key = TicketKey::new(Zeroizing::new([5; TicketKey::LEN]));
            key_holder::Server::new(
                key.into(),
                ticket_key,
                root(),
                LIMITS,
                TTL,
                std::sync::Arc::new(taipe_wire::OsRandom),
            )
            .unwrap()
            .serve(
                &mut theirs,
                INCARNATION,
                MAX_FRAME,
                &taipe_core::clock::SystemClock,
                &(),
                Duration::MAX,
            )
        });
        let stream = compio::net::UnixStream::from_std(ours).unwrap();
        let (key_holder, driver) = Client::<KeyHolder>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        let (acl, closed) = acl(Some(admitted)).await;
        let gate = Gate::new(
            vec![server],
            key_holder,
            acl,
            Accepting::default(),
            1,
            TTL,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        );
        let (_, hello) = ClientHandshake::<ingest::Limits>::start(
            &[7; 32],
            &server,
            jiff::Timestamp::now(),
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap();
        let reader = RefCell::new(HelloReader::default());
        reader.borrow_mut().push(&hello);
        let arrived = Event::new();
        let answer = gate.answer(&reader, &arrived, later(), SOURCE);
        let outcome = compio::time::timeout(Duration::from_secs(10), answer)
            .await
            .expect("the hello is answered within the limit");
        (gate, outcome, closed)
    }

    #[compio::test]
    async fn an_accepted_hello_makes_its_source_recent() {
        let (gate, outcome, closed) = answered(accepted(Vec::new())).await;
        let Some(established) = outcome else {
            panic!("the hello is not answered");
        };
        assert!(
            gate.key_holder
                .hellos
                .borrow()
                .recent
                .contains(SOURCE, SystemClock.now())
        );
        let (admission, _, _) = established;
        let recorded = recorded(Ok(Ok(admission)));
        let connection = recorded.connection();
        drop(recorded);
        assert_eq!(told_closed(&closed, 1).await, [connection]);
    }

    #[compio::test]
    async fn a_busy_hello_leaves_its_source_out_of_the_recent_ones() {
        let (gate, outcome, _) = answered(Admitted::Busy).await;
        assert!(outcome.is_some());
        assert!(
            !gate
                .key_holder
                .hellos
                .borrow()
                .recent
                .contains(SOURCE, SystemClock.now())
        );
    }

    #[test]
    fn report_rate_limit_allows_burst_counts_suppressed_refills_and_resets() {
        let mut limit = ReportRateLimit::new(NonZeroU64::new(3).unwrap(), Duration::from_secs(1));
        let start = Instant::from_nanos(10_000_000_000);

        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start), Some(0));

        assert_eq!(limit.allow(start), None);
        assert_eq!(limit.allow(start + Duration::from_millis(200)), None);
        assert_eq!(limit.allow(start + Duration::from_millis(500)), None);
        assert_eq!(limit.allow(start + Duration::from_millis(999)), None);

        let one_sec = start + Duration::from_secs(1);
        assert_eq!(limit.allow(one_sec), Some(4));
        assert_eq!(limit.allow(one_sec), None);

        let three_sec = start + Duration::from_secs(3);
        assert_eq!(limit.allow(three_sec), Some(1));
        assert_eq!(limit.allow(three_sec), Some(0));
        assert_eq!(limit.allow(three_sec), None);
    }

    #[test]
    fn report_rate_limit_preserves_sub_interval_remainder_and_caps_at_burst() {
        let mut limit = ReportRateLimit::new(NonZeroU64::new(2).unwrap(), Duration::from_secs(1));
        let start = Instant::from_nanos(1_000_000_000);

        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start + Duration::from_millis(600)), None);

        assert_eq!(limit.allow(start + Duration::from_millis(1200)), Some(1));
        assert_eq!(limit.allow(start + Duration::from_millis(1999)), None);
        assert_eq!(limit.allow(start + Duration::from_millis(2000)), Some(1));

        let much_later = start + Duration::from_secs(100);
        assert_eq!(limit.allow(much_later), Some(0));
        assert_eq!(limit.allow(much_later), Some(0));
        assert_eq!(limit.allow(much_later), None);
    }

    #[test]
    fn report_rate_limit_handles_backwards_clock_and_saturating_extremes() {
        let mut limit = ReportRateLimit::new(NonZeroU64::new(2).unwrap(), Duration::from_secs(1));
        let start = Instant::from_nanos(5_000_000_000);

        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start), Some(0));
        assert_eq!(limit.allow(start - Duration::from_secs(3)), None);
        assert_eq!(limit.allow(start + Duration::from_secs(1)), Some(1));

        limit.suppressed = u64::MAX;
        assert_eq!(limit.allow(start + Duration::from_secs(1)), None);
        assert_eq!(limit.suppressed, u64::MAX);

        let far = Instant::from_nanos(u64::MAX);
        assert_eq!(limit.allow(far), Some(u64::MAX));
        assert_eq!(limit.allow(far), Some(0));
        assert_eq!(limit.allow(far), None);
    }

    #[test]
    fn source_web_uses_its_own_prefix_handshake_cap_and_recent_entry() {
        let loopback = Source::V4(Ipv4Addr::LOCALHOST);
        assert_ne!(Source::Web.prefix(), loopback.prefix());
        assert_eq!(Source::Web.to_string(), "web");

        let handshakes = Rc::new(Handshakes {
            max_per_source: 1,
            count: Cell::new(0),
            by_source: RefCell::default(),
            ended: Event::new(),
        });
        let web_slot = HandshakeSlot::take(&handshakes, Source::Web).expect("web slot");
        assert!(HandshakeSlot::take(&handshakes, Source::Web).is_none());
        let tcp_slot = HandshakeSlot::take(&handshakes, loopback).expect("loopback unaffected");
        drop((web_slot, tcp_slot));

        let now = Instant::from_nanos(1_000_000_000);
        let mut recent = Recent::new(8, Duration::from_mins(30));
        recent.admitted(Source::Web, now);
        assert!(recent.contains(Source::Web, now));
        assert!(!recent.contains(loopback, now));
    }
}
