//! What the ingest and query fronts share: accepting connections, capping
//! and timing their handshakes, passing hellos on to the key holder and
//! tickets to the ACL server, telling the ACL server which connections
//! closed, sealing and opening frames, and draining when the front stops.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fmt::{self, Display};
use std::future::{self, Future};
use std::hash::Hash;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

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
use taipe_ipc::{Client, Unanswered};
use taipe_wire::auth::{ConnectionId, Ticket};
use taipe_wire::message::MAX_MESSAGE;
use taipe_wire::noise::{HelloReader, KEY_LEN, Reached, Transport};
use tracing::{debug, warn};

use crate::acl::{Acl, Admit, Admitted, Closed, Refused};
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
    /// Who a connection comes from, as far as capping handshakes per source
    /// goes.
    type Peer: Hash + Eq + Clone + Display + 'static;

    /// Returns the next connection, with where it came from.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Peer)>>;
}

impl Listener for TcpListener {
    type Stream = TcpStream;
    type Peer = Source;

    async fn accept(&self) -> io::Result<(TcpStream, Source)> {
        let (stream, address) = Self::accept(self).await?;
        Ok((stream, address.ip().into()))
    }
}

/// Where a TCP connection comes from: an IPv4 address, or the /64 an IPv6
/// address is in, since one host is commonly given a whole /64 and could
/// otherwise pass for countless sources.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Source {
    V4(Ipv4Addr),
    /// The upper 64 bits of the address.
    V6(u64),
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
    fn handshake_timeout(&self) -> Duration {
        let spread = self
            .handshake_timeout_max
            .saturating_sub(self.handshake_timeout_min);
        let spread_ms = u64::try_from(spread.as_millis()).unwrap_or(u64::MAX);
        let drawn = getrandom::u64().map_or(0, |random| random % spread_ms.saturating_add(1));
        self.handshake_timeout_min + Duration::from_millis(drawn)
    }
}

/// The state of a front that its connections share, whatever protocol they
/// speak past the handshake.
pub(crate) struct Gate {
    /// The public keys of the server's keys, the primary key first.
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
}

impl Gate {
    /// Reads hellos to the server's keys whose public keys are `keys`, the
    /// primary key first, and answers those `key_holder` answers once `acl`
    /// admits their tickets.
    pub fn new(
        keys: Vec<[u8; KEY_LEN]>,
        key_holder: Client<KeyHolder>,
        acl: Client<Acl>,
        accepting: Accepting,
    ) -> Self {
        Self {
            keys,
            key_holder: KeyHolderCalls::new(key_holder),
            fences: Rc::new(Fences {
                acl,
                connections: RefCell::default(),
            }),
            accepting,
            handshake_timeout: accepting.handshake_timeout(),
            stopping: CancelToken::new(),
            aborting: CancelToken::new(),
            tasks: Cell::new(0),
            task_ended: Event::new(),
        }
    }

    pub fn acl(&self) -> &Client<Acl> {
        &self.fences.acl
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

    /// Serves the connection of `identity`, whose handshake just completed
    /// and which the ACL server recorded, until it ends. `reply` is handshake
    /// message 2, to send before the first frame.
    fn established(
        &self,
        identity: IdentityId,
        recorded: Recorded,
        transport: Transport,
        reply: Vec<u8>,
        reader: impl AsyncRead,
        writer: impl AsyncWrite,
    ) -> impl Future<Output = io::Result<()>>;

    /// Sends `reply`, handshake message 2, to a connection over a cap on
    /// connections, then ends it as busy.
    fn busy(
        &self,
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
        let handshakes = Rc::new(Handshakes::<L::Peer> {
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
                Ok(accepted) => accepted,
                Err(error) => {
                    warn!(%error, "cannot accept a connection");
                    compio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            };
            let Some(slot) = HandshakeSlot::take(&handshakes, source.clone()) else {
                debug!(%source, "too many handshakes from one source");
                continue;
            };
            let deadline = Instant::now() + gate.handshake_timeout;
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
    async fn serve<S: Splittable<ReadHalf: AsyncRead, WriteHalf: AsyncWrite>, P: Hash + Eq>(
        &self,
        stream: S,
        deadline: Instant,
        slot: HandshakeSlot<P>,
    ) -> io::Result<()> {
        let gate = self.gate();
        let served = async {
            let (mut reader, writer) = stream.split();
            let handshake =
                compio::time::timeout_at(deadline, gate.handshake(&mut reader, deadline));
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
                    self.established(identity, recorded, transport, reply, reader, writer)
                        .await
                }
                Admission::Busy => self.busy(transport, reply, writer).await,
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
    /// server's answer with the transport and message 2. A hello that is bad or refused,
    /// or after which the client sends bytes before its reply, gets no reply:
    /// everything after it is read and discarded until the client hangs up,
    /// when this returns `None`.
    async fn handshake(
        &self,
        reader: &mut impl AsyncRead,
        deadline: Instant,
    ) -> io::Result<Option<Established>> {
        let hellos = RefCell::new(Hellos {
            reader: HelloReader::new(&self.keys),
            read: 0,
            reached: VecDeque::new(),
        });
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
                let mut hellos = hellos.borrow_mut();
                hellos.read += chunk.len();
                if let Some(reached) = hellos.reader.push(&chunk) {
                    let at = hellos.read;
                    hellos.reached.push_back((reached, at));
                    arrived.notify_all();
                }
            }
        };
        let answering = async {
            loop {
                until(&arrived, || !hellos.borrow().reached.is_empty()).await;
                let (reached, at) = hellos
                    .borrow_mut()
                    .reached
                    .pop_front()
                    .expect("a hello was passed on");
                match self
                    .answer(reached, deadline, &|| hellos.borrow().read > at)
                    .await
                {
                    Outcome::Established(established) => return *established,
                    Outcome::NoCandidate => {}
                    Outcome::Discard => future::pending::<()>().await,
                }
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

    /// Has the key holder answer `reached`, a hello the front read, by
    /// `deadline`, and the ACL server admit its ticket, unless bytes arrived
    /// past it before either answered, as `passed` tells.
    async fn answer(
        &self,
        Reached { hello, candidates }: Reached,
        deadline: Instant,
        passed: &dyn Fn() -> bool,
    ) -> Outcome {
        let Handshaken { answer, ticket } = match self
            .key_holder
            .call(Handshake { hello, candidates }, deadline)
            .await
        {
            Ok(Some(handshaken)) => handshaken,
            Ok(None) | Err(taipe_ipc::Error::Unanswered(Unanswered::Expired)) => {
                return Outcome::NoCandidate;
            }
            Err(error) => {
                warn!(%error, "the key holder did not answer a hello");
                return Outcome::Discard;
            }
        };
        if passed() {
            debug!("bytes arrived after a hello, before its reply");
            return Outcome::Discard;
        }
        match self.admit(ticket).await {
            Ok(Ok(_)) if passed() => {
                debug!("bytes arrived after a hello, before its reply");
                Outcome::Discard
            }
            Ok(Ok(admission)) => {
                let (transport, reply) = answer.into_parts();
                Outcome::Established(Box::new((admission, transport, reply)))
            }
            Ok(Err(Refused)) => {
                debug!("hello refused");
                Outcome::Discard
            }
            Err(error) => {
                warn!(%error, "the ACL server did not answer a ticket");
                Outcome::Discard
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
        let fence = self.fences.admitting(connection);
        let call = self.fences.acl.call(Admit { ticket });
        let fences = Rc::clone(&self.fences);
        let (answer, answered) = oneshot::channel();
        compio::runtime::spawn(async move {
            let _ = answer.send(fences.admitted(connection, fence, call.await));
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
/// the token that fencing it cancels, and the channel to the ACL server.
struct Fences {
    acl: Client<Acl>,
    connections: RefCell<HashMap<ConnectionId, CancelToken>>,
}

impl Fences {
    /// Lists `connection` before its ticket is passed on, so that an answer
    /// fencing it finds it whichever of the two answers is taken first.
    fn admitting(&self, connection: ConnectionId) -> CancelToken {
        let fence = CancelToken::new();
        self.connections
            .borrow_mut()
            .insert(connection, fence.clone());
        fence
    }

    /// Takes the ACL server's `answer` to the ticket of `connection`, listed
    /// with `fence`: cancels the fence of each connection an acceptance
    /// fences, and keeps `connection` listed only if it is accepted.
    fn admitted(
        self: &Rc<Self>,
        connection: ConnectionId,
        fence: CancelToken,
        answer: Result<Result<Admitted, Refused>, taipe_ipc::Error>,
    ) -> Result<Result<Admission, Refused>, taipe_ipc::Error> {
        let admission = match answer {
            Ok(Ok(Admitted::Accepted { identity, fenced })) => {
                let connections = self.connections.borrow();
                for fence in fenced.iter().filter_map(|fenced| connections.get(fenced)) {
                    fence.clone().cancel();
                }
                return Ok(Ok(Admission::Accepted {
                    identity,
                    recorded: Recorded {
                        fences: Rc::clone(self),
                        connection,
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

/// A connection the ACL server recorded, until it is dropped, which tells
/// the ACL server that it closed.
pub(crate) struct Recorded {
    fences: Rc<Fences>,
    connection: ConnectionId,
    fence: CancelToken,
}

impl Recorded {
    /// Returns the id the key holder drew for the connection.
    pub fn connection(&self) -> ConnectionId {
        self.connection
    }

    /// Returns once the ACL server has fenced the connection.
    pub async fn fenced(&self) {
        self.fence.clone().wait().await;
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
/// the order they were made. A waiting call leaves with its connection's
/// handshake; the call in flight runs to its answer, so that the key holder
/// never holds more than one.
struct KeyHolderCalls {
    client: Client<KeyHolder>,
    /// The turns of the waiting calls, oldest first.
    waiting: RefCell<VecDeque<u64>>,
    next: Cell<u64>,
    in_flight: Cell<bool>,
    /// Notified when a call leaves the queue or its answer arrives.
    changed: Event,
}

impl KeyHolderCalls {
    fn new(client: Client<KeyHolder>) -> Rc<Self> {
        Rc::new(Self {
            client,
            waiting: RefCell::default(),
            next: Cell::new(0),
            in_flight: Cell::new(false),
            changed: Event::new(),
        })
    }

    async fn call(
        self: &Rc<Self>,
        handshake: Handshake,
        deadline: Instant,
    ) -> Result<Option<Handshaken>, taipe_ipc::Error> {
        let turn = self.next.get();
        self.next.set(turn + 1);
        self.waiting.borrow_mut().push_back(turn);
        let waiting = Waiting { calls: self, turn };
        until(&self.changed, || {
            !self.in_flight.get() && self.waiting.borrow().front() == Some(&turn)
        })
        .await;
        drop(waiting);
        self.in_flight.set(true);
        let call = self.client.call_by(handshake, deadline);
        let (answer, answered) = oneshot::channel();
        let calls = Rc::clone(self);
        compio::runtime::spawn(async move {
            let _ = answer.send(call.await);
            calls.in_flight.set(false);
            calls.changed.notify_all();
        })
        .detach();
        answered
            .await
            .expect("a call in flight runs while anyone waits for its answer")
    }
}

/// A call's place among the waiting ones, given up when it is dropped.
struct Waiting<'a> {
    calls: &'a KeyHolderCalls,
    turn: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.calls
            .waiting
            .borrow_mut()
            .retain(|&turn| turn != self.turn);
        self.calls.changed.notify_all();
    }
}

/// An admitted connection: what the ACL server admitted it as, its
/// transport, and message 2, to send before the first frame.
type Established = (Admission, Transport, Vec<u8>);

/// What one hello the front passed on came to.
enum Outcome {
    Established(Box<Established>),
    /// It decrypted under none of the keys it was passed on for; a longer
    /// hello may still arrive.
    NoCandidate,
    /// It gets no reply, and everything the client sends is discarded.
    Discard,
}

/// What a connection's handshake has read: the hello so far, the bytes read,
/// and each hello passed on that waits for the key holder, with the bytes
/// read when it was passed on.
struct Hellos {
    reader: HelloReader,
    read: usize,
    reached: VecDeque<(Reached, usize)>,
}

/// The handshakes in progress through one accept loop, in all and by source.
struct Handshakes<P> {
    max_per_source: usize,
    count: Cell<usize>,
    by_source: RefCell<HashMap<P, usize>>,
    /// Notified when a handshake ends, so that the accept loop can go on.
    ended: Event,
}

/// Counts a connection among the handshakes in progress until it is
/// dropped.
pub(crate) struct HandshakeSlot<P: Hash + Eq> {
    handshakes: Rc<Handshakes<P>>,
    source: P,
}

impl<P: Hash + Eq + Clone> HandshakeSlot<P> {
    /// Counts a handshake from `source`, unless that source has as many in
    /// progress as it may.
    fn take(handshakes: &Rc<Handshakes<P>>, source: P) -> Option<Self> {
        let mut by_source = handshakes.by_source.borrow_mut();
        let count = by_source.entry(source.clone()).or_default();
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

impl<P: Hash + Eq> Drop for HandshakeSlot<P> {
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
    /// than a message, as answers queued behind them would be.
    sending: Cell<usize>,
    /// Notified when the server may want input again.
    pub readable: Event,
    /// Notified when the server may have output, or have finished.
    pub writable: Event,
}

impl<S: Session> Connection<S> {
    /// How long the last message of a connection cut short may take to
    /// write: about what a socket with room takes at once.
    const CUT_WRITE: Duration = Duration::from_millis(100);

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
                    debug!(?identity, %error, "connection cut inside a frame");
                }
                if let Err(error) = self.server.borrow_mut().eof() {
                    debug!(?identity, %error, "connection cut short");
                }
                self.writable.notify_all();
                return Ok(());
            }
            data.clear();
            if let Err(error) = self.transport.borrow_mut().open(&mut data) {
                debug!(?identity, %error, "a frame failed");
                return Err(io::Error::other(error));
            }
            self.server.borrow_mut().push(&data);
        }
    }

    /// Cuts the connection short, once its tasks are dropped, with `ended`,
    /// a server holding only its last message: whatever the connection still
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
    use std::io::{Read, Write};
    use std::os::unix::net;
    use std::sync::mpsc;
    use std::thread;

    use taipe_ipc::{IncarnationId, Monotonic};
    use taipe_wire::auth::TicketKey;
    use taipe_wire::ingest::{self, Budget, IngestServer, Reason};
    use taipe_wire::noise::{ClientHandshake, ServerKey};
    use zeroize::Zeroizing;

    use super::*;
    use crate::acl::Request;
    use crate::key_holder;

    const INCARNATION: IncarnationId = IncarnationId([3; 32]);
    const MAX_FRAME: usize = 1 << 16;
    const OLDER: ConnectionId = ConnectionId([1; ConnectionId::LEN]);
    const NEWER: ConnectionId = ConnectionId([2; ConnectionId::LEN]);

    /// Returns fences on an ACL server that answers each `Closed`, is asked
    /// nothing else, and tells the test which connection each names.
    async fn fences() -> (Rc<Fences>, mpsc::Receiver<ConnectionId>) {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let (closed_tx, closed) = mpsc::channel();
        thread::spawn(move || {
            taipe_ipc::serve::<Acl>(
                &mut theirs,
                None,
                INCARNATION,
                MAX_FRAME,
                |request, reply| match request {
                    Request::Closed(closed) => {
                        let _ = closed_tx.send(closed.connection);
                        reply.answer(closed, |_| ())
                    }
                    request => panic!("{request:?} is not a closed"),
                },
            )
        });
        let stream = compio::net::UnixStream::from_std(ours).unwrap();
        let (acl, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
            .await
            .unwrap();
        compio::runtime::spawn(driver).detach();
        let fences = Rc::new(Fences {
            acl,
            connections: RefCell::default(),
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

    fn accepted(fenced: Vec<ConnectionId>) -> Admitted {
        Admitted::Accepted {
            identity: IdentityId([7; 16]),
            fenced,
        }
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
        let older = fences.admitting(OLDER);
        let newer = fences.admitting(NEWER);
        let newer = recorded(fences.admitted(NEWER, newer, Ok(Ok(accepted(vec![OLDER])))));
        let older = recorded(fences.admitted(OLDER, older, Ok(Ok(accepted(Vec::new())))));
        assert!(older.fence.is_cancelled());
        assert!(!newer.fence.is_cancelled());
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
            let fence = fences.admitting(OLDER);
            let admission = fences.admitted(OLDER, fence.clone(), answer);
            assert!(!matches!(admission, Ok(Ok(Admission::Accepted { .. }))));
            assert!(fences.connections.borrow().is_empty());
            let newer = fences.admitting(NEWER);
            drop(recorded(fences.admitted(
                NEWER,
                newer,
                Ok(Ok(accepted(vec![OLDER]))),
            )));
            assert!(!fence.is_cancelled());
        }
        assert_eq!(told_closed(&closed, 3).await, [NEWER; 3]);
    }

    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 8,
    };

    fn session() -> IngestServer {
        IngestServer::new(LIMITS, Budget::new(1 << 20, Duration::from_secs(1)))
    }

    /// Returns an ingest connection as a front holds one once its handshake
    /// is done, and its reply.
    fn connection() -> (Connection<IngestServer>, Vec<u8>) {
        let key = ServerKey::new(Zeroizing::new([42; 32]));
        let server = *key.public();
        let ticket_key = TicketKey::new(Zeroizing::new([5; TicketKey::LEN]));
        let key_holder = key_holder::Server::new(key.into(), ticket_key, LIMITS);
        let (_, hello) =
            ClientHandshake::<ingest::Limits>::start(&[7; 32], &server, jiff::Timestamp::now())
                .unwrap();
        let Reached { hello, candidates } = HelloReader::new(&[server]).push(&hello).unwrap();
        let handshake = Handshake { hello, candidates };
        let Handshaken { answer, .. } = key_holder.handshake(&handshake, Monotonic::now()).unwrap();
        let (transport, reply) = answer.into_parts();
        (Connection::new(session(), transport, reply.clone()), reply)
    }

    fn fenced() -> IngestServer {
        let mut fenced = session();
        fenced.close(Reason::Fenced);
        fenced
    }

    #[compio::test]
    async fn a_connection_cut_between_frames_writes_its_reply_then_its_last_message() {
        let (connection, reply) = connection();
        let (ours, mut peer) = net::UnixStream::pair().unwrap();
        let ours = compio::net::UnixStream::from_std(ours).unwrap();
        connection.cut(fenced(), ours).await.unwrap();
        let mut written = Vec::new();
        peer.read_to_end(&mut written).unwrap();
        assert!(written.starts_with(&reply));
        assert!(written.len() > reply.len());
    }

    #[compio::test]
    async fn a_connection_cut_while_a_frame_is_being_written_writes_nothing_more() {
        let (connection, _) = connection();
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
}
