use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::Instant;

use compio::BufResult;
use compio::buf::{IoBuf, IoBufMut};
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpStream, UnixStream};
use compio::time::timeout;
use taipe_client::{Credential, Reach};
use taipe_core::clock::Clock;
use taipe_core::log::Append;
use taipe_wire::ingest::{self, AppendFailure, Event, Failure, IngestClient, Reason, SendError};
use taipe_wire::noise::{
    ClientHandshake, Established, HandshakeError, StartNonce, Transport, TransportError,
};
use taipe_wire::{Backoff, Random};
use tracing::{info, warn};

use crate::{Answer, Limits, Upload, UploadError, Waiting};

pub struct Server {
    dialer: Dialer,
    live: Option<Live>,
    limits: Limits,
    last_start: Instant,
    start_nonce: StartNonce,
    /// How long the server may take with the next answer, or with its `End`
    /// once it has begun to send one or the collector finished.
    answer_wait: Duration,
    /// Why the connection ended while nothing was in flight, for the next
    /// request or [`Upload::finish`] to fail with.
    gone: Option<UploadError>,
    unavailable: Backoff,
    /// Until when the last wait drawn after an `UNAVAILABLE` answer holds.
    unavailable_until: Instant,
}

struct Dialer {
    reach: Reach,
    credential: Credential,
    backoff: Backoff,
    handshake_wait: Duration,
    connected_at: Instant,
    /// When something, bytes or the close of the stream, was last read from
    /// the connection before any send on it failed.
    last_read: Instant,
    /// The wait a busy server named, slept instead of the backoff before the
    /// next dial.
    busy: Option<Duration>,
    random: Arc<dyn Random + Send + Sync>,
    clock: Box<dyn Clock>,
}

/// A connection as a dial makes it, with what its reply announces.
struct Connected {
    live: Live,
    limits: Limits,
    /// When the collector starts no more requests on it.
    last_start: Instant,
    start_nonce: StartNonce,
}

/// A connection's stream, over TCP or a Unix socket.
enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Socket {
    /// Resolves once something can be read, or the stream failed: by a peek
    /// over TCP, which returns the error, and by readiness over a Unix
    /// socket, whose error the next read returns.
    async fn readable(&self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => {
                let BufResult(peeked, _) = stream.peek(Vec::with_capacity(1)).await;
                peeked.map(drop)
            }
            Self::Unix(stream) => stream.to_poll_fd()?.read_ready().await,
        }
    }
}

impl AsyncRead for Socket {
    async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
        match self {
            Self::Tcp(stream) => stream.read(buf).await,
            Self::Unix(stream) => stream.read(buf).await,
        }
    }
}

impl AsyncWrite for Socket {
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        match self {
            Self::Tcp(stream) => stream.write(buf).await,
            Self::Unix(stream) => stream.write(buf).await,
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush().await,
            Self::Unix(stream) => stream.flush().await,
        }
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.shutdown().await,
            Self::Unix(stream) => stream.shutdown().await,
        }
    }
}

struct Live {
    stream: Socket,
    transport: Transport,
    client: IngestClient,
    plain: Vec<u8>,
    /// What [`Live::spoken`] found: an event the server sent, or why the
    /// connection failed, for [`Live::next_event`] to return next.
    unread: Option<Result<Event, UploadError>>,
    /// Whether sending failed: the error may have taken a reset, after which
    /// a read returns the close of the stream though the server sent none.
    send_failed: bool,
}

impl Server {
    const READ_CHUNK: usize = 64 << 10;
    const ANSWER: Duration = Duration::from_secs(120);
    const UNAVAILABLE_FIRST: Duration = Duration::from_secs(1);
    const UNAVAILABLE_MAX: Duration = Duration::from_secs(60);

    /// Connects to the ingest listener by `reach`, at once and then after
    /// each failed attempt's backoff.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError::NotPermitted`] if the collector may not make
    /// or connect to its Unix socket, which it does not try again.
    pub async fn connect(
        reach: Reach,
        credential: Credential,
        random: Arc<dyn Random + Send + Sync>,
        clock: Box<dyn Clock>,
    ) -> Result<Self, UploadError> {
        let mut dialer = Dialer {
            reach,
            credential,
            backoff: Backoff::new(Dialer::BACKOFF_FIRST, Dialer::BACKOFF_MAX),
            handshake_wait: Dialer::HANDSHAKE_FIRST,
            connected_at: clock.now(),
            last_read: clock.now(),
            busy: None,
            random,
            clock,
        };
        let Connected {
            live,
            limits,
            last_start,
            start_nonce,
        } = dialer.dial().await?;
        let unavailable_until = dialer.clock.now();
        Ok(Self {
            dialer,
            live: Some(live),
            limits,
            last_start,
            start_nonce,
            answer_wait: Self::ANSWER,
            gone: None,
            unavailable: Backoff::new(Self::UNAVAILABLE_FIRST, Self::UNAVAILABLE_MAX),
            unavailable_until,
        })
    }

    /// Returns the connection and the dialer that made it, or why there is
    /// no connection: how it ended while nothing was in flight, once, and
    /// else that it is not connected.
    fn live(&mut self) -> Result<(&mut Live, &mut Dialer), UploadError> {
        match &mut self.live {
            Some(live) => Ok((live, &mut self.dialer)),
            None => Err(self
                .gone
                .take()
                .unwrap_or_else(|| UploadError::Ended("not connected".into()))),
        }
    }

    /// Returns the next event the server sent, or, past `answer_wait`, that
    /// the `awaited` did not come in time.
    async fn next_event(&mut self, awaited: &str) -> Result<Event, UploadError> {
        let wait = self.answer_wait;
        let (live, dialer) = self.live()?;
        timeout(wait, live.next_event(dialer))
            .await
            .map_err(|_| UploadError::Ended(format!("no {awaited} in time")))?
    }

    /// Returns the answer `event` gives, or the error it stands for. An
    /// answer other than `UNAVAILABLE` starts the unavailable backoff over.
    fn answered(&mut self, event: &Event) -> Result<Answer, UploadError> {
        let answer = match *event {
            Event::Head { answer, .. } => answer.map(Answer::Head),
            Event::Append { answer, .. } => match answer {
                Ok(appended) => Ok(Answer::Appended(appended)),
                Err(AppendFailure::Corrupt(_)) => Ok(Answer::Corrupt),
                Err(AppendFailure::Failure(failure)) => Err(failure),
            },
            Event::End(reason) => return Err(self.ended(reason)),
            Event::Fenced { hello } => return Err(UploadError::Fenced { hello }),
        };
        let answer = match answer {
            Ok(answer) => Ok(answer),
            Err(Failure::Unavailable) => {
                return Ok(Answer::Busy {
                    retry_after: self.unavailable_wait(),
                });
            }
            Err(Failure::Busy { retry_after_ms }) => Ok(Answer::Busy {
                retry_after: Dialer::named_wait(retry_after_ms),
            }),
            Err(Failure::Denied) => Err(UploadError::Denied),
            Err(Failure::Unsupported) => Err(UploadError::Ended(
                "the server does not support a request".into(),
            )),
            Err(Failure::Unspecified) => {
                Err(UploadError::Ended("the server failed a request".into()))
            }
        };
        self.unavailable.reset();
        answer
    }

    /// Returns how long to hold sending after an `UNAVAILABLE` answer: what
    /// is left of the last wait drawn, or, once it has passed, a new draw.
    fn unavailable_wait(&mut self) -> Duration {
        let now = self.dialer.clock.now();
        let left = self.unavailable_until.saturating_duration_since(now);
        if !left.is_zero() {
            return left;
        }
        let wait = self.unavailable.next(&*self.dialer.random);
        self.unavailable_until = now + wait;
        wait
    }

    /// Returns the error an `End` with `reason` stands for, and keeps the
    /// wait a busy server named for the next dial.
    fn ended(&mut self, reason: Reason) -> UploadError {
        let error = UploadError::from(reason);
        if let UploadError::Busy(wait) = error {
            self.dialer.busy = Some(wait);
        }
        error
    }
}

impl Dialer {
    const CONNECT: Duration = Duration::from_secs(30);
    /// How long the server may take to answer the first hello, and the first
    /// after a handshake that succeeds.
    ///
    /// A server never answers a hello that is stale, unknown or not for its
    /// key, so the collector gives up on it and tries again with a fresh one.
    const HANDSHAKE_FIRST: Duration = Duration::from_secs(2);
    /// Below the fronts' default `handshake_timeout_min`.
    const HANDSHAKE_MAX: Duration = Duration::from_secs(16);
    const BACKOFF_FIRST: Duration = Duration::from_secs(1);
    const BACKOFF_MAX: Duration = Duration::from_secs(60);
    /// How long after a connection was made something read from it starts
    /// the backoff over for the next wait.
    const STABLE: Duration = Duration::from_secs(60);

    /// Connects, at once and then after each failed attempt's backoff,
    /// unless the collector may not make or connect to its Unix socket.
    async fn dial(&mut self) -> Result<Connected, UploadError> {
        loop {
            match self.connect_any().await {
                Ok(connected) => {
                    info!(
                        line_ceiling = connected.limits.line.ceiling(),
                        max_in_flight = connected.limits.in_flight.get(),
                        "connected"
                    );
                    self.connected_at = self.clock.now();
                    self.last_read = self.connected_at;
                    return Ok(connected);
                }
                Err(error @ UploadError::NotPermitted { .. }) => return Err(error),
                Err(error) => warn!(%error, "cannot connect"),
            }
            compio::time::sleep(self.backoff.next(&*self.random)).await;
        }
    }

    /// Connects again after the connection ended, once [`Self::wait`] has
    /// passed.
    async fn redial(&mut self) -> Result<Connected, UploadError> {
        compio::time::sleep(self.wait()).await;
        self.dial().await
    }

    async fn connect_any(&mut self) -> Result<Connected, UploadError> {
        let addresses = match &self.reach {
            Reach::Tcp(addresses) => addresses.clone(),
            Reach::Unix(path) => {
                let stream = Self::open_unix(path)?;
                return self.handshake(Socket::Unix(stream)).await;
            }
        };
        let mut last = UploadError::Ended("no address to connect to".into());
        for address in addresses {
            match self.connect_to(address).await {
                Ok(connected) => return Ok(connected),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn connect_to(&mut self, address: SocketAddr) -> Result<Connected, UploadError> {
        let stream = timeout(Self::CONNECT, TcpStream::connect(address))
            .await
            .map_err(|_| UploadError::Ended(format!("connecting to {address} timed out")))??;
        self.handshake(Socket::Tcp(stream)).await
    }

    /// Connects to the Unix socket at `path` without waiting: a listener
    /// whose backlog is full fails it at once, to be tried again after the
    /// backoff.
    fn open_unix(path: &Path) -> Result<UnixStream, UploadError> {
        let stream = taipe_client::connect_unix_without_waiting(path).map_err(|source| {
            if source.kind() == io::ErrorKind::PermissionDenied {
                UploadError::NotPermitted {
                    path: path.to_owned(),
                    source,
                }
            } else {
                UploadError::Ended(format!("connecting to {}: {source}", path.display()))
            }
        })?;
        Ok(UnixStream::from_std(stream)?)
    }

    async fn handshake(&mut self, mut stream: Socket) -> Result<Connected, UploadError> {
        let (mut handshake, hello) = ClientHandshake::<ingest::Limits>::start(
            &self.credential.private_key,
            &self.credential.server_key,
            self.clock.wall(),
            Arc::clone(&self.random),
        )?;
        let shaken = async {
            let BufResult(written, _) = stream.write_all(hello).await;
            written?;
            loop {
                let BufResult(read, chunk) =
                    stream.read(Vec::with_capacity(Server::READ_CHUNK)).await;
                if read? == 0 {
                    return Err(UploadError::Ended(
                        "closed before the handshake ended".into(),
                    ));
                }
                handshake.push(&chunk);
                if let Some(finished) = handshake.finish()? {
                    return Ok(finished);
                }
            }
        };
        let Ok(shaken) = timeout(self.handshake_wait, shaken).await else {
            self.handshake_wait = Self::longer_handshake_wait(self.handshake_wait);
            return Err(UploadError::Ended(
                "the server did not answer the hello: is the credential's server key its key, \
                 and the identity known?"
                    .into(),
            ));
        };
        let Established {
            transport,
            limits: announced,
            keys,
            lifetime,
            start_nonce,
        } = shaken?;
        self.handshake_wait = Self::HANDSHAKE_FIRST;
        let last_start = lifetime.last_start(self.clock.now());
        let in_flight = usize::try_from(announced.max_in_flight).unwrap_or(usize::MAX);
        let limits = Limits::new(announced.line_ceiling, in_flight)
            .expect("a reply is read only with a ceiling of at least the floor and a cap");
        let live = Live {
            stream,
            transport,
            client: IngestClient::new(announced, keys),
            plain: Vec::new(),
            unread: None,
            send_failed: false,
        };
        Ok(Connected {
            live,
            limits,
            last_start,
            start_nonce,
        })
    }

    /// Starts the backoff over if something was read from the connection
    /// [`Self::STABLE`] or more after it was made, then returns how long to
    /// wait before dialing after it ended: the wait a busy server named if
    /// there is one, else the next backoff.
    fn wait(&mut self) -> Duration {
        if self.last_read.saturating_duration_since(self.connected_at) >= Self::STABLE {
            self.backoff.reset();
        }
        self.busy
            .take()
            .unwrap_or_else(|| self.backoff.next(&*self.random))
    }

    fn note_read(&mut self) {
        self.last_read = self.clock.now();
    }

    fn longer_handshake_wait(wait: Duration) -> Duration {
        (wait * 2).min(Self::HANDSHAKE_MAX)
    }

    fn named_wait(retry_after_ms: u32) -> Duration {
        Duration::from_millis(retry_after_ms.into()).clamp(Self::BACKOFF_FIRST, Self::BACKOFF_MAX)
    }
}

impl Live {
    async fn flush(&mut self) -> Result<(), UploadError> {
        self.plain.clear();
        self.client.drain_output(&mut self.plain);
        if self.plain.is_empty() {
            return Ok(());
        }
        let mut sealed = Vec::new();
        self.transport.seal(&self.plain, &mut sealed)?;
        let BufResult(written, _) = self.stream.write_all(sealed).await;
        written?;
        Ok(())
    }

    /// Returns what [`Self::spoken`] kept, else the next event the server
    /// sent, once the requests made are sent, noting each read on `dialer`
    /// for the reset of its backoff. If they cannot be sent, an event the
    /// server sent before the connection broke, such as an `End` read with
    /// the handshake's reply, comes back in place of that error, and from
    /// then on no read is noted.
    async fn next_event(&mut self, dialer: &mut Dialer) -> Result<Event, UploadError> {
        if let Some(event) = self.unread.take() {
            return event;
        }
        let flushed = self.flush().await;
        self.send_failed |= flushed.is_err();
        self.read_event(dialer)
            .await
            .or_else(|error| flushed.and(Err(error)))
    }

    /// Returns the next event in what was read, reading for it as needed.
    async fn read_event(&mut self, dialer: &mut Dialer) -> Result<Event, UploadError> {
        loop {
            if let Some(event) = self.decode()? {
                return Ok(event);
            }
            let inbound = self.transport.inbound(Server::READ_CHUNK);
            let BufResult(read, inbound) = self.stream.append(inbound).await;
            self.transport.received(inbound);
            let read = read?;
            if !self.send_failed {
                dialer.note_read();
            }
            if read == 0 {
                self.transport.end()?;
                self.client.eof()?;
                return Err(UploadError::Ended(
                    "the server closed the connection".into(),
                ));
            }
        }
    }

    /// Resolves once the server sent something: an event in what was
    /// already read, or an error, kept for [`Self::next_event`], or bytes or
    /// the close of the stream, left for it to read. Dropping it loses
    /// nothing the server sent, but once its peek has met an error, which
    /// may be a reset, dropping it loses that error.
    async fn spoken(&mut self) {
        self.unread = self.decode().transpose();
        if self.unread.is_none()
            && let Err(error) = self.stream.readable().await
        {
            self.unread = Some(Err(error.into()));
        }
    }

    /// Returns the next event in what was read, if one arrived whole.
    fn decode(&mut self) -> Result<Option<Event>, UploadError> {
        self.plain.clear();
        self.transport.open(&mut self.plain)?;
        self.client.push(&self.plain);
        Ok(self.client.next_event()?)
    }
}

impl Upload for Server {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn last_start(&self) -> Instant {
        self.last_start
    }

    fn start_nonce(&self) -> StartNonce {
        self.start_nonce
    }

    fn head(&mut self, stream: &[u8]) -> Result<(), UploadError> {
        self.live()?.0.client.head(stream)?;
        Ok(())
    }

    fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError> {
        self.live()?.0.client.append(stream, append)?;
        Ok(())
    }

    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
        Box::pin(async move {
            let event = self.next_event("answer").await?;
            self.answered(&event)
        })
    }

    fn spoken(&mut self) -> Waiting<'_, ()> {
        Box::pin(async move {
            match &mut self.live {
                Some(live) => live.spoken().await,
                None => std::future::pending().await,
            }
        })
    }

    fn take_end(&mut self) -> Waiting<'_, ()> {
        Box::pin(async move {
            let gone = self
                .next_event("end")
                .await
                .and_then(|event| self.answered(&event))
                .expect_err("a server answers nothing while nothing is in flight");
            self.live = None;
            self.gone = Some(gone);
        })
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        Box::pin(async move {
            self.live = None;
            let Connected {
                live,
                limits,
                last_start,
                start_nonce,
            } = self.dialer.redial().await?;
            self.live = Some(live);
            self.limits = limits;
            self.last_start = last_start;
            self.start_nonce = start_nonce;
            Ok(())
        })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        Box::pin(async move {
            let Some(mut live) = self.live.take() else {
                return self.gone.take().map_or(Ok(()), Err);
            };
            live.client.finish();
            loop {
                let event = timeout(self.answer_wait, live.next_event(&mut self.dialer))
                    .await
                    .map_err(|_| UploadError::Ended("no end in time".into()))??;
                match event {
                    Event::End(Reason::Done) => {
                        if !live.send_failed {
                            self.dialer.backoff.reset();
                        }
                        return Ok(());
                    }
                    Event::End(other) => return Err(self.ended(other)),
                    Event::Fenced { hello } => return Err(UploadError::Fenced { hello }),
                    Event::Head { .. } | Event::Append { .. } => {}
                }
            }
        })
    }
}

impl From<Reason> for UploadError {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::Busy { retry_after_ms } => Self::Busy(Dialer::named_wait(retry_after_ms)),
            other => Self::Ended(format!("the server ended the connection: {other}")),
        }
    }
}

impl From<SendError> for UploadError {
    fn from(error: SendError) -> Self {
        Self::Ended(format!("cannot send a request: {error}"))
    }
}

impl From<HandshakeError> for UploadError {
    fn from(error: HandshakeError) -> Self {
        Self::Ended(error.to_string())
    }
}

impl From<TransportError> for UploadError {
    fn from(error: TransportError) -> Self {
        Self::Ended(error.to_string())
    }
}

impl From<ingest::Error> for UploadError {
    fn from(error: ingest::Error) -> Self {
        Self::Ended(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use compio::net::TcpListener;
    use taipe_core::clock::SystemClock;
    use taipe_core::log::{Appended, Corrupt, Digest, Head, Line};
    use taipe_proto::ingest::v1::{
        self, IngestClientMessage, IngestServerMessage, ingest_client_message, ingest_request,
        ingest_response, ingest_server_message, line_header,
    };
    use taipe_wire::auth::Sent;
    use taipe_wire::auth::{Authenticated, ConnectionKeys, RequestKey, ResponseKey};
    use taipe_wire::ingest::{Budget, IngestServer, Reply, Request};
    use taipe_wire::message::{MessageReader, write_encoded, write_message};
    use taipe_wire::noise::{self, HelloReader, ServerKey, ServerKeys, StartNonce};
    use taipe_wire::{OsRandom, RandomError};

    use super::*;
    use crate::service::{Exit, RunError};
    use crate::testing::FixedRandom;
    use crate::{Changed, Changes, FileKind, Ingestion};

    const SERVER: [u8; 32] = [42; 32];
    /// The lifetime, in nanoseconds, every connection's reply announces.
    const LIFETIME: u64 = 3_600_000_000_000;
    const START_NONCE: StartNonce = StartNonce([5; StartNonce::LEN]);
    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 4,
    };

    fn server_key() -> ServerKey {
        ServerKey::new(SERVER.into())
    }

    fn dialer(address: SocketAddr) -> Dialer {
        Dialer {
            reach: Reach::Tcp(vec![address]),
            credential: Credential {
                private_key: [7; 32].into(),
                server_key: *server_key().public(),
            },
            backoff: Backoff::new(Dialer::BACKOFF_FIRST, Dialer::BACKOFF_MAX),
            handshake_wait: Dialer::HANDSHAKE_FIRST,
            connected_at: SystemClock.now(),
            last_read: SystemClock.now(),
            busy: None,
            random: Arc::new(OsRandom),
            clock: Box::new(SystemClock),
        }
    }

    /// A random source that draws the same bytes in every run: splitmix64
    /// from its state.
    struct Seeded(AtomicU64);

    impl Random for Seeded {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;
            for chunk in bytes.chunks_mut(8) {
                let mut z = self
                    .0
                    .fetch_add(GAMMA, Ordering::Relaxed)
                    .wrapping_add(GAMMA);
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^= z >> 31;
                chunk.copy_from_slice(&z.to_le_bytes()[..chunk.len()]);
            }
            Ok(())
        }
    }

    /// A clock that stands still, at a fixed instant and wall time.
    struct Still(Instant);

    impl Clock for Still {
        fn now(&self) -> Instant {
            self.0
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::constant(1_800_000_000, 0)
        }
    }

    struct Failing;

    impl Random for Failing {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomError> {
            Err(RandomError("no entropy".to_owned()))
        }
    }

    /// A clock that stays at the time it was last set to.
    #[derive(Clone)]
    struct At(Rc<Cell<Instant>>);

    impl At {
        fn new(at: Instant) -> Self {
            Self(Rc::new(Cell::new(at)))
        }

        fn set(&self, at: Instant) {
            self.0.set(at);
        }
    }

    impl Clock for At {
        fn now(&self) -> Instant {
            self.0.get()
        }

        fn wall(&self) -> jiff::Timestamp {
            SystemClock.wall()
        }
    }

    async fn listener() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (listener, address)
    }

    /// Takes one connection from `listener` and answers the collector's
    /// hello as a front and its key holder do, with a reply announcing
    /// `limits`.
    async fn hello(listener: &TcpListener, limits: &ingest::Limits) -> (TcpStream, noise::Answer) {
        hello_lasting(listener, limits, LIFETIME).await
    }

    /// Answers a hello as [`hello`] does, with a reply announcing a lifetime
    /// of `lifetime` nanoseconds.
    async fn hello_lasting(
        listener: &TcpListener,
        limits: &ingest::Limits,
        lifetime: u64,
    ) -> (TcpStream, noise::Answer) {
        hello_announcing(listener, limits, lifetime, START_NONCE).await
    }

    /// Reads what the collector sent of its hello next.
    async fn hello_sent(stream: &mut TcpStream) -> Vec<u8> {
        let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
        assert_ne!(read.unwrap(), 0, "the collector sent its hello");
        chunk
    }

    /// Answers a hello as [`hello_lasting`] does, with a reply carrying
    /// `start_nonce`.
    async fn hello_announcing(
        listener: &TcpListener,
        limits: &ingest::Limits,
        lifetime: u64,
        start_nonce: StartNonce,
    ) -> (TcpStream, noise::Answer) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let random: Arc<dyn Random + Send + Sync> = Arc::new(Seeded(AtomicU64::new(1 << 40)));
        let mut reader = HelloReader::default();
        while !reader.is_reached() {
            reader.push(&hello_sent(&mut stream).await);
        }
        let opened = ServerKeys::from(server_key())
            .open(reader.held(), &[0], &random)
            .expect("the collector's hello decrypts");
        reader.told(opened.len);
        while !reader.is_whole() {
            reader.push(&hello_sent(&mut stream).await);
        }
        let answered = opened
            .reply(
                limits,
                &ConnectionKeys {
                    request: RequestKey::new([3; RequestKey::LEN].into()),
                    response: response_key(),
                },
                lifetime,
                start_nonce,
                &*random,
            )
            .unwrap();
        (stream, answered.answer)
    }

    /// The response key every connection's reply announces.
    fn response_key() -> ResponseKey {
        ResponseKey::new([4; ResponseKey::LEN].into())
    }

    /// Writes `message`, which the server sends with a `Mac`, without it.
    fn without_mac(out: &mut Vec<u8>, message: &Authenticated) {
        write_encoded(out, message.message()).unwrap();
    }

    /// Writes the response that fails request `id` with `failure`.
    fn failed(out: &mut Vec<u8>, id: u64, failure: Failure) {
        let response = v1::IngestResponse {
            id,
            body: Some(ingest_response::Body::Failure(failure.into())),
        };
        let body = Some(ingest_server_message::Body::Response(response));
        write_message(out, &IngestServerMessage { body }).unwrap();
    }

    /// The server's end of one connection: a front and its ingest server.
    struct Front {
        stream: TcpStream,
        transport: Transport,
        /// What the next [`Front::send`] sends first: at the start, the reply.
        out: Vec<u8>,
        server: IngestServer,
    }

    impl Front {
        /// Takes one connection from `listener` and answers its hello with a
        /// reply announcing `limits`, which goes with what is sent first.
        async fn accept(listener: &TcpListener, limits: ingest::Limits) -> Self {
            let (stream, answered) = hello(listener, &limits).await;
            let (transport, out) = answered.into_parts(Rc::new(OsRandom));
            let server = IngestServer::new(
                limits,
                Budget::new(1 << 30, Duration::from_secs(1), Rc::new(OsRandom)),
            );
            Self {
                stream,
                transport,
                out,
                server,
            }
        }

        /// Sends what `step` writes, then the ingest server's own output, in
        /// one write.
        async fn send(&mut self, step: impl FnOnce(&mut IngestServer, &mut Vec<u8>)) {
            let mut plain = Vec::new();
            step(&mut self.server, &mut plain);
            self.server.drain_output(&mut plain);
            self.transport.seal(&plain, &mut self.out).unwrap();
            let BufResult(written, _) = self.stream.write_all(std::mem::take(&mut self.out)).await;
            written.unwrap();
        }

        /// Ends the connection as `ending` says.
        async fn end(mut self, ending: Ending) {
            match ending {
                Ending::End(reason) => self.send(|server, _| server.close(reason)).await,
                Ending::Close => {}
                Ending::Reset => self.stream.set_zero_linger().unwrap(),
            }
        }

        /// Reads what the collector sent next into the ingest server, and
        /// returns whether the collector is still there.
        async fn receive(&mut self) -> bool {
            let BufResult(read, chunk) = self.stream.read(Vec::with_capacity(1 << 16)).await;
            if read.unwrap() == 0 {
                return false;
            }
            self.transport.push(&chunk);
            let mut data = Vec::new();
            self.transport.open(&mut data).unwrap();
            self.server.push(&data);
            true
        }
    }

    /// Serves one connection from `listener` with a reply announcing
    /// `limits`, then as an ingest server that `step` drives before each
    /// read, until the collector leaves. What `step` writes to its second
    /// argument is sent before the server's own output.
    async fn serve(
        listener: TcpListener,
        limits: ingest::Limits,
        mut step: impl FnMut(&mut IngestServer, &mut Vec<u8>),
    ) {
        let mut front = Front::accept(&listener, limits).await;
        loop {
            front.send(&mut step).await;
            if !front.receive().await {
                return;
            }
        }
    }

    /// Connects to the server at `address` as [`Server::connect`] does,
    /// failing the test if it does not connect in time, and gives the server
    /// as long to answer.
    async fn connect(address: SocketAddr) -> Server {
        connect_by(address, Box::new(SystemClock)).await
    }

    /// Connects as [`connect`] does, telling the time by `clock`.
    async fn connect_by(address: SocketAddr, clock: Box<dyn Clock>) -> Server {
        let wait = Duration::from_secs(10);
        let connecting = Server::connect(
            Reach::Tcp(vec![address]),
            dialer(address).credential,
            Arc::new(OsRandom),
            clock,
        );
        let mut server = timeout(wait, connecting)
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        server.answer_wait = wait;
        server
    }

    #[compio::test]
    async fn a_dial_after_a_failed_connection_connects_again() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            drop(first);
            serve(listener, LIMITS, |_, _| {}).await;
        });
        let mut dialer = dialer(address);
        let short = Duration::from_millis(100);
        dialer.backoff = Backoff::new(short, short);
        let Connected { limits, .. } = timeout(Duration::from_secs(10), dialer.dial())
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        assert_eq!(limits, Limits::new(LIMITS.line_ceiling, 4).unwrap());
        serving.await.unwrap();
    }

    /// Answers the hellos of `nonces.len()` connections from `listener`,
    /// each with a reply carrying the next of `nonces`, and returns the
    /// connections, open.
    async fn reply_announcing(listener: TcpListener, nonces: &[StartNonce]) -> Vec<TcpStream> {
        let mut open = Vec::new();
        for &start_nonce in nonces {
            let (mut stream, answered) =
                hello_announcing(&listener, &LIMITS, LIFETIME, start_nonce).await;
            let (_, reply) = answered.into_parts(Rc::new(Seeded(AtomicU64::new(2 << 40))));
            let BufResult(written, _) = stream.write_all(reply).await;
            written.unwrap();
            open.push(stream);
        }
        open
    }

    #[compio::test]
    async fn each_connection_takes_the_start_nonce_its_reply_carries() {
        let (listener, address) = listener().await;
        let nonces = [START_NONCE, StartNonce([6; StartNonce::LEN])];
        let serving =
            compio::runtime::spawn(async move { reply_announcing(listener, &nonces).await });
        let mut dialer = dialer(address);
        dialer.random = Arc::new(Seeded(AtomicU64::new(0)));
        dialer.clock = Box::new(Still(Instant::from_nanos(0)));
        for start_nonce in nonces {
            let Connected {
                start_nonce: taken, ..
            } = timeout(Duration::from_secs(10), dialer.dial())
                .await
                .expect("the collector connects")
                .expect("the dial is not refused");
            assert_eq!(taken, start_nonce);
        }
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_reconnect_takes_the_start_nonce_its_new_reply_carries() {
        let (listener, address) = listener().await;
        let nonces = [START_NONCE, StartNonce([6; StartNonce::LEN])];
        let serving =
            compio::runtime::spawn(async move { reply_announcing(listener, &nonces).await });
        let connecting = Server::connect(
            Reach::Tcp(vec![address]),
            dialer(address).credential,
            Arc::new(Seeded(AtomicU64::new(0))),
            Box::new(Still(Instant::from_nanos(0))),
        );
        let mut server = timeout(Duration::from_secs(10), connecting)
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        assert_eq!(server.start_nonce(), nonces[0]);
        server.dialer.backoff = Backoff::new(Duration::ZERO, Duration::ZERO);
        timeout(Duration::from_secs(10), server.reconnect())
            .await
            .expect("the collector connects again")
            .expect("the dial is not refused");
        assert_eq!(server.start_nonce(), nonces[1]);
        serving.await.unwrap();
    }

    /// Dials for `period` a server that closes every connection before
    /// answering its hello, with `dial` given a dialer whose every backoff
    /// wait is `wait`, drawn under a ceiling four times as long, and returns
    /// the dialer and how long after the start the server took each
    /// connection.
    async fn dial_closing(
        wait: Duration,
        period: Duration,
        dial: impl AsyncFnOnce(&mut Dialer),
    ) -> (Dialer, Vec<Duration>) {
        let (listener, address) = listener().await;
        let mut dialer = dialer(address);
        draw_each(&mut dialer, wait);
        let accepted = Box::pin(closing_for(&listener, period, dial(&mut dialer))).await;
        (dialer, accepted)
    }

    /// Has `dialer` draw every backoff wait as `wait`, under a ceiling four
    /// times as long.
    fn draw_each(dialer: &mut Dialer, wait: Duration) {
        dialer.backoff = Backoff::new(wait * 4, wait * 4);
        dialer.random = FixedRandom::of(wait);
    }

    /// Runs `dialing` for `period` against a server on `listener` that
    /// closes every connection before answering its hello, and returns how
    /// long after the start the server took each connection.
    async fn closing_for(
        listener: &TcpListener,
        period: Duration,
        dialing: impl Future,
    ) -> Vec<Duration> {
        let accepted = RefCell::new(Vec::new());
        let started = SystemClock.now();
        let closing = async {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                drop(stream);
                accepted.borrow_mut().push(SystemClock.now() - started);
            }
        };
        let both = futures_util::future::join(dialing, closing);
        assert!(timeout(period, both).await.is_err());
        accepted.into_inner()
    }

    #[compio::test]
    async fn the_first_dial_is_at_once_and_each_after_a_failure_waits_the_drawn_backoff() {
        let wait = Duration::from_millis(300);
        let (_, accepted) = dial_closing(wait, Duration::from_secs(1), async |dialer| {
            dialer.dial().await.unwrap();
        })
        .await;
        assert!(accepted.len() >= 2, "{accepted:?}");
        assert!(accepted[0] < wait, "{accepted:?}");
        for pair in accepted.windows(2) {
            assert!(pair[0] + wait <= pair[1], "{accepted:?}");
        }
    }

    #[compio::test]
    async fn a_redial_waits_the_named_wait_once_instead_of_the_backoff() {
        let named = Duration::from_millis(100);
        let (dialer, accepted) = dial_closing(
            Dialer::BACKOFF_MAX,
            Duration::from_secs(1),
            async |dialer| {
                dialer.busy = Some(named);
                dialer.redial().await.unwrap();
            },
        )
        .await;
        assert_eq!(accepted.len(), 1);
        assert!(accepted[0] >= named, "{accepted:?}");
        assert_eq!(dialer.busy, None);
    }

    #[test]
    fn a_named_wait_draws_nothing_from_the_backoff() {
        let mut dialer = dialer(SocketAddr::from(([127, 0, 0, 1], 0)));
        dialer.random = FixedRandom::of(Dialer::BACKOFF_FIRST * 2);
        dialer.busy = Some(Dialer::BACKOFF_MAX);
        assert_eq!(dialer.wait(), Dialer::BACKOFF_MAX);
        assert_eq!(dialer.wait(), Duration::from_nanos(999_999_999));
        assert_eq!(dialer.wait(), Dialer::BACKOFF_FIRST * 2);
    }

    /// Returns the waits a dialer takes before its next dial and after that
    /// dial fails, when something was last read from its connection `lived`
    /// after it was made, the server named the wait `busy`, if any, and the
    /// dialer backed off twice before that connection. Without randomness
    /// each drawn wait is the whole ceiling.
    fn waits_after_living(lived: Duration, busy: Option<Duration>) -> [Duration; 2] {
        let mut dialer = dialer(SocketAddr::from(([127, 0, 0, 1], 0)));
        backed_off_twice(&mut dialer);
        dialer.last_read = dialer.connected_at + lived;
        dialer.busy = busy;
        [next_wait(&mut dialer), dialer.backoff.next(&*dialer.random)]
    }

    /// Draws two waits from `dialer`'s backoff, which leaves its ceiling at
    /// [`CEILING_AFTER_TWO_DRAWS`].
    fn backed_off_twice(dialer: &mut Dialer) {
        dialer.backoff.next(&Failing);
        dialer.backoff.next(&Failing);
    }

    /// The ceiling of a backoff that drew twice since it started over.
    const CEILING_AFTER_TWO_DRAWS: Duration = Duration::from_secs(4);

    /// Returns the wait before `dialer`'s next dial, drawn without
    /// randomness: a backoff's whole ceiling.
    fn next_wait(dialer: &mut Dialer) -> Duration {
        dialer.random = Arc::new(Failing);
        dialer.wait()
    }

    #[test]
    fn a_connection_that_ends_before_it_is_stable_leaves_the_backoff_where_it_was() {
        assert_eq!(
            waits_after_living(
                Dialer::STABLE.checked_sub(Duration::from_nanos(1)).unwrap(),
                None
            ),
            [CEILING_AFTER_TWO_DRAWS, CEILING_AFTER_TWO_DRAWS * 2]
        );
    }

    #[test]
    fn a_connection_that_lives_until_it_is_stable_starts_the_backoff_over() {
        let first = Dialer::BACKOFF_FIRST;
        assert_eq!(waits_after_living(Dialer::STABLE, None), [first, first * 2]);
    }

    #[test]
    fn a_stable_connection_that_ends_busy_starts_the_backoff_over_behind_the_named_wait() {
        let named = Duration::from_secs(30);
        assert_eq!(
            waits_after_living(Dialer::STABLE, Some(named)),
            [named, Dialer::BACKOFF_FIRST]
        );
    }

    #[compio::test]
    async fn a_connection_lives_from_the_dial_that_made_it() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_, _| {}));
        let mut dialer = dialer(address);
        dialer.backoff.next(&*dialer.random);
        dialer.clock = Box::new(At::new(dialer.connected_at + Dialer::STABLE));
        dialer.last_read = dialer.connected_at + Dialer::STABLE * 2;
        let Connected { live, .. } = timeout(Duration::from_secs(10), dialer.dial())
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        dialer.random = Arc::new(Failing);
        assert_eq!(dialer.wait(), Dialer::BACKOFF_FIRST * 2);
        drop(live);
        serving.await.unwrap();
    }

    #[test]
    fn a_wait_is_drawn_from_the_dialers_random() {
        let mut dialer = dialer(SocketAddr::from(([127, 0, 0, 1], 0)));
        for drawn in [Duration::ZERO, Duration::from_millis(400)] {
            dialer.random = FixedRandom::of(drawn);
            assert_eq!(dialer.wait(), drawn);
        }
    }

    #[test]
    fn a_named_wait_within_the_backoffs_bounds_is_kept_and_one_outside_is_held_to_them() {
        for (retry_after_ms, held) in [
            (0, 1_000),
            (999, 1_000),
            (1_000, 1_000),
            (5_000, 5_000),
            (60_000, 60_000),
            (60_001, 60_000),
            (u32::MAX, 60_000),
        ] {
            assert_eq!(
                Dialer::named_wait(retry_after_ms),
                Duration::from_millis(held),
                "{retry_after_ms} ms"
            );
        }
    }

    #[compio::test]
    async fn a_busy_failure_naming_no_wait_or_a_huge_one_is_held_to_the_backoffs_bounds() {
        let (listener, address) = listener().await;
        let mut named = [0, u32::MAX].into_iter();
        let serving = compio::runtime::spawn(serve(listener, LIMITS, move |server, out| {
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                let Request::Head { sent, .. } = request else {
                    panic!("the collector sent only heads");
                };
                let retry_after_ms = named.next().expect("the collector sent two heads");
                failed(out, sent.id, Failure::Busy { retry_after_ms });
            }
        }));
        let mut server = connect(address).await;
        server.head(b"/none").unwrap();
        server.head(b"/huge").unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Dialer::BACKOFF_FIRST
            }
        );
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Dialer::BACKOFF_MAX
            }
        );
        drop(server);
        serving.await.unwrap();
    }

    /// Returns what a collector takes from a server that ends its connection
    /// as busy for `retry_after_ms`: the error, and the wait before its next
    /// dial.
    async fn ended_busy(retry_after_ms: u32) -> (UploadError, Duration) {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, move |server, _| {
            server.close(Reason::Busy { retry_after_ms });
        }));
        let mut server = connect(address).await;
        server.head(b"/head").unwrap();
        let error = server.answer().await.err().unwrap();
        let wait = server.dialer.wait();
        drop(server);
        serving.await.unwrap();
        (error, wait)
    }

    #[compio::test]
    async fn a_busy_end_naming_no_wait_waits_exactly_the_least_backoff() {
        let (error, wait) = ended_busy(0).await;
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_FIRST),
            "{error}"
        );
        assert_eq!(wait, Dialer::BACKOFF_FIRST);
    }

    #[compio::test]
    async fn a_busy_end_naming_a_huge_wait_waits_exactly_the_largest_backoff() {
        let (error, wait) = ended_busy(u32::MAX).await;
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_MAX),
            "{error}"
        );
        assert_eq!(wait, Dialer::BACKOFF_MAX);
    }

    #[compio::test]
    async fn an_expired_end_leaves_the_next_dial_its_ordinary_backoff() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            server.close(Reason::Expired);
        }));
        let mut server = connect(address).await;
        server.head(b"/head").unwrap();
        let error = server.answer().await.err().unwrap();
        assert!(matches!(error, UploadError::Ended(_)), "{error}");
        assert_eq!(server.dialer.busy, None);
        server.dialer.random = FixedRandom::of(Dialer::BACKOFF_FIRST);
        assert_eq!(server.dialer.wait(), Dialer::BACKOFF_FIRST);
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_reconnect_after_an_expired_end_waits_the_drawn_backoff() {
        let (listener, address) = listener().await;
        let expiring = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            assert!(front.receive().await, "the collector sent a head");
            front.send(|server, _| server.close(Reason::Expired)).await;
            front
        };
        let asking = async {
            let mut server = connect(address).await;
            server.head(b"/head").unwrap();
            let error = server.answer().await.err().unwrap();
            assert!(matches!(error, UploadError::Ended(_)), "{error}");
            server
        };
        let (mut server, front) = Box::pin(futures_util::future::join(asking, expiring)).await;
        let wait = Duration::from_millis(300);
        draw_each(&mut server.dialer, wait);
        let accepted = closing_for(&listener, Duration::from_secs(1), server.reconnect()).await;
        assert!(
            accepted
                .first()
                .is_some_and(|&first| wait <= first && first < wait * 4),
            "{accepted:?}"
        );
        drop(front);
    }

    #[compio::test]
    async fn the_last_start_is_the_margin_before_the_end_of_the_lifetime_its_reply_carried() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_, _| {}));
        let before = SystemClock.now();
        let server = connect(address).await;
        let after = SystemClock.now();
        let lasting = Duration::from_nanos(LIFETIME)
            .checked_sub(noise::Lifetime::MARGIN)
            .unwrap();
        let last_start = server.last_start();
        assert!(
            before + lasting <= last_start && last_start <= after + lasting,
            "{:?}",
            last_start - before
        );
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_reconnection_takes_the_last_start_its_new_reply_carries() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let mut kept = Vec::new();
            for lifetime in [LIFETIME, LIFETIME / 2] {
                let (mut stream, answered) = hello_lasting(&listener, &LIMITS, lifetime).await;
                let BufResult(written, _) = stream.write_all(answered.reply).await;
                written.unwrap();
                kept.push(stream);
            }
            kept
        });
        let mut server = connect(address).await;
        let first = server.last_start();
        server.dialer.backoff = Backoff::new(Duration::ZERO, Duration::ZERO);
        let before = SystemClock.now();
        server.reconnect().await.unwrap();
        let after = SystemClock.now();
        let lasting = Duration::from_nanos(LIFETIME / 2)
            .checked_sub(noise::Lifetime::MARGIN)
            .unwrap();
        let last_start = server.last_start();
        assert!(
            before + lasting <= last_start && last_start <= after + lasting,
            "{:?}",
            last_start.checked_duration_since(before)
        );
        assert!(last_start < first);
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_busy_end_while_finishing_keeps_the_held_wait_for_the_next_dial() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            server.close(Reason::Busy {
                retry_after_ms: u32::MAX,
            });
        }));
        let mut server = connect(address).await;
        let error = server.finish().await.err().unwrap();
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_MAX),
            "{error}"
        );
        assert_eq!(server.dialer.wait(), Dialer::BACKOFF_MAX);
        drop(server);
        serving.await.unwrap();
    }

    /// Returns how the collector's finish ended, and the waits before its
    /// next dial and after that dial fails, when its ceiling was
    /// [`CEILING_AFTER_TWO_DRAWS`] and a front ended its connection as
    /// `ending` says once the collector sent `DONE`. The connection is far
    /// younger than [`Dialer::STABLE`].
    async fn waits_after_finishing(ending: Ending) -> (Result<(), UploadError>, [Duration; 2]) {
        let (listener, address) = listener().await;
        let front = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            assert!(front.receive().await, "the collector sent something");
            front.end(ending).await;
        };
        let finishing = async {
            let mut server = connect(address).await;
            backed_off_twice(&mut server.dialer);
            let finished = server.finish().await;
            (server, finished)
        };
        let ((mut server, finished), ()) =
            Box::pin(futures_util::future::join(finishing, front)).await;
        let waits = [
            next_wait(&mut server.dialer),
            server.dialer.backoff.next(&Failing),
        ];
        (finished, waits)
    }

    #[compio::test]
    async fn an_end_with_done_after_the_collectors_done_starts_the_backoff_over_before_it_is_stable()
     {
        let (finished, waits) = Box::pin(waits_after_finishing(Ending::End(Reason::Done))).await;
        finished.unwrap();
        let first = Dialer::BACKOFF_FIRST;
        assert_eq!(waits, [first, first * 2]);
    }

    #[compio::test]
    async fn an_end_with_expired_after_the_collectors_done_leaves_the_backoff_where_it_was() {
        let (finished, waits) = Box::pin(waits_after_finishing(Ending::End(Reason::Expired))).await;
        let error = finished.unwrap_err();
        assert!(matches!(error, UploadError::Ended(_)), "{error}");
        assert_eq!(
            waits,
            [CEILING_AFTER_TWO_DRAWS, CEILING_AFTER_TWO_DRAWS * 2]
        );
    }

    #[compio::test]
    async fn an_end_with_busy_after_the_collectors_done_waits_the_named_wait_then_the_backoff() {
        let (finished, waits) = Box::pin(waits_after_finishing(Ending::End(Reason::Busy {
            retry_after_ms: u32::MAX,
        })))
        .await;
        let error = finished.unwrap_err();
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_MAX),
            "{error}"
        );
        assert_eq!(waits, [Dialer::BACKOFF_MAX, CEILING_AFTER_TWO_DRAWS]);
    }

    #[compio::test]
    async fn a_close_after_the_collectors_done_leaves_the_backoff_where_it_was() {
        let (finished, waits) = Box::pin(waits_after_finishing(Ending::Close)).await;
        let error = finished.unwrap_err();
        assert!(matches!(error, UploadError::Ended(_)), "{error}");
        assert_eq!(
            waits,
            [CEILING_AFTER_TWO_DRAWS, CEILING_AFTER_TWO_DRAWS * 2]
        );
    }

    #[compio::test]
    async fn a_reset_after_the_collectors_done_leaves_the_backoff_where_it_was() {
        let (finished, waits) = Box::pin(waits_after_finishing(Ending::Reset)).await;
        let error = finished.unwrap_err();
        assert!(matches!(error, UploadError::Io(_)), "{error}");
        assert_eq!(
            waits,
            [CEILING_AFTER_TWO_DRAWS, CEILING_AFTER_TWO_DRAWS * 2]
        );
    }

    #[compio::test]
    async fn an_end_with_done_read_after_a_failed_send_leaves_the_backoff_where_it_was() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            server.close(Reason::Done);
        }));
        let mut server = connect(address).await;
        backed_off_twice(&mut server.dialer);
        let live = server.live.as_mut().unwrap();
        compio::io::AsyncWrite::shutdown(&mut live.stream)
            .await
            .unwrap();
        server.finish().await.unwrap();
        assert_eq!(next_wait(&mut server.dialer), CEILING_AFTER_TWO_DRAWS);
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_busy_end_read_with_the_reply_is_taken_though_no_request_can_be_sent() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            server.close(Reason::Busy {
                retry_after_ms: u32::MAX,
            });
        }));
        let mut server = connect(address).await;
        let live = server.live.as_mut().unwrap();
        compio::io::AsyncWrite::shutdown(&mut live.stream)
            .await
            .unwrap();
        server.head(b"/head").unwrap();
        let error = server.answer().await.err().unwrap();
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_MAX),
            "{error}"
        );
        assert_eq!(server.dialer.wait(), Dialer::BACKOFF_MAX);
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_request_made_before_a_busy_failure_is_taken_is_sent_before_it() {
        let (listener, address) = listener().await;
        let refusing = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            let mut sent = Vec::new();
            while sent.len() < 2 {
                assert!(front.receive().await, "the collector sent two heads");
                while let Some(request) = front.server.next_request(SystemClock.now()).unwrap() {
                    let Request::Head { sent: head, .. } = request else {
                        panic!("the collector sent only heads");
                    };
                    sent.push(head);
                }
            }
            front
                .send(|_, out| {
                    let head = ingest::Answer::Head(None).authenticate(
                        &response_key(),
                        sent[0].id,
                        &sent[0].hash,
                    );
                    write_encoded(out, head.message()).unwrap();
                    let mac = v1::Mac {
                        tag: bytes::Bytes::copy_from_slice(head.tag()),
                    };
                    let body = Some(ingest_server_message::Body::Mac(mac));
                    write_message(out, &IngestServerMessage { body }).unwrap();
                    failed(
                        out,
                        sent[1].id,
                        Failure::Busy {
                            retry_after_ms: 1_000,
                        },
                    );
                })
                .await;
            front
        };
        let asking = async {
            let mut server = connect(address).await;
            server.head(b"/a").unwrap();
            server.head(b"/b").unwrap();
            assert_eq!(server.answer().await.unwrap(), Answer::Head(None));
            server
        };
        let (mut server, front) = Box::pin(futures_util::future::join(asking, refusing)).await;
        server.head(b"/c").unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Dialer::BACKOFF_FIRST
            }
        );
        let mut unsent = Vec::new();
        let live = server.live.as_mut().unwrap();
        live.client.drain_output(&mut unsent);
        assert_eq!(unsent, Vec::<u8>::new());
        drop(front);
    }

    #[compio::test]
    async fn a_server_that_closes_without_an_end_leaves_the_answer_lost() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let (mut stream, answered) = hello(&listener, &LIMITS).await;
            let BufResult(written, _) = stream.write_all(answered.reply).await;
            written.unwrap();
        });
        let mut server = connect(address).await;
        serving.await.unwrap();
        let error = server.answer().await.err().unwrap();
        assert!(
            error.to_string().contains("without an end message"),
            "{error}"
        );
    }

    #[compio::test]
    async fn a_server_that_goes_silent_leaves_the_answer_lost() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_, _| {}));
        let mut server = connect(address).await;
        server.answer_wait = Duration::from_millis(100);
        server.head(b"/head").unwrap();
        let error = server.answer().await.err().unwrap();
        assert!(error.to_string().contains("no answer in time"), "{error}");
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn answers_reach_the_collector_as_the_server_gave_them() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                match request {
                    Request::Head { reply, .. } => server.unavailable(reply),
                    Request::Append {
                        path, sent, reply, ..
                    } if path == "/corrupt" => {
                        let answer = ingest::Answer::Corrupt(corrupt());
                        server.answer(
                            reply,
                            answer.authenticate(&response_key(), sent.id, &sent.hash),
                        );
                    }
                    Request::Append { sent, reply, .. } => {
                        let denied = ingest::Answer::Denied;
                        server.deny(
                            reply,
                            denied.authenticate(&response_key(), sent.id, &sent.hash),
                        );
                    }
                }
            }
        }));
        let mut server = connect(address).await;
        server.dialer.random = Arc::new(Failing);
        let append = Append::continuing(
            Head::empty(0),
            "claude-code-cli".into(),
            vec![Line::Whole("{}\n".into())],
        );
        server.head(b"/head").unwrap();
        server.append(b"/corrupt", &append).unwrap();
        server.append(b"/denied", &append).unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Server::UNAVAILABLE_FIRST
            }
        );
        assert_eq!(server.answer().await.unwrap(), Answer::Corrupt);
        assert!(matches!(server.answer().await, Err(UploadError::Denied)));
        drop(server);
        serving.await.unwrap();
    }

    /// Returns the lines of the append `sent`, as its client sent them.
    fn lines_of(sent: &Sent) -> Vec<Line> {
        let mut reader = MessageReader::new();
        reader.push(&sent.bytes);
        let Some(IngestClientMessage {
            body:
                Some(ingest_client_message::Body::Request(v1::IngestRequest {
                    body: Some(ingest_request::Body::Append(append)),
                    ..
                })),
        }) = reader.next_message().unwrap()
        else {
            panic!("an append's request comes first");
        };
        let mut data = Vec::new();
        while let Some(IngestClientMessage {
            body: Some(ingest_client_message::Body::Data(more)),
        }) = reader.next_message().unwrap()
        {
            data.extend_from_slice(&more.data);
        }
        let mut data = bytes::Bytes::from(data);
        append
            .lines
            .iter()
            .map(|header| {
                let Some(line_header::Kind::Whole(len)) = header.kind else {
                    panic!("the lines are whole");
                };
                Line::Whole(data.split_to(usize::try_from(len).unwrap()))
            })
            .collect()
    }

    #[compio::test]
    async fn short_lines_past_what_one_request_carries_reach_the_front_whole_and_in_order() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        let fit = IngestClient::MAX_LINE_HEADERS / 4;
        let written: Vec<String> = (0..2 * fit + 10).map(|n| format!("{}\n", n % 10)).collect();
        std::fs::write(&path, written.concat()).unwrap();
        let root = crate::testing::OneAtATime::new(dir.path());
        let mut changes = Changes::default();
        changes.push(vec![Changed {
            stream: "claude/s.jsonl".into(),
            harness: "claude-code-cli".into(),
            kind: FileKind::Lines,
            at: root.at("s.jsonl"),
            id: root.stat("s.jsonl"),
        }]);
        let limits = ingest::Limits {
            line_ceiling: 16 << 20,
            max_in_flight: 4,
        };
        let received = Rc::new(RefCell::new(Vec::new()));
        let appends = Rc::new(Cell::new(0));
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn({
            let (received, appends) = (Rc::clone(&received), Rc::clone(&appends));
            let mut head = Head::empty(0);
            serve(listener, limits, move |server, _| {
                while let Some(request) = server.next_request(Instant::from_nanos(0)).unwrap() {
                    let (sent, reply, answer) = match request {
                        Request::Head { sent, reply, .. } => {
                            (sent, reply, ingest::Answer::Head(None))
                        }
                        Request::Append { sent, reply, .. } => {
                            let lines = lines_of(&sent);
                            head = head.extended(&lines);
                            received.borrow_mut().extend(lines);
                            appends.set(appends.get() + 1);
                            let committed = ingest::Answer::Appended(Appended::Committed(head));
                            (sent, reply, committed)
                        }
                    };
                    server.answer(
                        reply,
                        answer.authenticate(&response_key(), sent.id, &sent.hash),
                    );
                }
            })
        });
        let clock = Still(Instant::from_nanos(0));
        let connecting = Server::connect(
            Reach::Tcp(vec![address]),
            dialer(address).credential,
            Arc::new(Seeded(AtomicU64::new(0))),
            Box::new(Still(Instant::from_nanos(0))),
        );
        let mut server = timeout(Duration::from_secs(10), connecting)
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        let all = Rc::clone(&received);
        let stop: Waiting<'static, ()> = Box::pin(std::future::poll_fn(move |_| {
            if all.borrow().len() >= written.len() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }));
        let ran = timeout(
            Duration::from_secs(10),
            Ingestion::new(&mut server, &clock, &OsRandom).run(Box::new(changes), stop),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
        drop(server);
        serving.await.unwrap();
        let expected: Vec<Line> = std::fs::read_to_string(&path)
            .unwrap()
            .split_inclusive('\n')
            .map(|line| Line::Whole(line.to_owned().into()))
            .collect();
        assert_eq!(*received.borrow(), expected);
        assert_eq!(appends.get(), 3);
    }

    /// Returns the limits a collector takes from a server whose reply
    /// announces `limits`, or why it does not connect.
    async fn dial_announcing(limits: ingest::Limits) -> Result<Limits, UploadError> {
        dial_announcing_given(limits, Dialer::HANDSHAKE_FIRST)
            .await
            .0
    }

    /// Dials as [`dial_announcing`] does, giving the server `handshake_wait`
    /// to answer the hello, and returns as well the wait left for the next.
    async fn dial_announcing_given(
        limits: ingest::Limits,
        handshake_wait: Duration,
    ) -> (Result<Limits, UploadError>, Duration) {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let (mut stream, answered) = hello(&listener, &limits).await;
            let BufResult(written, _) = stream.write_all(answered.reply).await;
            written.unwrap();
            loop {
                let BufResult(read, _) = stream.read(Vec::with_capacity(1 << 16)).await;
                if read.unwrap() == 0 {
                    return;
                }
            }
        });
        let mut dialer = dialer(address);
        dialer.handshake_wait = handshake_wait;
        let connected = dialer
            .connect_to(address)
            .await
            .map(|connected| connected.limits);
        serving.await.unwrap();
        (connected, dialer.handshake_wait)
    }

    #[compio::test]
    async fn a_connection_takes_the_limits_its_reply_announces() {
        let limits = dial_announcing(LIMITS).await.unwrap();
        assert_eq!(limits, Limits::new(LIMITS.line_ceiling, 4).unwrap());
    }

    #[compio::test]
    async fn a_reply_announcing_a_ceiling_below_the_floor_fails_the_connection() {
        let below = ingest::Limits {
            line_ceiling: ingest::MIN_LINE_CEILING - 1,
            ..LIMITS
        };
        let error = dial_announcing(below).await.err().unwrap();
        assert!(error.to_string().contains("malformed"), "{error}");
        let floor = ingest::Limits {
            line_ceiling: ingest::MIN_LINE_CEILING,
            ..LIMITS
        };
        assert_eq!(
            dial_announcing(floor).await.unwrap(),
            Limits::new(ingest::MIN_LINE_CEILING, 4).unwrap()
        );
    }

    #[compio::test]
    async fn a_reply_announcing_a_zero_cap_fails_the_connection_and_keeps_the_handshake_wait() {
        let zero = ingest::Limits {
            max_in_flight: 0,
            ..LIMITS
        };
        let longer = Dialer::HANDSHAKE_FIRST * 2;
        let (connected, handshake_wait) = dial_announcing_given(zero, longer).await;
        let error = connected.err().unwrap();
        assert!(error.to_string().contains("malformed"), "{error}");
        assert_eq!(handshake_wait, longer);
    }

    #[compio::test]
    async fn an_unanswered_hello_fails_the_connection_and_doubles_the_handshake_wait() {
        let (listener, address) = listener().await;
        let silent = compio::runtime::spawn(async move {
            [
                hello(&listener, &LIMITS).await,
                hello(&listener, &LIMITS).await,
            ]
        });
        let mut dialer = dialer(address);
        let first = Duration::from_millis(100);
        dialer.handshake_wait = first;
        for wait in [first, first * 2] {
            let started = SystemClock.now();
            let error = dialer.connect_to(address).await.err().unwrap();
            let took = SystemClock.now() - started;
            assert!(wait <= took && took < Dialer::HANDSHAKE_FIRST, "{took:?}");
            assert!(
                error.to_string().contains("did not answer the hello"),
                "{error}"
            );
            assert_eq!(dialer.handshake_wait, wait * 2);
        }
        drop(silent.await.unwrap());
    }

    #[compio::test]
    async fn consecutive_unanswered_hellos_double_the_handshake_wait_between_dials() {
        let (listener, address) = listener().await;
        let mut dialer = dialer(address);
        let first = Duration::from_millis(100);
        let backoff = Duration::from_millis(10);
        dialer.handshake_wait = first;
        draw_each(&mut dialer, backoff);
        let started = SystemClock.now();
        let handshakes = Rc::new(RefCell::new(Vec::new()));
        dialer.clock = Box::new(Stamping(Rc::clone(&handshakes)));
        let held = RefCell::new(Vec::new());
        let silent = async {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                held.borrow_mut().push(stream);
            }
        };
        let both = futures_util::future::join(dialer.dial(), silent);
        assert!(timeout(Duration::from_secs(1), both).await.is_err());
        let handshakes: Vec<Duration> =
            handshakes.borrow().iter().map(|&at| at - started).collect();
        assert!(handshakes.len() >= 3, "{handshakes:?}");
        for (doublings, pair) in (0..).zip(handshakes.windows(2)) {
            assert!(
                pair[0] + first * 2u32.pow(doublings) + backoff <= pair[1],
                "{handshakes:?}"
            );
        }
        let timeouts = u32::try_from(handshakes.len()).unwrap() - 1;
        assert!(
            dialer.handshake_wait >= first * 2u32.pow(timeouts),
            "{handshakes:?}"
        );
    }

    /// The system's clock, noting the instant of each reading of the time
    /// of day, which a dial makes as it starts its handshake.
    struct Stamping(Rc<RefCell<Vec<Instant>>>);

    impl Clock for Stamping {
        fn now(&self) -> Instant {
            SystemClock.now()
        }

        fn wall(&self) -> jiff::Timestamp {
            self.0.borrow_mut().push(SystemClock.now());
            SystemClock.wall()
        }
    }

    #[test]
    fn the_handshake_wait_doubles_up_to_its_maximum() {
        let mut wait = Dialer::HANDSHAKE_FIRST;
        let waits = [(); 4].map(|()| {
            wait = Dialer::longer_handshake_wait(wait);
            wait
        });
        assert_eq!(waits.map(|wait| wait.as_secs()), [4, 8, 16, 16]);
    }

    #[compio::test]
    async fn a_handshake_that_succeeds_sets_the_handshake_wait_back_to_the_first() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let (mut stream, answered) = hello(&listener, &LIMITS).await;
            let BufResult(written, _) = stream.write_all(answered.reply).await;
            written.unwrap();
            stream
        });
        let mut dialer = dialer(address);
        dialer.handshake_wait = Dialer::HANDSHAKE_MAX;
        dialer.connect_to(address).await.unwrap();
        assert_eq!(dialer.handshake_wait, Dialer::HANDSHAKE_FIRST);
        drop(serving.await.unwrap());
    }

    fn corrupt() -> Corrupt {
        let digest = Digest::of(b"");
        Corrupt {
            claimed: digest,
            computed: digest,
        }
    }

    /// Returns what a collector takes as the answer to one head from a
    /// server on which `answer` answers it, writing what is sent before the
    /// server's own output.
    async fn answered(
        answer: impl Fn(&mut IngestServer, Sent, Reply, &mut Vec<u8>) + 'static,
    ) -> Result<Answer, UploadError> {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, move |server, out| {
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                let Request::Head { sent, reply, .. } = request else {
                    panic!("the collector sent only a head");
                };
                answer(server, sent, reply, out);
            }
        }));
        let mut server = connect(address).await;
        server.head(b"/head").unwrap();
        let answered = server.answer().await;
        drop(server);
        serving.await.unwrap();
        answered
    }

    /// Asserts that `answered` lost the connection, for the collector to
    /// connect again, rather than end it for good.
    fn assert_lost(answered: Result<Answer, UploadError>) {
        let error = answered.unwrap_err();
        assert!(
            matches!(error, UploadError::Ended(_)) && !error.is_final(),
            "{error}"
        );
    }

    #[compio::test]
    async fn a_denial_sent_without_a_mac_loses_the_connection_rather_than_ending_the_collector() {
        assert_lost(
            answered(|server, sent, reply, out| {
                let denied =
                    ingest::Answer::Denied.authenticate(&response_key(), sent.id, &sent.hash);
                without_mac(out, &denied);
                server.abandon(reply);
            })
            .await,
        );
    }

    #[compio::test]
    async fn a_fence_sent_without_a_mac_loses_the_connection_rather_than_ending_the_collector() {
        assert_lost(
            answered(|server, _, reply, out| {
                without_mac(out, &ingest::fenced(&response_key(), 1));
                server.abandon(reply);
            })
            .await,
        );
    }

    #[compio::test]
    async fn a_corrupt_answer_sent_without_a_mac_loses_the_connection_and_leaves_no_stream() {
        assert_lost(
            answered(|server, sent, reply, out| {
                let corrupt = ingest::Answer::Corrupt(corrupt());
                without_mac(
                    out,
                    &corrupt.authenticate(&response_key(), sent.id, &sent.hash),
                );
                server.abandon(reply);
            })
            .await,
        );
    }

    #[compio::test]
    async fn a_denial_under_another_connections_response_key_loses_the_connection() {
        assert_lost(
            answered(|server, sent, reply, _| {
                let other = ResponseKey::new([5; ResponseKey::LEN].into());
                server.deny(
                    reply,
                    ingest::Answer::Denied.authenticate(&other, sent.id, &sent.hash),
                );
            })
            .await,
        );
    }

    #[compio::test]
    async fn an_unsupported_request_loses_the_connection_rather_than_ending_the_collector() {
        let answered = answered(|_, sent, reply, out| {
            drop(reply);
            failed(out, sent.id, Failure::Unsupported);
        })
        .await;
        let error = answered.unwrap_err();
        assert!(error.to_string().contains("does not support"), "{error}");
        assert!(!error.is_final());
    }

    #[compio::test]
    async fn a_denial_with_its_mac_ends_the_collector_as_denied() {
        let error = answered(|server, sent, reply, _| {
            let denied = ingest::Answer::Denied.authenticate(&response_key(), sent.id, &sent.hash);
            server.deny(reply, denied);
        })
        .await
        .unwrap_err();
        assert!(matches!(error, UploadError::Denied), "{error}");
        assert_eq!(RunError::Upload(error).exit(), Exit::Denied);
    }

    const FENCING_HELLO_NS: u64 = 1_700_000_000_123_456_789;

    /// Serves one connection from `listener` that the server fences at once,
    /// with an `End` its worker MAC'd.
    async fn fencing(listener: TcpListener) {
        serve(listener, LIMITS, |server, _| {
            server.fence();
            server.fenced(Some(ingest::fenced(&response_key(), FENCING_HELLO_NS)));
        })
        .await;
    }

    /// Asserts that `error` ends the collector as fenced by the hello sent at
    /// [`FENCING_HELLO_NS`], and says when that hello was sent.
    fn assert_fenced(error: UploadError) {
        let hello = jiff::Timestamp::from_nanosecond(FENCING_HELLO_NS.into()).unwrap();
        assert!(
            matches!(error, UploadError::Fenced { hello: at } if at == hello),
            "{error}"
        );
        assert!(error.to_string().contains(&hello.to_string()), "{error}");
        assert_eq!(RunError::Upload(error).exit(), Exit::Fenced);
    }

    #[compio::test]
    async fn a_fence_with_its_mac_ends_the_collector_naming_the_fencing_hello() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(fencing(listener));
        let mut server = connect(address).await;
        server.head(b"/head").unwrap();
        assert_fenced(server.answer().await.unwrap_err());
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_fence_with_its_mac_while_finishing_ends_the_collector_as_fenced() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(fencing(listener));
        let mut server = connect(address).await;
        assert_fenced(server.finish().await.unwrap_err());
        drop(server);
        serving.await.unwrap();
    }

    /// Runs ingestion of what `changes` holds over `server` for `period`.
    async fn run_for(server: &mut Server, changes: Changes, period: Duration) {
        Ingestion::new(server, &SystemClock, &OsRandom)
            .run(Box::new(changes), Box::pin(compio::time::sleep(period)))
            .await
            .unwrap();
    }

    /// How a front ends a connection.
    enum Ending {
        /// With an `End` with the reason, then the close of the stream.
        End(Reason),
        /// With the close of the stream alone.
        Close,
        /// With a reset.
        Reset,
    }

    /// Returns the wait before the next dial of an idle collector whose
    /// ceiling was [`CEILING_AFTER_TWO_DRAWS`], after a front ended its
    /// connection as `ending` says, `ended` after the handshake, and the
    /// collector next looked at it [`Dialer::STABLE`] later.
    async fn ended_while_idle(ending: Ending, ended: Duration) -> Duration {
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let front = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            compio::time::sleep(Duration::from_millis(50)).await;
            clock.set(connected + ended);
            front.end(ending).await;
            compio::time::sleep(Duration::from_millis(100)).await;
            clock.set(connected + ended + Dialer::STABLE);
        };
        let collector = async {
            let mut server = connect_by(address, Box::new(clock.clone())).await;
            backed_off_twice(&mut server.dialer);
            run_for(&mut server, Changes::default(), Duration::from_millis(300)).await;
            server
        };
        let (mut server, ()) = Box::pin(futures_util::future::join(collector, front)).await;
        next_wait(&mut server.dialer)
    }

    #[compio::test]
    async fn an_idle_connection_ended_before_it_is_stable_leaves_the_backoff_where_it_was() {
        assert_eq!(
            Box::pin(ended_while_idle(
                Ending::End(Reason::Shutdown),
                Duration::from_secs(10)
            ))
            .await,
            CEILING_AFTER_TWO_DRAWS
        );
    }

    #[compio::test]
    async fn an_idle_connection_ended_once_it_is_stable_starts_the_backoff_over() {
        assert_eq!(
            Box::pin(ended_while_idle(
                Ending::End(Reason::Shutdown),
                Dialer::STABLE
            ))
            .await,
            Dialer::BACKOFF_FIRST
        );
    }

    #[compio::test]
    async fn an_idle_connection_closed_once_it_is_stable_starts_the_backoff_over() {
        assert_eq!(
            Box::pin(ended_while_idle(Ending::Close, Dialer::STABLE)).await,
            Dialer::BACKOFF_FIRST
        );
    }

    #[compio::test]
    async fn a_connection_reset_before_a_request_is_sent_leaves_the_backoff_where_it_was() {
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let resetting = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            clock.set(connected + Duration::from_secs(65));
            front.stream.set_zero_linger().unwrap();
        };
        let connecting = connect_by(address, Box::new(clock.clone()));
        let (mut server, ()) = Box::pin(futures_util::future::join(connecting, resetting)).await;
        backed_off_twice(&mut server.dialer);
        compio::time::sleep(Duration::from_millis(50)).await;
        server.head(b"/head").unwrap();
        assert!(server.answer().await.is_err());
        assert_eq!(next_wait(&mut server.dialer), CEILING_AFTER_TWO_DRAWS);
    }

    #[compio::test]
    async fn a_read_after_an_answer_that_outran_a_failed_send_is_not_noted() {
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let answering = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            let mut replies = Vec::new();
            while replies.len() < 2 {
                assert!(front.receive().await, "the collector sent two heads");
                while let Some(request) = front.server.next_request(SystemClock.now()).unwrap() {
                    let Request::Head { reply, .. } = request else {
                        panic!("the collector sent only heads");
                    };
                    replies.push(reply);
                }
            }
            front
                .send(|server, _| {
                    for reply in replies {
                        server.unavailable(reply);
                    }
                })
                .await;
            front
        };
        let asking = async {
            let mut server = connect_by(address, Box::new(clock.clone())).await;
            backed_off_twice(&mut server.dialer);
            server.head(b"/a").unwrap();
            server.head(b"/b").unwrap();
            server.answer().await.unwrap();
            server
        };
        let (mut server, front) = Box::pin(futures_util::future::join(asking, answering)).await;
        front.stream.set_zero_linger().unwrap();
        drop(front);
        compio::time::sleep(Duration::from_millis(50)).await;
        clock.set(connected + Duration::from_secs(65));
        server.head(b"/c").unwrap();
        server.answer().await.unwrap();
        assert!(server.answer().await.is_err());
        assert_eq!(next_wait(&mut server.dialer), CEILING_AFTER_TWO_DRAWS);
    }

    #[compio::test]
    async fn a_connection_reset_under_a_request_once_it_is_stable_leaves_the_backoff_where_it_was()
    {
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let resetting = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            assert!(front.receive().await, "the collector sent a head");
            clock.set(connected + Duration::from_secs(65));
            front.stream.set_zero_linger().unwrap();
        };
        let asking = async {
            let mut server = connect_by(address, Box::new(clock.clone())).await;
            backed_off_twice(&mut server.dialer);
            server.head(b"/head").unwrap();
            let error = server.answer().await.unwrap_err();
            assert!(matches!(error, UploadError::Io(_)), "{error}");
            server
        };
        let (mut server, ()) = Box::pin(futures_util::future::join(asking, resetting)).await;
        assert_eq!(next_wait(&mut server.dialer), CEILING_AFTER_TWO_DRAWS);
    }

    #[compio::test]
    async fn an_idle_connection_reset_once_it_is_stable_leaves_the_backoff_where_it_was() {
        assert_eq!(
            Box::pin(ended_while_idle(Ending::Reset, Duration::from_secs(65))).await,
            CEILING_AFTER_TWO_DRAWS
        );
    }

    #[compio::test]
    async fn an_end_read_with_the_last_answer_dates_the_connection_however_late_its_close() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        std::fs::write(&path, "a\n").unwrap();
        let root = crate::testing::OneAtATime::new(dir.path());
        let mut changes = Changes::default();
        changes.push(vec![Changed {
            stream: "claude/s.jsonl".into(),
            harness: "claude-code-cli".into(),
            kind: FileKind::Lines,
            at: root.at("s.jsonl"),
            id: root.stat("s.jsonl"),
        }]);
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let front = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            let request = loop {
                assert!(front.receive().await, "the collector sent a head");
                if let Some(request) = front.server.next_request(SystemClock.now()).unwrap() {
                    break request;
                }
            };
            let Request::Head { reply, .. } = request else {
                panic!("the collector sent a head first");
            };
            clock.set(connected + Duration::from_secs(20));
            front
                .send(|server, _| {
                    server.unavailable(reply);
                    server.close(Reason::Shutdown);
                })
                .await;
            compio::time::sleep(Duration::from_millis(100)).await;
            clock.set(connected + Duration::from_secs(65));
            drop(front);
        };
        let collector = async {
            let mut server = connect_by(address, Box::new(clock.clone())).await;
            server.dialer.random = Arc::new(Failing);
            backed_off_twice(&mut server.dialer);
            run_for(&mut server, changes, Duration::from_millis(300)).await;
            server
        };
        let (mut server, ()) = Box::pin(futures_util::future::join(collector, front)).await;
        assert_eq!(next_wait(&mut server.dialer), CEILING_AFTER_TWO_DRAWS);
    }

    /// Waits for [`Upload::spoken`] on `server`, failing the test if the
    /// server's end does not show in time.
    async fn spoken(server: &mut Server) {
        timeout(Duration::from_secs(10), server.spoken())
            .await
            .expect("the server's end shows");
    }

    /// Returns what a collector whose ceiling was
    /// [`CEILING_AFTER_TWO_DRAWS`] takes from a front that ends its
    /// connection as busy for 2 s right after the handshake, in the reply's
    /// write if `with_reply`: the error its next request fails with, and its
    /// waits before the next dial, taken 65 s after it connected, and after
    /// that dial fails.
    async fn busy_at_admission(with_reply: bool) -> (UploadError, [Duration; 2]) {
        let (listener, address) = listener().await;
        let clock = At::new(SystemClock.now());
        let connected = clock.now();
        let front = async {
            let mut front = Front::accept(&listener, LIMITS).await;
            if !with_reply {
                front.send(|_, _| {}).await;
                compio::time::sleep(Duration::from_millis(50)).await;
            }
            front
                .send(|server, _| {
                    server.close(Reason::Busy {
                        retry_after_ms: 2_000,
                    });
                })
                .await;
            front
        };
        let connecting = connect_by(address, Box::new(clock.clone()));
        let (mut server, front) = futures_util::future::join(connecting, front).await;
        backed_off_twice(&mut server.dialer);
        spoken(&mut server).await;
        server.take_end().await;
        let error = server.head(b"/head").unwrap_err();
        clock.set(connected + Duration::from_secs(65));
        let waits = [
            next_wait(&mut server.dialer),
            server.dialer.backoff.next(&Failing),
        ];
        drop(front);
        (error, waits)
    }

    /// Asserts what [`busy_at_admission`] returns: the named wait, then the
    /// ceiling as it stood.
    async fn assert_busy_at_admission(with_reply: bool) {
        let (error, waits) = Box::pin(busy_at_admission(with_reply)).await;
        let named = Duration::from_secs(2);
        assert!(
            matches!(error, UploadError::Busy(wait) if wait == named),
            "{error}"
        );
        assert_eq!(waits, [named, CEILING_AFTER_TWO_DRAWS]);
    }

    #[compio::test]
    async fn a_busy_end_with_the_reply_leaves_the_backoff_where_it_was_however_late_the_redial() {
        assert_busy_at_admission(true).await;
    }

    #[compio::test]
    async fn a_busy_end_after_the_reply_leaves_the_backoff_where_it_was_however_late_the_redial() {
        assert_busy_at_admission(false).await;
    }

    #[compio::test]
    async fn an_end_that_does_not_arrive_whole_while_idle_is_lost_as_no_end_in_time() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
            let BufResult(written, _) = front.stream.write_all(vec![0]).await;
            written.unwrap();
            while front.receive().await {}
        });
        let mut server = connect(address).await;
        server.answer_wait = Duration::from_millis(100);
        spoken(&mut server).await;
        server.take_end().await;
        let append = Append::continuing(Head::empty(0), "claude-code-cli".into(), Vec::new());
        let error = server.append(b"/append", &append).unwrap_err();
        assert!(error.to_string().contains("no end in time"), "{error}");
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_fence_taken_while_idle_ends_the_collector_when_it_finishes() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(fencing(listener));
        let mut server = connect(address).await;
        spoken(&mut server).await;
        server.take_end().await;
        assert_fenced(server.finish().await.unwrap_err());
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn an_end_spoken_decoded_is_taken_by_the_next_finish() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            server.close(Reason::Busy {
                retry_after_ms: u32::MAX,
            });
        }));
        let mut server = connect(address).await;
        spoken(&mut server).await;
        let error = server.finish().await.unwrap_err();
        assert!(
            matches!(error, UploadError::Busy(named) if named == Dialer::BACKOFF_MAX),
            "{error}"
        );
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_spoken_dropped_before_the_server_speaks_loses_no_answer() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, _| {
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                let Request::Head { reply, .. } = request else {
                    panic!("the collector sent only a head");
                };
                server.unavailable(reply);
            }
        }));
        let mut server = connect(address).await;
        server.dialer.random = Arc::new(Failing);
        let watched = timeout(Duration::from_millis(50), server.spoken()).await;
        assert!(watched.is_err());
        server.head(b"/head").unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Server::UNAVAILABLE_FIRST
            }
        );
        drop(server);
        serving.await.unwrap();
    }

    /// Returns the wait the collector holds sending for after an
    /// `UNAVAILABLE` answer at `at`, set on `clock`.
    fn unavailable_at(server: &mut Server, clock: &At, at: Instant) -> Duration {
        clock.set(at);
        let event = Event::Head {
            id: 1,
            answer: Err(Failure::Unavailable),
        };
        let Ok(Answer::Busy { retry_after }) = server.answered(&event) else {
            panic!("an unavailable answer holds sending");
        };
        retry_after
    }

    /// Connects to a server that answers nothing, telling the time by a
    /// clock that stands still and drawing every wait as its backoff's whole
    /// ceiling, and runs `check` on the collector and its clock.
    async fn unavailable_with(check: impl FnOnce(&mut Server, &At)) {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_, _| {}));
        let clock = At::new(SystemClock.now());
        let mut server = connect_by(address, Box::new(clock.clone())).await;
        server.dialer.random = Arc::new(Failing);
        check(&mut server, &clock);
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn an_unavailable_wait_is_drawn_from_the_collectors_random() {
        unavailable_with(|server, clock| {
            server.dialer.random = FixedRandom::of(Duration::from_millis(300));
            let start = clock.now();
            assert_eq!(
                unavailable_at(server, clock, start),
                Duration::from_millis(300)
            );
        })
        .await;
    }

    #[compio::test]
    async fn each_unavailable_wait_drawn_doubles_the_ceiling_up_to_a_minute() {
        unavailable_with(|server, clock| {
            let mut at = clock.now();
            let mut waits = Vec::new();
            for _ in 0..8 {
                let wait = unavailable_at(server, clock, at);
                waits.push(wait.as_secs());
                at += wait;
            }
            assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);
        })
        .await;
    }

    #[compio::test]
    async fn an_unavailable_answer_during_the_wait_draws_none() {
        unavailable_with(|server, clock| {
            let start = clock.now();
            assert_eq!(unavailable_at(server, clock, start), Duration::from_secs(1));
            let during = start + Duration::from_millis(400);
            assert_eq!(
                unavailable_at(server, clock, during),
                Duration::from_millis(600)
            );
            let passed = start + Duration::from_secs(1);
            assert_eq!(
                unavailable_at(server, clock, passed),
                Duration::from_secs(2)
            );
        })
        .await;
    }

    #[compio::test]
    async fn any_other_answer_starts_the_unavailable_backoff_over() {
        let others = [
            Event::Head {
                id: 2,
                answer: Ok(None),
            },
            Event::Head {
                id: 2,
                answer: Err(Failure::Busy { retry_after_ms: 0 }),
            },
            Event::Append {
                id: 2,
                answer: Err(AppendFailure::Corrupt(corrupt())),
            },
            Event::Head {
                id: 2,
                answer: Err(Failure::Unspecified),
            },
        ];
        for other in others {
            unavailable_with(|server, clock| {
                let start = clock.now();
                assert_eq!(unavailable_at(server, clock, start), Duration::from_secs(1));
                let passed = start + Duration::from_secs(1);
                assert_eq!(
                    unavailable_at(server, clock, passed),
                    Duration::from_secs(2)
                );
                let _ = server.answered(&other);
                let later = passed + Duration::from_secs(2);
                assert_eq!(
                    unavailable_at(server, clock, later),
                    Duration::from_secs(1),
                    "{other:?}"
                );
            })
            .await;
        }
    }

    #[compio::test]
    async fn an_end_or_a_fence_leaves_the_unavailable_backoff_where_it_was() {
        let ends = [
            Event::End(Reason::Shutdown),
            Event::Fenced {
                hello: jiff::Timestamp::UNIX_EPOCH,
            },
        ];
        for end in ends {
            unavailable_with(|server, clock| {
                let start = clock.now();
                assert_eq!(unavailable_at(server, clock, start), Duration::from_secs(1));
                assert!(server.answered(&end).is_err());
                let passed = start + Duration::from_secs(1);
                assert_eq!(
                    unavailable_at(server, clock, passed),
                    Duration::from_secs(2),
                    "{end:?}"
                );
            })
            .await;
        }
    }

    #[compio::test]
    async fn a_reconnect_leaves_the_unavailable_backoff_where_it_was() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(async move {
            let mut first = Front::accept(&listener, LIMITS).await;
            first.send(|_, _| {}).await;
            while first.receive().await {}
            serve(listener, LIMITS, |_, _| {}).await;
        });
        let clock = At::new(SystemClock.now());
        let mut server = connect_by(address, Box::new(clock.clone())).await;
        server.dialer.random = Arc::new(Failing);
        let short = Duration::from_millis(10);
        server.dialer.backoff = Backoff::new(short, short);
        let start = clock.now();
        assert_eq!(
            unavailable_at(&mut server, &clock, start),
            Duration::from_secs(1)
        );
        server.dialer.random = Arc::new(OsRandom);
        timeout(Duration::from_secs(10), server.reconnect())
            .await
            .expect("the collector connects again")
            .expect("the dial is not refused");
        server.dialer.random = Arc::new(Failing);
        let passed = start + Duration::from_secs(1);
        assert_eq!(
            unavailable_at(&mut server, &clock, passed),
            Duration::from_secs(2)
        );
        drop(server);
        serving.await.unwrap();
    }

    /// Returns a dialer of the Unix socket at `path`, drawing from a
    /// seeded source and telling the time by a clock that stands still.
    fn unix_dialer(path: &Path) -> Dialer {
        let mut dialer = dialer(SocketAddr::from(([127, 0, 0, 1], 0)));
        dialer.reach = Reach::Unix(path.to_owned());
        dialer.random = Arc::new(Seeded(AtomicU64::new(0)));
        dialer.clock = Box::new(Still(Instant::from_nanos(0)));
        dialer
    }

    #[compio::test]
    async fn a_collector_is_answered_through_a_unix_socket_forwarded_to_the_listener() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server, out| {
            while let Some(request) = server.next_request(SystemClock.now()).unwrap() {
                let Request::Head { sent, .. } = request else {
                    panic!("the collector sent only a head");
                };
                failed(out, sent.id, Failure::Busy { retry_after_ms: 0 });
            }
        }));
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ingest.sock");
        taipe_client::testing::forward(&path, address);
        let connecting = Server::connect(
            Reach::Unix(path),
            dialer(address).credential,
            Arc::new(Seeded(AtomicU64::new(0))),
            Box::new(Still(Instant::from_nanos(0))),
        );
        let mut server = timeout(Duration::from_secs(10), connecting)
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        assert_eq!(
            server.limits(),
            Limits::new(LIMITS.line_ceiling, 4).unwrap()
        );
        server.head(b"/head").unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Dialer::BACKOFF_FIRST
            }
        );
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn a_connect_to_the_unix_socket_refused_with_eacces_ends_the_dial() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ingest.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let mut dialer = unix_dialer(&path);
        let dialed = futures_util::FutureExt::now_or_never(dialer.dial());
        if rustix::process::geteuid().is_root() {
            return;
        }
        let Some(Err(error)) = dialed else {
            panic!("the dial ends at once");
        };
        let UploadError::NotPermitted { path: refused, .. } = &error else {
            panic!("{error}");
        };
        assert_eq!(refused, &path);
        assert_eq!(RunError::Upload(error).exit(), Exit::Failed);
    }

    #[compio::test]
    async fn a_reconnect_to_the_unix_socket_refused_with_eacces_ends_the_collector() {
        use std::os::unix::fs::PermissionsExt;

        if rustix::process::geteuid().is_root() {
            return;
        }
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_, _| {}));
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ingest.sock");
        taipe_client::testing::forward(&path, address);
        let connecting = Server::connect(
            Reach::Unix(path.clone()),
            dialer(address).credential,
            Arc::new(Seeded(AtomicU64::new(0))),
            Box::new(Still(Instant::from_nanos(0))),
        );
        let mut server = timeout(Duration::from_secs(10), connecting)
            .await
            .expect("the collector connects")
            .expect("the dial is not refused");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        server.dialer.busy = Some(Duration::ZERO);
        let reconnected = timeout(Duration::from_secs(10), server.reconnect())
            .await
            .expect("the reconnect ends");
        serving.await.unwrap();
        let Err(error) = reconnected else {
            panic!("the reconnect is refused");
        };
        let UploadError::NotPermitted { path: refused, .. } = &error else {
            panic!("{error}");
        };
        assert_eq!(refused, &path);
        assert_eq!(RunError::Upload(error).exit(), Exit::Failed);
    }

    #[compio::test]
    async fn a_unix_socket_missing_or_with_a_full_backlog_is_tried_again() {
        use rustix::net::{AddressFamily, SocketAddrUnix, SocketType, bind, listen, socket};

        let dir = tempfile::TempDir::new().unwrap();
        let missing = dir.path().join("missing.sock");
        let full = dir.path().join("full.sock");
        let listener = socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
        bind(&listener, &SocketAddrUnix::new(&full).unwrap()).unwrap();
        listen(&listener, 0).unwrap();
        let _queued = taipe_client::connect_unix_without_waiting(&full).unwrap();
        for (path, says) in [(missing, "No such file"), (full, "temporarily unavailable")] {
            let error = Dialer::open_unix(&path).err().unwrap();
            assert!(
                matches!(&error, UploadError::Ended(message) if message.contains(says)),
                "{error}"
            );
            let mut dialer = unix_dialer(&path);
            assert!(
                futures_util::FutureExt::now_or_never(dialer.dial()).is_none(),
                "the dial backs off rather than end"
            );
        }
    }

    /// Returns the two ends of a connection over TCP and over a Unix socket,
    /// each as the collector's [`Socket`] and its peer's blocking stream.
    async fn socket_pairs() -> Vec<(Socket, Box<dyn ReadWrite>)> {
        let (listener, address) = listener().await;
        let peer = std::net::TcpStream::connect(address).unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        let (unix, unix_peer) = std::os::unix::net::UnixStream::pair().unwrap();
        vec![
            (Socket::Tcp(tcp), Box::new(peer)),
            (
                Socket::Unix(UnixStream::from_std(unix).unwrap()),
                Box::new(unix_peer),
            ),
        ]
    }

    trait ReadWrite: std::io::Read + std::io::Write {}

    impl<T: std::io::Read + std::io::Write> ReadWrite for T {}

    #[compio::test]
    async fn a_socket_over_tcp_or_unix_reads_writes_and_says_when_it_can_be_read() {
        for (mut socket, mut peer) in socket_pairs().await {
            assert!(
                futures_util::FutureExt::now_or_never(socket.readable()).is_none(),
                "nothing to read yet"
            );
            peer.write_all(b"in").unwrap();
            socket.readable().await.unwrap();
            let BufResult(read, bytes) = socket.read(Vec::with_capacity(2)).await;
            assert_eq!(read.unwrap(), 2);
            assert_eq!(bytes, b"in");
            let BufResult(written, _) = socket.write_all(b"out".to_vec()).await;
            written.unwrap();
            socket.flush().await.unwrap();
            socket.shutdown().await.unwrap();
            let mut out = Vec::new();
            peer.read_to_end(&mut out).unwrap();
            assert_eq!(out, b"out");
        }
    }

    #[test]
    fn upload_error_formats_end_reasons_without_debug_variant_names() {
        for (reason, expected) in [
            (
                Reason::Shutdown,
                "the server ended the connection: shutting down",
            ),
            (
                Reason::Expired,
                "the server ended the connection: the connection lifetime ended",
            ),
            (
                Reason::Protocol,
                "the server ended the connection: the protocol was broken",
            ),
            (Reason::Done, "the server ended the connection: done"),
            (
                Reason::Unspecified,
                "the server ended the connection: for a reason this build does not know",
            ),
        ] {
            let error = UploadError::from(reason);
            assert!(
                matches!(&error, UploadError::Ended(text) if text == expected),
                "{reason:?}: {error}"
            );
        }
        assert!(matches!(
            UploadError::from(Reason::Busy {
                retry_after_ms: 2500
            }),
            UploadError::Busy(wait) if wait == Duration::from_millis(2500)
        ));
    }

    #[compio::test]
    async fn connected_reports_flat_limits() {
        use std::fmt::Write as _;
        use std::sync::Mutex;
        use tracing::field::{Field, Visit};
        use tracing::{Event, Metadata, span};

        #[derive(Clone, Default)]
        struct Capture(Arc<Mutex<Vec<String>>>);

        #[derive(Default)]
        struct Line(String);

        impl Visit for Line {
            fn record_u64(&mut self, field: &Field, value: u64) {
                let _ = write!(self.0, " {}={value}", field.name());
            }

            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                let _ = write!(self.0, " {}={value:?}", field.name());
            }
        }

        impl tracing::Subscriber for Capture {
            fn enabled(&self, _: &Metadata<'_>) -> bool {
                true
            }

            fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
                span::Id::from_u64(1)
            }

            fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

            fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

            fn event(&self, event: &Event<'_>) {
                let mut line = Line::default();
                event.record(&mut line);
                self.0.lock().unwrap().push(line.0);
            }

            fn enter(&self, _: &span::Id) {}

            fn exit(&self, _: &span::Id) {}
        }

        let (listener, address) = listener().await;
        let server = compio::runtime::spawn(async move {
            let mut front = Front::accept(&listener, LIMITS).await;
            front.send(|_, _| {}).await;
        });
        let capture = Capture::default();
        let _guard = tracing::dispatcher::set_default(&tracing::Dispatch::new(capture.clone()));
        let _connected = dialer(address).dial().await.unwrap();
        let lines = capture.0.lock().unwrap().clone();
        let connected = lines
            .iter()
            .find(|line| line.contains("message=connected"))
            .unwrap_or_else(|| panic!("no connected report: {lines:?}"));
        assert!(
            connected.contains(&format!("line_ceiling={}", LIMITS.line_ceiling)),
            "{connected}"
        );
        assert!(
            connected.contains(&format!("max_in_flight={}", LIMITS.max_in_flight)),
            "{connected}"
        );
        assert!(!connected.contains("limits="), "{connected}");
        assert!(!connected.contains("Limits"), "{connected}");
        server.await.unwrap();
    }
}
