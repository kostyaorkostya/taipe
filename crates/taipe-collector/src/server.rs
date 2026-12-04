use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::Instant;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use compio::time::timeout;
use taipe_client::Credential;
use taipe_core::clock::Clock;
use taipe_core::log::Append;
use taipe_wire::Random;
use taipe_wire::ingest::{self, AppendFailure, Event, Failure, IngestClient, Reason, SendError};
use taipe_wire::noise::{ClientHandshake, HandshakeError, Transport, TransportError};
use tracing::{info, warn};

use crate::{Answer, Limits, Upload, UploadError, Waiting};

pub struct Server {
    dialer: Dialer,
    live: Option<Live>,
    limits: Limits,
    last_start: Instant,
    /// How long the server may take with the next answer, or with its `End`
    /// once the collector finished.
    answer_wait: Duration,
}

struct Dialer {
    addresses: Vec<SocketAddr>,
    credential: Credential,
    backoff: Duration,
    /// The wait a busy server named, slept instead of the backoff before the
    /// next dial.
    busy: Option<Duration>,
    random: Arc<dyn Random + Send + Sync>,
    clock: Box<dyn Clock>,
}

struct Live {
    stream: TcpStream,
    transport: Transport,
    client: IngestClient,
    plain: Vec<u8>,
}

impl Server {
    const READ_CHUNK: usize = 64 << 10;
    const ANSWER: Duration = Duration::from_secs(120);
    const UNAVAILABLE: Duration = Duration::from_secs(5);

    pub async fn connect(
        addresses: Vec<SocketAddr>,
        credential: Credential,
        random: Arc<dyn Random + Send + Sync>,
        clock: Box<dyn Clock>,
    ) -> Self {
        let mut dialer = Dialer {
            addresses,
            credential,
            backoff: Duration::ZERO,
            busy: None,
            random,
            clock,
        };
        let (live, limits, last_start) = dialer.dial().await;
        Self {
            dialer,
            live: Some(live),
            limits,
            last_start,
            answer_wait: Self::ANSWER,
        }
    }

    fn live(&mut self) -> Result<&mut Live, UploadError> {
        self.live
            .as_mut()
            .ok_or_else(|| UploadError::Ended("not connected".into()))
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
    /// How long the server may take to answer the hello: one it will not
    /// answer, stale, unknown or not for its key, it never does, so the
    /// collector tries again with a fresh one.
    const HANDSHAKE: Duration = Duration::from_secs(2);
    const BACKOFF_FIRST: Duration = Duration::from_secs(1);
    const BACKOFF_MAX: Duration = Duration::from_secs(60);

    /// Connects, waiting between attempts, and returns the connection with
    /// its limits and the time past which it starts no request on it.
    async fn dial(&mut self) -> (Live, Limits, Instant) {
        loop {
            let wait = self.wait();
            if !wait.is_zero() {
                compio::time::sleep(wait).await;
            }
            match self.connect_any().await {
                Ok((live, limits, last_start)) => {
                    info!(?limits, "connected");
                    self.backoff = Self::BACKOFF_FIRST;
                    return (live, limits, last_start);
                }
                Err(error) => {
                    warn!(%error, "cannot connect");
                    self.backoff = (self.backoff * 2).clamp(Self::BACKOFF_FIRST, Self::BACKOFF_MAX);
                }
            }
        }
    }

    async fn connect_any(&self) -> Result<(Live, Limits, Instant), UploadError> {
        let mut last = UploadError::Ended("no address to connect to".into());
        for &address in &self.addresses {
            match self.connect_to(address).await {
                Ok(connected) => return Ok(connected),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn connect_to(
        &self,
        address: SocketAddr,
    ) -> Result<(Live, Limits, Instant), UploadError> {
        let mut stream = timeout(Self::CONNECT, TcpStream::connect(address))
            .await
            .map_err(|_| UploadError::Ended(format!("connecting to {address} timed out")))??;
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
        let (transport, announced, keys, lifetime) =
            timeout(Self::HANDSHAKE, shaken).await.map_err(|_| {
                UploadError::Ended(
                    "the server did not answer the hello: is the credential's server key its key, \
                 and the identity known?"
                        .into(),
                )
            })??;
        let last_start = lifetime.last_start(self.clock.now());
        let in_flight = usize::try_from(announced.max_in_flight).unwrap_or(usize::MAX);
        let limits = Limits::new(announced.line_ceiling, in_flight)
            .expect("a reply is read only with a ceiling of at least the floor and a cap");
        let live = Live {
            stream,
            transport,
            client: IngestClient::new(announced, keys),
            plain: Vec::new(),
        };
        Ok((live, limits, last_start))
    }

    /// Returns how long to wait before the next attempt, taking the wait a
    /// busy server named if there is one.
    fn wait(&mut self) -> Duration {
        self.busy
            .take()
            .unwrap_or_else(|| self.jittered(self.backoff))
    }

    fn named_wait(retry_after_ms: u32) -> Duration {
        Duration::from_millis(retry_after_ms.into()).clamp(Self::BACKOFF_FIRST, Self::BACKOFF_MAX)
    }

    /// Returns the next backoff, about `wait` and jittered by half either
    /// way, so that collectors refused together do not return together.
    fn jittered(&self, wait: Duration) -> Duration {
        let mut byte = [0];
        let _ = self.random.fill(&mut byte);
        wait.mul_f64(0.5 + f64::from(byte[0]) / 255.0)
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

    async fn next_event(&mut self) -> Result<Event, UploadError> {
        self.flush().await?;
        loop {
            self.plain.clear();
            self.transport.open(&mut self.plain)?;
            self.client.push(&self.plain);
            if let Some(event) = self.client.next_event()? {
                return Ok(event);
            }
            let inbound = self.transport.inbound(Server::READ_CHUNK);
            let BufResult(read, inbound) = self.stream.append(inbound).await;
            self.transport.received(inbound);
            if read? == 0 {
                self.transport.end()?;
                self.client.eof()?;
                return Err(UploadError::Ended(
                    "the server closed the connection".into(),
                ));
            }
        }
    }
}

impl Upload for Server {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn last_start(&self) -> Instant {
        self.last_start
    }

    fn head(&mut self, stream: &[u8]) -> Result<(), UploadError> {
        self.live()?.client.head(stream)?;
        Ok(())
    }

    fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError> {
        self.live()?.client.append(stream, append)?;
        Ok(())
    }

    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
        Box::pin(async move {
            let wait = self.answer_wait;
            let live = self.live()?;
            let event = timeout(wait, live.next_event())
                .await
                .map_err(|_| UploadError::Ended("no answer in time".into()))??;
            match event {
                Event::Head { answer, .. } => match answer {
                    Ok(head) => Ok(Answer::Head(head)),
                    Err(failure) => failure.try_into(),
                },
                Event::Append { answer, .. } => match answer {
                    Ok(appended) => Ok(Answer::Appended(appended)),
                    Err(AppendFailure::Corrupt(_)) => Ok(Answer::Corrupt),
                    Err(AppendFailure::Failure(failure)) => failure.try_into(),
                },
                Event::End(reason) => Err(self.ended(reason)),
                Event::Fenced { hello } => Err(UploadError::Fenced { hello }),
            }
        })
    }

    fn reconnect(&mut self) -> Waiting<'_, ()> {
        Box::pin(async move {
            self.live = None;
            let (live, limits, last_start) = self.dialer.dial().await;
            self.live = Some(live);
            self.limits = limits;
            self.last_start = last_start;
        })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        Box::pin(async move {
            let Some(mut live) = self.live.take() else {
                return Ok(());
            };
            live.client.finish();
            loop {
                let event = timeout(self.answer_wait, live.next_event())
                    .await
                    .map_err(|_| UploadError::Ended("no end in time".into()))??;
                match event {
                    Event::End(Reason::Done) => return Ok(()),
                    Event::End(other) => return Err(self.ended(other)),
                    Event::Fenced { hello } => return Err(UploadError::Fenced { hello }),
                    Event::Head { .. } | Event::Append { .. } => {}
                }
            }
        })
    }
}

impl TryFrom<Failure> for Answer {
    type Error = UploadError;

    fn try_from(failure: Failure) -> Result<Self, UploadError> {
        match failure {
            Failure::Busy { retry_after_ms } => Ok(Self::Busy {
                retry_after: Dialer::named_wait(retry_after_ms),
            }),
            Failure::Unavailable => Ok(Self::Busy {
                retry_after: Server::UNAVAILABLE,
            }),
            Failure::Denied => Err(UploadError::Denied),
            Failure::Unsupported => Err(UploadError::Ended(
                "the server does not support a request".into(),
            )),
            Failure::Unspecified => Err(UploadError::Ended("the server failed a request".into())),
        }
    }
}

impl From<Reason> for UploadError {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::Busy { retry_after_ms } => Self::Busy(Dialer::named_wait(retry_after_ms)),
            other => Self::Ended(format!("the server ended the connection: {other:?}")),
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
    use std::cell::RefCell;
    use std::rc::Rc;

    use compio::net::TcpListener;
    use taipe_core::clock::SystemClock;
    use taipe_core::log::{Corrupt, Digest, Head, Line};
    use taipe_proto::ingest::v1::{
        self, IngestServerMessage, ingest_response, ingest_server_message,
    };
    use taipe_wire::OsRandom;
    use taipe_wire::auth::Sent;
    use taipe_wire::auth::{Authenticated, ConnectionKeys, RequestKey, ResponseKey};
    use taipe_wire::ingest::{Budget, IngestServer, Reply, Request};
    use taipe_wire::message::{write_encoded, write_message};
    use taipe_wire::noise::{self, HelloReader, ServerKey, ServerKeys};

    use super::*;
    use crate::service::{Exit, RunError};

    const SERVER: [u8; 32] = [42; 32];
    /// The lifetime, in nanoseconds, every connection's reply announces.
    const LIFETIME: u64 = 3_600_000_000_000;
    const LIMITS: ingest::Limits = ingest::Limits {
        line_ceiling: 1 << 20,
        max_in_flight: 4,
    };

    fn server_key() -> ServerKey {
        ServerKey::new(SERVER.into())
    }

    fn dialer(address: SocketAddr) -> Dialer {
        Dialer {
            addresses: vec![address],
            credential: Credential {
                private_key: [7; 32].into(),
                server_key: *server_key().public(),
            },
            backoff: Duration::ZERO,
            busy: None,
            random: Arc::new(OsRandom),
            clock: Box::new(SystemClock),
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
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut reader = HelloReader::new(&[*server_key().public()]);
        loop {
            let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
            assert_ne!(read.unwrap(), 0, "the collector sent its hello");
            if let Some(reached) = reader.push(&chunk) {
                let answered = ServerKeys::from(server_key())
                    .answer(
                        &reached.hello,
                        &reached.candidates,
                        limits,
                        &ConnectionKeys {
                            request: RequestKey::new([3; RequestKey::LEN].into()),
                            response: response_key(),
                        },
                        lifetime,
                        &(Arc::new(OsRandom) as Arc<dyn Random + Send + Sync>),
                    )
                    .unwrap()
                    .expect("the collector's hello decrypts");
                return (stream, answered.answer);
            }
        }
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

    /// Serves one connection from `listener` with a reply announcing
    /// `limits`, then as an ingest server that `step` drives before each
    /// read, until the collector leaves. What `step` writes to its second
    /// argument is sent before the server's own output.
    async fn serve(
        listener: TcpListener,
        limits: ingest::Limits,
        mut step: impl FnMut(&mut IngestServer, &mut Vec<u8>),
    ) {
        let (mut stream, answered) = hello(&listener, &limits).await;
        let (mut transport, mut out) = answered.into_parts(Rc::new(OsRandom));
        let mut server = IngestServer::new(
            limits,
            Budget::new(1 << 30, Duration::from_secs(1), Rc::new(OsRandom)),
        );
        loop {
            let mut plain = Vec::new();
            step(&mut server, &mut plain);
            server.drain_output(&mut plain);
            transport.seal(&plain, &mut out).unwrap();
            let BufResult(written, _) = stream.write_all(out).await;
            written.unwrap();
            out = Vec::new();
            let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
            if read.unwrap() == 0 {
                return;
            }
            transport.push(&chunk);
            let mut data = Vec::new();
            transport.open(&mut data).unwrap();
            server.push(&data);
        }
    }

    /// Connects to the server at `address` as [`Server::connect`] does,
    /// failing the test if it does not connect in time, and gives the server
    /// as long to answer.
    async fn connect(address: SocketAddr) -> Server {
        let wait = Duration::from_secs(10);
        let connecting = Server::connect(
            vec![address],
            dialer(address).credential,
            Arc::new(OsRandom),
            Box::new(taipe_core::clock::SystemClock),
        );
        let mut server = timeout(wait, connecting)
            .await
            .expect("the collector connects");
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
        dialer.backoff = Duration::from_millis(600);
        let (_, limits, _) = timeout(Duration::from_secs(10), dialer.dial())
            .await
            .expect("the collector connects");
        assert_eq!(limits, Limits::new(LIMITS.line_ceiling, 4).unwrap());
        assert_eq!(dialer.backoff, Dialer::BACKOFF_FIRST);
        serving.await.unwrap();
    }

    /// Dials for `period`, from `backoff` and with `busy` named, a server
    /// that closes every connection before answering its hello, and returns
    /// the dialer and how long after the start the server took each
    /// connection.
    async fn dial_closing(
        backoff: Duration,
        busy: Duration,
        period: Duration,
    ) -> (Dialer, Vec<Duration>) {
        let (listener, address) = listener().await;
        let mut dialer = dialer(address);
        dialer.backoff = backoff;
        dialer.busy = Some(busy);
        let accepted = RefCell::new(Vec::new());
        let started = SystemClock.now();
        let closing = async {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                drop(stream);
                accepted.borrow_mut().push(SystemClock.now() - started);
            }
        };
        let dialing = futures_util::future::join(dialer.dial(), closing);
        assert!(timeout(period, dialing).await.is_err());
        (dialer, accepted.into_inner())
    }

    #[compio::test]
    async fn a_dial_waits_the_named_wait_once_instead_of_the_backoff() {
        let named = Duration::from_millis(100);
        let (dialer, accepted) =
            dial_closing(Dialer::BACKOFF_MAX, named, Duration::from_secs(1)).await;
        assert_eq!(accepted.len(), 1);
        assert!(accepted[0] >= named, "{accepted:?}");
        assert_eq!(dialer.busy, None);
    }

    #[compio::test]
    async fn a_failed_dial_after_a_named_wait_doubles_the_backoff_not_the_wait() {
        let named = Duration::from_millis(100);
        let (dialer, accepted) =
            dial_closing(Dialer::BACKOFF_FIRST, named, Duration::from_millis(900)).await;
        assert_eq!(accepted.len(), 1);
        assert_eq!(dialer.backoff, Dialer::BACKOFF_FIRST * 2);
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
        let wait = server.dialer.wait();
        assert!(
            (Dialer::BACKOFF_FIRST / 2..=Dialer::BACKOFF_FIRST * 3 / 2).contains(&wait),
            "{wait:?}"
        );
        drop(server);
        serving.await.unwrap();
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
        server.dialer.backoff = Duration::ZERO;
        let before = SystemClock.now();
        server.reconnect().await;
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
        let append = Append::continuing(
            Head::empty(0),
            "claude-code".into(),
            vec![Line::Whole("{}\n".into())],
        );
        server.head(b"/head").unwrap();
        server.append(b"/corrupt", &append).unwrap();
        server.append(b"/denied", &append).unwrap();
        assert_eq!(
            server.answer().await.unwrap(),
            Answer::Busy {
                retry_after: Server::UNAVAILABLE
            }
        );
        assert_eq!(server.answer().await.unwrap(), Answer::Corrupt);
        assert!(matches!(server.answer().await, Err(UploadError::Denied)));
        drop(server);
        serving.await.unwrap();
    }

    /// Returns the limits a collector takes from a server whose reply
    /// announces `limits`, or why it does not connect.
    async fn dial_announcing(limits: ingest::Limits) -> Result<Limits, UploadError> {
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
        let connected = dialer(address)
            .connect_to(address)
            .await
            .map(|(_, taken, _)| taken);
        serving.await.unwrap();
        connected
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
    async fn a_reply_announcing_a_zero_cap_fails_the_connection() {
        let zero = ingest::Limits {
            max_in_flight: 0,
            ..LIMITS
        };
        let error = dial_announcing(zero).await.err().unwrap();
        assert!(error.to_string().contains("malformed"), "{error}");
    }

    #[compio::test]
    async fn a_server_that_never_replies_fails_the_connection_after_the_handshake_wait() {
        let (listener, address) = listener().await;
        let silent = compio::runtime::spawn(async move { hello(&listener, &LIMITS).await });
        let error = dialer(address).connect_to(address).await.err().unwrap();
        assert!(
            error.to_string().contains("did not answer the hello"),
            "{error}"
        );
        drop(silent.await.unwrap());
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
}
