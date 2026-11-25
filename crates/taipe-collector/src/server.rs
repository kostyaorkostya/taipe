use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use compio::time::timeout;
use taipe_client::Credential;
use taipe_core::log::Append;
use taipe_wire::ingest::{self, AppendFailure, Event, Failure, IngestClient, Reason, SendError};
use taipe_wire::noise::{ClientHandshake, HandshakeError, Transport, TransportError};
use tracing::{info, warn};

use crate::{Answer, Limits, Upload, UploadError, Waiting};

pub struct Server {
    dialer: Dialer,
    live: Option<Live>,
    limits: Limits,
    /// How long the server may take with the next answer, or with its `End`
    /// once the collector finished.
    answer_wait: Duration,
}

struct Dialer {
    addresses: Vec<SocketAddr>,
    credential: Credential,
    backoff: Duration,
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

    pub async fn connect(addresses: Vec<SocketAddr>, credential: Credential) -> Self {
        let mut dialer = Dialer {
            addresses,
            credential,
            backoff: Duration::ZERO,
        };
        let (live, limits) = dialer.dial().await;
        Self {
            dialer,
            live: Some(live),
            limits,
            answer_wait: Self::ANSWER,
        }
    }

    fn live(&mut self) -> Result<&mut Live, UploadError> {
        self.live
            .as_mut()
            .ok_or_else(|| UploadError::Ended("not connected".into()))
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

    async fn dial(&mut self) -> (Live, Limits) {
        loop {
            if !self.backoff.is_zero() {
                compio::time::sleep(Self::jittered(self.backoff)).await;
            }
            match self.connect_any().await {
                Ok((live, limits)) => {
                    info!(?limits, "connected");
                    self.backoff = Self::BACKOFF_FIRST;
                    return (live, limits);
                }
                Err(error) => {
                    warn!(%error, "cannot connect");
                    self.backoff = (self.backoff * 2).clamp(Self::BACKOFF_FIRST, Self::BACKOFF_MAX);
                }
            }
        }
    }

    async fn connect_any(&self) -> Result<(Live, Limits), UploadError> {
        let mut last = UploadError::Ended("no address to connect to".into());
        for &address in &self.addresses {
            match self.connect_to(address).await {
                Ok(connected) => return Ok(connected),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn connect_to(&self, address: SocketAddr) -> Result<(Live, Limits), UploadError> {
        let mut stream = timeout(Self::CONNECT, TcpStream::connect(address))
            .await
            .map_err(|_| UploadError::Ended(format!("connecting to {address} timed out")))??;
        let (mut handshake, hello) = ClientHandshake::<ingest::Limits>::start(
            &self.credential.private_key,
            &self.credential.server_key,
            jiff::Timestamp::now(),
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
        let (transport, announced, key) =
            timeout(Self::HANDSHAKE, shaken).await.map_err(|_| {
                UploadError::Ended(
                    "the server did not answer the hello: is the credential's server key its key, \
                 and the identity known?"
                        .into(),
                )
            })??;
        let in_flight = usize::try_from(announced.max_in_flight).unwrap_or(usize::MAX);
        let limits = Limits::new(announced.line_ceiling, in_flight).ok_or_else(|| {
            UploadError::Ended(format!(
                "the server's reply leaves no room for a line or a request: {announced:?}"
            ))
        })?;
        let live = Live {
            stream,
            transport,
            client: IngestClient::new(announced, key),
            plain: Vec::new(),
        };
        Ok((live, limits))
    }

    /// Returns the next backoff, about `wait` and jittered by half either
    /// way, so that collectors refused together do not return together.
    fn jittered(wait: Duration) -> Duration {
        let mut byte = [0];
        let _ = getrandom::fill(&mut byte);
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

    fn head(&mut self, stream: &Path) -> Result<(), UploadError> {
        self.live()?.client.head(stream)?;
        Ok(())
    }

    fn append(&mut self, stream: &Path, append: &Append) -> Result<(), UploadError> {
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
                Event::End(reason) => Err(reason.into()),
            }
        })
    }

    fn reconnect(&mut self) -> Waiting<'_, ()> {
        Box::pin(async move {
            self.live = None;
            let (live, limits) = self.dialer.dial().await;
            self.live = Some(live);
            self.limits = limits;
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
                if let Event::End(reason) = event {
                    return match reason {
                        Reason::Done => Ok(()),
                        other => Err(other.into()),
                    };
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
                retry_after: Duration::from_millis(retry_after_ms.into()),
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
            Reason::Fenced => Self::Fenced,
            Reason::Denied => Self::Denied,
            Reason::Busy { retry_after_ms } => {
                Self::Busy(Duration::from_millis(retry_after_ms.into()))
            }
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
    use std::time::Instant;

    use compio::net::TcpListener;
    use taipe_core::log::{Corrupt, Digest, Head, Line};
    use taipe_wire::auth::RequestKey;
    use taipe_wire::ingest::{Budget, IngestServer, Request};
    use taipe_wire::noise::{self, HelloReader, ServerKey, ServerKeys};

    use super::*;

    const SERVER: [u8; 32] = [42; 32];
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
                        &RequestKey::new([3; RequestKey::LEN].into()),
                    )
                    .unwrap()
                    .expect("the collector's hello decrypts");
                return (stream, answered.answer);
            }
        }
    }

    /// Serves one connection from `listener` with a reply announcing
    /// `limits`, then as an ingest server that `step` drives before each
    /// read, until the collector leaves.
    async fn serve(
        listener: TcpListener,
        limits: ingest::Limits,
        mut step: impl FnMut(&mut IngestServer),
    ) {
        let (mut stream, answered) = hello(&listener, &limits).await;
        let (mut transport, mut out) = answered.into_parts();
        let mut server = IngestServer::new(limits, Budget::new(1 << 30, Duration::from_secs(1)));
        loop {
            step(&mut server);
            let mut plain = Vec::new();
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
        let connecting = Server::connect(vec![address], dialer(address).credential);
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
            serve(listener, LIMITS, |_| {}).await;
        });
        let mut dialer = dialer(address);
        dialer.backoff = Duration::from_millis(600);
        let (_, limits) = timeout(Duration::from_secs(10), dialer.dial())
            .await
            .expect("the collector connects");
        assert_eq!(limits, Limits::new(LIMITS.line_ceiling, 4).unwrap());
        assert_eq!(dialer.backoff, Dialer::BACKOFF_FIRST);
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
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |_| {}));
        let mut server = connect(address).await;
        server.answer_wait = Duration::from_millis(100);
        server.head(Path::new("/head")).unwrap();
        let error = server.answer().await.err().unwrap();
        assert!(error.to_string().contains("no answer in time"), "{error}");
        drop(server);
        serving.await.unwrap();
    }

    #[compio::test]
    async fn answers_reach_the_collector_as_the_server_gave_them() {
        let (listener, address) = listener().await;
        let serving = compio::runtime::spawn(serve(listener, LIMITS, |server| {
            while let Some(request) = server.next_request(Instant::now()).unwrap() {
                match request {
                    Request::Head { reply, .. } => {
                        server.answer_head(reply, Err(Failure::Unavailable));
                    }
                    Request::Append { path, reply, .. } if path == "/corrupt" => {
                        let digest = Digest::of(b"");
                        let corrupt = Corrupt {
                            claimed: digest,
                            computed: digest,
                        };
                        server.answer_append(reply, Err(AppendFailure::Corrupt(corrupt)));
                    }
                    Request::Append { reply, .. } => {
                        server.answer_append(reply, Err(Failure::Denied.into()));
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
        server.head(Path::new("/head")).unwrap();
        server.append(Path::new("/corrupt"), &append).unwrap();
        server.append(Path::new("/denied"), &append).unwrap();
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
            .map(|(_, taken)| taken);
        serving.await.unwrap();
        connected
    }

    #[compio::test]
    async fn a_connection_takes_the_limits_its_reply_announces() {
        let limits = dial_announcing(LIMITS).await.unwrap();
        assert_eq!(limits, Limits::new(LIMITS.line_ceiling, 4).unwrap());
    }

    #[compio::test]
    async fn a_reply_announcing_no_room_for_a_line_fails_the_connection() {
        let no_room = ingest::Limits {
            line_ceiling: ingest::LINE_COST,
            ..LIMITS
        };
        let error = dial_announcing(no_room).await.err().unwrap();
        assert!(error.to_string().contains("leaves no room"), "{error}");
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
}
