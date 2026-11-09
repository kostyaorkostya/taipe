use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use compio::time::timeout;
use taipe_client::Credential;
use taipe_core::log::Append;
use taipe_wire::ingest::{AppendFailure, Event, Failure, IngestClient, Reason, SERVICE, SendError};
use taipe_wire::noise::{ClientHandshake, Transport};
use tracing::{info, warn};

use crate::{Answer, Limits, Ticket, Upload, UploadError, Waiting};

/// An [`Upload`] to the ingest server, over Noise as the collector's
/// identity, on the collector's own runtime.
pub struct Server {
    dialer: Dialer,
    live: Option<Live>,
    /// What the server announced on the last connection.
    limits: Limits,
}

/// Connects to the server, backing off between attempts.
struct Dialer {
    addresses: Vec<SocketAddr>,
    credential: Credential,
    /// Wait before the next attempt to connect.
    backoff: Duration,
}

/// A connection past its handshake and the server's hello.
struct Live {
    stream: TcpStream,
    transport: Transport,
    client: IngestClient,
    plain: Vec<u8>,
}

impl Server {
    /// Bytes read from the socket at once.
    const READ_CHUNK: usize = 64 << 10;
    /// How long an answer may take before the connection counts as lost.
    const ANSWER: Duration = Duration::from_secs(120);
    /// How long to wait before sending again what storage could not take.
    const UNAVAILABLE: Duration = Duration::from_secs(5);

    /// Connects to the first of `addresses` that answers, as `credential`,
    /// trying again until one does.
    ///
    /// # Errors
    ///
    /// Returns a final [`UploadError`], such as the server denying the
    /// identity.
    pub async fn connect(
        addresses: Vec<SocketAddr>,
        credential: Credential,
    ) -> Result<Self, UploadError> {
        let mut dialer = Dialer {
            addresses,
            credential,
            backoff: Duration::ZERO,
        };
        let (live, limits) = dialer.dial().await?;
        Ok(Self {
            dialer,
            live: Some(live),
            limits,
        })
    }

    fn live(&mut self) -> Result<&mut Live, UploadError> {
        self.live
            .as_mut()
            .ok_or_else(|| UploadError::Ended("not connected".into()))
    }
}

impl Dialer {
    /// How long connecting may take.
    const CONNECT: Duration = Duration::from_secs(30);
    /// How long the server may take to answer the hello: one it will not
    /// answer, stale, unknown or not for its key, it never does, so the
    /// collector tries again with a fresh one.
    const HANDSHAKE: Duration = Duration::from_secs(2);
    /// What the backoff between attempts to connect starts at, and grows to.
    const BACKOFF_FIRST: Duration = Duration::from_secs(1);
    const BACKOFF_MAX: Duration = Duration::from_secs(60);

    /// Connects, after the backoff, trying again until an attempt succeeds
    /// or meets a final error.
    async fn dial(&mut self) -> Result<(Live, Limits), UploadError> {
        loop {
            if !self.backoff.is_zero() {
                compio::time::sleep(Self::jittered(self.backoff)).await;
            }
            match self.connect_any().await {
                Ok((live, limits)) => {
                    info!(?limits, "connected");
                    self.backoff = Self::BACKOFF_FIRST;
                    return Ok((live, limits));
                }
                Err(error) if error.is_final() => return Err(error),
                Err(UploadError::Busy(wait)) => {
                    warn!(?wait, "the server serves as many connections as it can");
                    self.backoff = wait;
                }
                Err(error) => {
                    warn!(%error, "cannot connect");
                    self.backoff = (self.backoff * 2).clamp(Self::BACKOFF_FIRST, Self::BACKOFF_MAX);
                }
            }
        }
    }

    /// Makes one attempt at each address.
    async fn connect_any(&self) -> Result<(Live, Limits), UploadError> {
        let mut last = UploadError::Ended("no address to connect to".into());
        for &address in &self.addresses {
            match self.connect_to(address).await {
                Ok(connected) => return Ok(connected),
                Err(error) if error.is_final() => return Err(error),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn connect_to(&self, address: SocketAddr) -> Result<(Live, Limits), UploadError> {
        let mut stream = timeout(Self::CONNECT, TcpStream::connect(address))
            .await
            .map_err(|_| UploadError::Ended(format!("connecting to {address} timed out")))??;
        let (mut handshake, hello) = ClientHandshake::start(
            SERVICE,
            &self.credential.private_key,
            &self.credential.server_key,
            jiff::Timestamp::now(),
        )
        .map_err(ended)?;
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
                if let Some(transport) = handshake.finish().map_err(ended)? {
                    return Ok(transport);
                }
            }
        };
        let transport = timeout(Self::HANDSHAKE, shaken).await.map_err(|_| {
            UploadError::Ended(
                "the server did not answer the hello: is the credential's server key its key, \
                 and the identity known?"
                    .into(),
            )
        })??;
        let mut live = Live {
            stream,
            transport,
            client: IngestClient::new(),
            plain: Vec::new(),
        };
        loop {
            match timeout(Self::HANDSHAKE, live.next_event()).await {
                Err(_) => return Err(UploadError::Ended("no hello from the server".into())),
                Ok(Ok(Event::Hello(hello))) => {
                    let in_flight = usize::try_from(hello.max_in_flight).unwrap_or(usize::MAX);
                    let limits = Limits::new(hello.line_ceiling, in_flight).ok_or_else(|| {
                        UploadError::Ended(format!(
                            "the server's hello leaves no room for a line or a request: {hello:?}"
                        ))
                    })?;
                    return Ok((live, limits));
                }
                Ok(Ok(Event::End(reason))) => return Err(ended_by(reason)),
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return Err(error),
            }
        }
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
    /// Sends what the client has to send.
    async fn flush(&mut self) -> Result<(), UploadError> {
        self.plain.clear();
        self.client.drain_output(&mut self.plain);
        if self.plain.is_empty() {
            return Ok(());
        }
        let mut sealed = Vec::new();
        self.transport
            .seal(&self.plain, &mut sealed)
            .map_err(ended)?;
        let BufResult(written, _) = self.stream.write_all(sealed).await;
        written?;
        Ok(())
    }

    /// Sends what the client has to send, then returns the server's next
    /// message, reading until one arrives.
    async fn next_event(&mut self) -> Result<Event, UploadError> {
        self.flush().await?;
        loop {
            self.plain.clear();
            self.transport.open(&mut self.plain).map_err(ended)?;
            self.client.push(&self.plain);
            if let Some(event) = self.client.next_event().map_err(ended)? {
                return Ok(event);
            }
            let inbound = self.transport.inbound(Server::READ_CHUNK);
            let BufResult(read, inbound) = self.stream.append(inbound).await;
            self.transport.received(inbound);
            if read? == 0 {
                self.transport.end().map_err(ended)?;
                self.client.eof().map_err(ended)?;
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

    fn head(&mut self, stream: &Path) -> Result<Ticket, UploadError> {
        let id = self.live()?.client.head(stream).map_err(not_sent)?;
        Ok(Ticket(id))
    }

    fn append(&mut self, stream: &Path, append: &Append) -> Result<Ticket, UploadError> {
        let id = self
            .live()?
            .client
            .append(stream, append)
            .map_err(not_sent)?;
        Ok(Ticket(id))
    }

    fn answer(&mut self) -> Waiting<'_, Result<(Ticket, Answer), UploadError>> {
        Box::pin(async move {
            let live = self.live()?;
            loop {
                let event = timeout(Self::ANSWER, live.next_event())
                    .await
                    .map_err(|_| UploadError::Ended("no answer in time".into()))??;
                return match event {
                    Event::Hello(_) => continue,
                    Event::Head { id, answer } => match answer {
                        Ok(head) => Ok((Ticket(id), Answer::Head(head))),
                        Err(failure) => failed(failure).map(|answer| (Ticket(id), answer)),
                    },
                    Event::Append { id, answer } => match answer {
                        Ok(appended) => Ok((Ticket(id), Answer::Appended(appended))),
                        Err(AppendFailure::Corrupt(_)) => Ok((Ticket(id), Answer::Corrupt)),
                        Err(AppendFailure::Failure(failure)) => {
                            failed(failure).map(|answer| (Ticket(id), answer))
                        }
                    },
                    Event::End(reason) => Err(ended_by(reason)),
                };
            }
        })
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        Box::pin(async move {
            self.live = None;
            let (live, limits) = self.dialer.dial().await?;
            self.live = Some(live);
            self.limits = limits;
            Ok(())
        })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        Box::pin(async move {
            let Some(mut live) = self.live.take() else {
                return Ok(());
            };
            live.client.finish();
            loop {
                let event = timeout(Self::ANSWER, live.next_event())
                    .await
                    .map_err(|_| UploadError::Ended("no end in time".into()))??;
                if let Event::End(reason) = event {
                    return match reason {
                        Reason::Done => Ok(()),
                        other => Err(ended_by(other)),
                    };
                }
            }
        })
    }
}

/// Returns what a request's failure means for the collector.
fn failed(failure: Failure) -> Result<Answer, UploadError> {
    match failure {
        Failure::Busy { retry_after_ms } => Ok(Answer::Busy {
            retry_after: Duration::from_millis(retry_after_ms.into()),
        }),
        Failure::Unavailable => Ok(Answer::Busy {
            retry_after: Server::UNAVAILABLE,
        }),
        Failure::Denied => Err(UploadError::Denied),
        Failure::Unsupported => Err(UploadError::Ended(
            "the server does not support a request".into(),
        )),
        Failure::Unspecified => Err(UploadError::Ended("the server failed a request".into())),
    }
}

/// Returns what the server's end means for the collector.
fn ended_by(reason: Reason) -> UploadError {
    match reason {
        Reason::Fenced => UploadError::Fenced,
        Reason::Denied => UploadError::Denied,
        Reason::Busy { retry_after_ms } => {
            UploadError::Busy(Duration::from_millis(retry_after_ms.into()))
        }
        other => UploadError::Ended(format!("the server ended the connection: {other:?}")),
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "taken by value to serve as `map_err`'s function"
)]
fn not_sent(error: SendError) -> UploadError {
    UploadError::Ended(format!("cannot send a request: {error}"))
}

fn ended(error: impl std::fmt::Display) -> UploadError {
    UploadError::Ended(error.to_string())
}
