use std::io;
use std::time::Instant;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio::net::{TcpStream, ToSocketAddrsAsync};
use compio::time::timeout_at;
use taipe_wire::noise::{ClientHandshake, HandshakeError, Transport, TransportError};
use taipe_wire::query::{self, QueryClient};

use crate::Credential;

/// Most bytes one read takes from the socket.
const READ_CHUNK: usize = 16 << 10;

/// A protocol's client end above the message layer: bytes in, events out.
pub trait Protocol {
    type Event;
    type Error: std::error::Error + 'static;

    fn push(&mut self, bytes: &[u8]);

    fn drain_output(&mut self, out: &mut Vec<u8>);

    /// Returns the next event that has arrived whole.
    ///
    /// # Errors
    ///
    /// Returns the protocol's error if the server broke it.
    fn next_event(&mut self) -> Result<Option<Self::Event>, Self::Error>;

    /// Reads the end of the server's stream.
    ///
    /// # Errors
    ///
    /// Returns the protocol's error if the stream was cut short.
    fn eof(&mut self) -> Result<(), Self::Error>;
}

impl Protocol for QueryClient {
    type Event = query::Event;
    type Error = query::Error;

    fn push(&mut self, bytes: &[u8]) {
        self.push(bytes);
    }

    fn drain_output(&mut self, out: &mut Vec<u8>) {
        self.drain_output(out);
    }

    fn next_event(&mut self) -> Result<Option<query::Event>, query::Error> {
        self.next_event()
    }

    fn eof(&mut self) -> Result<(), query::Error> {
        self.eof()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("cannot connect: {0}")]
    Connect(io::Error),
    #[error("the server did not answer the hello in time")]
    Unanswered,
    #[error("the server closed the connection without answering the hello")]
    Closed,
    #[error(transparent)]
    Handshake(#[from] HandshakeError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ConnectError {
    /// Returns whether the server stayed silent, as it does for every hello
    /// it will not answer, so that the cause cannot be told from here.
    pub fn is_silence(&self) -> bool {
        matches!(self, Self::Unanswered | Self::Closed)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error<E> {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Protocol(E),
}

/// A Noise session with the server over `S`, carrying protocol `P`.
pub struct Connection<S, P> {
    stream: S,
    transport: Transport,
    protocol: P,
    plain: Vec<u8>,
}

impl<P: Protocol> Connection<TcpStream, P> {
    /// Connects to `address` and completes the handshake with its `service`
    /// listener as `credential` by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if no connection is made, the handshake
    /// fails, or the server does not answer by `deadline`.
    pub async fn connect(
        address: impl ToSocketAddrsAsync,
        service: &str,
        credential: &Credential,
        protocol: P,
        deadline: Instant,
    ) -> Result<Self, ConnectError> {
        let stream = timeout_at(deadline, TcpStream::connect(address))
            .await
            .map_err(|_| ConnectError::Connect(io::ErrorKind::TimedOut.into()))?
            .map_err(ConnectError::Connect)?;
        Self::handshake(stream, service, credential, protocol, deadline).await
    }
}

impl<S: AsyncRead + AsyncWrite, P: Protocol> Connection<S, P> {
    /// Completes the handshake over `stream` as [`Connection::connect`] does.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if the handshake fails or the server does
    /// not answer by `deadline`.
    pub async fn handshake(
        mut stream: S,
        service: &str,
        credential: &Credential,
        protocol: P,
        deadline: Instant,
    ) -> Result<Self, ConnectError> {
        let (mut handshake, hello) = ClientHandshake::start(
            service,
            &credential.private_key,
            &credential.server_key,
            jiff::Timestamp::now(),
        )?;
        let shaken = async {
            let BufResult(written, _) = stream.write_all(hello).await;
            written?;
            loop {
                let BufResult(read, chunk) = stream.read(Vec::with_capacity(READ_CHUNK)).await;
                if read? == 0 {
                    return Err(ConnectError::Closed);
                }
                handshake.push(&chunk);
                if let Some(transport) = handshake.finish()? {
                    return Ok(transport);
                }
            }
        };
        let transport = timeout_at(deadline, shaken)
            .await
            .map_err(|_| ConnectError::Unanswered)??;
        Ok(Self {
            stream,
            transport,
            protocol,
            plain: Vec::new(),
        })
    }

    pub fn protocol(&mut self) -> &mut P {
        &mut self.protocol
    }

    /// Sends what the protocol has to send.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if sealing or writing fails; the connection is then
    /// of no further use.
    pub async fn flush(&mut self) -> Result<(), Error<P::Error>> {
        self.plain.clear();
        self.protocol.drain_output(&mut self.plain);
        if self.plain.is_empty() {
            return Ok(());
        }
        let mut sealed = Vec::new();
        self.transport.seal(&self.plain, &mut sealed)?;
        let BufResult(written, _) = self.stream.write_all(sealed).await;
        written?;
        Ok(())
    }

    /// Sends what the protocol has to send, then returns its next event,
    /// reading until one arrives; `None` once the server's stream ended.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the stream fails, a frame does not open, the
    /// server broke the protocol, or its stream was cut short; the
    /// connection is then of no further use.
    pub async fn next_event(&mut self) -> Result<Option<P::Event>, Error<P::Error>> {
        self.flush().await?;
        loop {
            self.plain.clear();
            self.transport.open(&mut self.plain)?;
            self.protocol.push(&self.plain);
            if let Some(event) = self.protocol.next_event().map_err(Error::Protocol)? {
                return Ok(Some(event));
            }
            let inbound = self.transport.inbound(READ_CHUNK);
            let BufResult(read, inbound) = self.stream.append(inbound).await;
            self.transport.received(inbound);
            if read? == 0 {
                self.transport.end()?;
                self.protocol.eof().map_err(Error::Protocol)?;
                return Ok(None);
            }
        }
    }
}
