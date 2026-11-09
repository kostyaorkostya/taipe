use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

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
    Io(io::Error),
}

impl ConnectError {
    /// Returns whether the server stayed silent, as it does for every hello
    /// it will not answer, so that the cause cannot be told from here.
    pub fn is_silence(&self) -> bool {
        matches!(self, Self::Unanswered | Self::Closed)
    }
}

impl From<Wait> for ConnectError {
    fn from(wait: Wait) -> Self {
        match wait {
            Wait::Expired => Self::Unanswered,
            Wait::Io(error) => Self::Io(error),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error<E> {
    #[error("the server did not answer in time")]
    Expired,
    #[error(transparent)]
    Io(io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Protocol(E),
}

impl<E> From<Wait> for Error<E> {
    fn from(wait: Wait) -> Self {
        match wait {
            Wait::Expired => Self::Expired,
            Wait::Io(error) => Self::Io(error),
        }
    }
}

/// A byte stream whose reads and writes wait at most a set time.
pub trait Stream: Read + Write {
    /// Sets how long a read waits; `None` waits for ever.
    ///
    /// # Errors
    ///
    /// Returns the stream's error, such as for a zero `timeout`.
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;

    /// Sets how long a write waits; `None` waits for ever.
    ///
    /// # Errors
    ///
    /// Returns the stream's error, such as for a zero `timeout`.
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
}

impl Stream for TcpStream {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.set_read_timeout(timeout)
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.set_write_timeout(timeout)
    }
}

impl Stream for UnixStream {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.set_read_timeout(timeout)
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.set_write_timeout(timeout)
    }
}

/// A Noise session with the server over `S`, carrying protocol `P`.
pub struct Connection<S, P> {
    stream: S,
    transport: Transport,
    protocol: P,
    plain: Vec<u8>,
    chunk: Vec<u8>,
}

impl<P: Protocol> Connection<TcpStream, P> {
    /// Connects to the first of `addresses` that accepts, and completes the
    /// handshake with its `service` listener as `credential`, by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if no connection is made, the handshake
    /// fails, or the server does not answer by `deadline`.
    pub fn connect(
        addresses: &[SocketAddr],
        service: &str,
        credential: &Credential,
        protocol: P,
        deadline: Instant,
    ) -> Result<Self, ConnectError> {
        let stream = connect_any(addresses, deadline).map_err(ConnectError::Connect)?;
        Self::handshake(stream, service, credential, protocol, deadline)
    }
}

impl<S: Stream, P: Protocol> Connection<S, P> {
    /// Completes the handshake over `stream` as [`Connection::connect`] does.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if the handshake fails or the server does
    /// not answer by `deadline`.
    pub fn handshake(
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
        write_by(&mut stream, &hello, deadline)?;
        let mut chunk = vec![0; READ_CHUNK];
        let transport = loop {
            let read = read_by(&mut stream, &mut chunk, deadline)?;
            if read == 0 {
                return Err(ConnectError::Closed);
            }
            handshake.push(&chunk[..read]);
            if let Some(transport) = handshake.finish()? {
                break transport;
            }
        };
        Ok(Self {
            stream,
            transport,
            protocol,
            plain: Vec::new(),
            chunk,
        })
    }

    pub fn protocol(&mut self) -> &mut P {
        &mut self.protocol
    }

    /// Sends what the protocol has to send, by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if sealing or writing fails or `deadline` passes;
    /// the connection is then of no further use.
    pub fn flush(&mut self, deadline: Instant) -> Result<(), Error<P::Error>> {
        self.plain.clear();
        self.protocol.drain_output(&mut self.plain);
        if self.plain.is_empty() {
            return Ok(());
        }
        let mut sealed = Vec::new();
        self.transport.seal(&self.plain, &mut sealed)?;
        write_by(&mut self.stream, &sealed, deadline)?;
        Ok(())
    }

    /// Returns the protocol's next event, reading until one arrives by
    /// `deadline`; `None` once the server's stream ended. What the protocol
    /// has to send is sent before the first read.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the stream fails, a frame does not open, the
    /// server broke the protocol, its stream was cut short, or `deadline`
    /// passes; the connection is then of no further use.
    pub fn next_event(&mut self, deadline: Instant) -> Result<Option<P::Event>, Error<P::Error>> {
        let mut unsent = None;
        loop {
            self.plain.clear();
            self.transport.open(&mut self.plain)?;
            self.protocol.push(&self.plain);
            if let Some(event) = self.protocol.next_event().map_err(Error::Protocol)? {
                return Ok(Some(event));
            }
            // A server that ends a connection, such as at its cap, closes it
            // after its `End`; writing then fails, and the `End` that says
            // why is still to be read.
            if unsent.is_none()
                && let Err(error) = self.flush(deadline)
            {
                unsent = Some(error);
            }
            let read = match read_by(&mut self.stream, &mut self.chunk, deadline) {
                Ok(read) => read,
                Err(wait) => return Err(unsent.unwrap_or_else(|| wait.into())),
            };
            if read == 0 {
                if let Some(error) = unsent {
                    return Err(error);
                }
                self.transport.end()?;
                self.protocol.eof().map_err(Error::Protocol)?;
                return Ok(None);
            }
            self.transport.push(&self.chunk[..read]);
        }
    }
}

/// Why waiting on the socket stopped.
#[derive(Debug)]
enum Wait {
    Expired,
    Io(io::Error),
}

/// Returns the time left until `deadline`, `None` once it has passed: a
/// socket timeout of zero would mean none at all.
fn left(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
}

fn connect_any(addresses: &[SocketAddr], deadline: Instant) -> io::Result<TcpStream> {
    let mut last = io::Error::new(io::ErrorKind::InvalidInput, "no address to connect to");
    for address in addresses {
        let Some(left) = left(deadline) else {
            return Err(io::ErrorKind::TimedOut.into());
        };
        match TcpStream::connect_timeout(address, left) {
            Ok(stream) => return Ok(stream),
            Err(error) => last = error,
        }
    }
    Err(last)
}

fn read_by(stream: &mut impl Stream, buf: &mut [u8], deadline: Instant) -> Result<usize, Wait> {
    loop {
        let left = left(deadline).ok_or(Wait::Expired)?;
        stream.set_read_timeout(Some(left)).map_err(Wait::Io)?;
        match stream.read(buf) {
            Ok(read) => return Ok(read),
            Err(error) if waited(&error) => {}
            Err(error) => return Err(Wait::Io(error)),
        }
    }
}

fn write_by(stream: &mut impl Stream, mut bytes: &[u8], deadline: Instant) -> Result<(), Wait> {
    while !bytes.is_empty() {
        let left = left(deadline).ok_or(Wait::Expired)?;
        stream.set_write_timeout(Some(left)).map_err(Wait::Io)?;
        match stream.write(bytes) {
            Ok(0) => return Err(Wait::Io(io::ErrorKind::WriteZero.into())),
            Ok(written) => bytes = &bytes[written..],
            Err(error) if waited(&error) => {}
            Err(error) => return Err(Wait::Io(error)),
        }
    }
    Ok(())
}

/// Returns whether `error` only interrupted a wait, which a socket timeout
/// reports as `EAGAIN`.
fn waited(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}
