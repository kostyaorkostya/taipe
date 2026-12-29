use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_core::clock::Clock;
use taipe_wire::Random;
use taipe_wire::noise::{ClientHandshake, Established, HandshakeError, Transport, TransportError};
use taipe_wire::query::{self, Event, QueryClient};

use crate::Credential;

/// Most bytes one read takes from the socket.
const READ_CHUNK: usize = 16 << 10;

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("cannot connect: {0}")]
    Connect(io::Error),
    #[error("the server did not answer the hello in time")]
    Unanswered,
    #[error("the connection closed before any handshake byte arrived")]
    Closed,
    #[error("the handshake reply was cut short")]
    Truncated,
    #[error(transparent)]
    Handshake(#[from] HandshakeError),
    #[error(transparent)]
    Io(io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the server did not answer in time")]
    Expired,
    #[error(transparent)]
    Io(io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error(transparent)]
    Query(#[from] query::Error),
}

impl From<Wait> for Error {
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

/// A Noise session with the query listener over `S`.
pub struct Connection<S> {
    stream: S,
    transport: Transport,
    client: QueryClient,
    last_start: Instant,
    plain: Vec<u8>,
    chunk: Vec<u8>,
    clock: Rc<dyn Clock>,
}

impl Connection<TcpStream> {
    /// Connects to the first of `addresses` that accepts, and completes the
    /// handshake with its query listener as `credential`, by `deadline`,
    /// drawing what the session needs from `random` and telling the time by
    /// `clock`.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if no connection is made, the handshake
    /// fails, or the server does not answer by `deadline`.
    pub fn connect(
        addresses: &[SocketAddr],
        credential: &Credential,
        deadline: Instant,
        random: Arc<dyn Random + Send + Sync>,
        clock: Rc<dyn Clock>,
    ) -> Result<Self, ConnectError> {
        let stream = connect_any(addresses, deadline, &*clock).map_err(ConnectError::Connect)?;
        Self::handshake(stream, credential, deadline, random, clock)
    }
}

impl Connection<UnixStream> {
    /// Connects to the Unix socket at `path` and completes the handshake
    /// with the query listener it is forwarded to, as
    /// [`Connection::connect`] does.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if no connection is made, the handshake
    /// fails, or the server does not answer by `deadline`.
    pub fn connect_unix(
        path: &Path,
        credential: &Credential,
        deadline: Instant,
        random: Arc<dyn Random + Send + Sync>,
        clock: Rc<dyn Clock>,
    ) -> Result<Self, ConnectError> {
        let left = left(deadline, &*clock)
            .ok_or_else(|| ConnectError::Connect(io::ErrorKind::TimedOut.into()))?;
        let stream = connect_unix_within(path, left).map_err(ConnectError::Connect)?;
        Self::handshake(stream, credential, deadline, random, clock)
    }
}

/// Connects a Unix stream socket to `path`, waiting at most `wait`, which
/// is not zero, while the listener's backlog is full (`SO_SNDTIMEO`,
/// unix(7)).
fn connect_unix_within(path: &Path, wait: Duration) -> io::Result<UnixStream> {
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
    };

    let socket = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )?;
    sockopt::set_socket_timeout(&socket, sockopt::Timeout::Send, Some(wait))?;
    connect(&socket, &SocketAddrUnix::new(path)?)?;
    Ok(UnixStream::from(socket))
}

/// Connects a Unix stream socket to `path` without waiting: a listener
/// whose backlog is full fails it with `EAGAIN` (unix(7)). The stream
/// returned blocks.
///
/// # Errors
///
/// Returns the error of making the socket or of connecting it.
pub fn connect_unix_without_waiting(path: &Path) -> io::Result<UnixStream> {
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with,
    };

    let socket = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )?;
    connect(&socket, &SocketAddrUnix::new(path)?)?;
    rustix::io::ioctl_fionbio(&socket, false)?;
    Ok(UnixStream::from(socket))
}

impl<S: Stream> Connection<S> {
    /// Completes the handshake over `stream` as [`Connection::connect`] does.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if the handshake fails or the server does
    /// not answer by `deadline`.
    pub fn handshake(
        mut stream: S,
        credential: &Credential,
        deadline: Instant,
        random: Arc<dyn Random + Send + Sync>,
        clock: Rc<dyn Clock>,
    ) -> Result<Self, ConnectError> {
        let (mut handshake, hello) = ClientHandshake::<query::Limits>::start(
            &credential.private_key,
            &credential.server_key,
            clock.wall(),
            random,
        )?;
        write_by(&mut stream, &hello, deadline, &*clock)
            .map_err(|wait| wait.into_connect_error(false))?;
        let mut chunk = vec![0; READ_CHUNK];
        let mut received_any = false;
        let Established {
            transport,
            limits,
            keys,
            lifetime,
            ..
        } = loop {
            let read = read_by(&mut stream, &mut chunk, deadline, &*clock)
                .map_err(|wait| wait.into_connect_error(received_any))?;
            if read == 0 {
                return Err(if received_any {
                    ConnectError::Truncated
                } else {
                    ConnectError::Closed
                });
            }
            received_any = true;
            handshake.push(&chunk[..read]);
            if let Some(finished) = handshake.finish()? {
                break finished;
            }
        };
        Ok(Self {
            stream,
            transport,
            client: QueryClient::new(limits, keys),
            last_start: lifetime.last_start(clock.now()),
            plain: Vec::new(),
            chunk,
            clock,
        })
    }

    pub fn client(&mut self) -> &mut QueryClient {
        &mut self.client
    }

    /// Returns the time past which a caller should start no request on the
    /// connection: the end of its lifetime, less the margin a request and
    /// its answer need
    /// ([`Lifetime::MARGIN`](taipe_wire::noise::Lifetime::MARGIN)).
    #[must_use]
    pub fn last_start(&self) -> Instant {
        self.last_start
    }

    /// Sends what the client has to send, by `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if sealing or writing fails or `deadline` passes;
    /// the connection is then of no further use.
    pub fn flush(&mut self, deadline: Instant) -> Result<(), Error> {
        self.plain.clear();
        self.client.drain_output(&mut self.plain);
        if self.plain.is_empty() {
            return Ok(());
        }
        let mut sealed = Vec::new();
        self.transport.seal(&self.plain, &mut sealed)?;
        write_by(&mut self.stream, &sealed, deadline, &*self.clock)?;
        Ok(())
    }

    /// Returns the client's next event, reading until one arrives by
    /// `deadline`; `None` once the server's stream ended. What the client
    /// has to send is sent before the first read.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the stream fails, a frame does not open, the
    /// server broke the protocol, its stream was cut short, or `deadline`
    /// passes; the connection is then of no further use.
    pub fn next_event(&mut self, deadline: Instant) -> Result<Option<Event>, Error> {
        let mut unsent = None;
        loop {
            self.plain.clear();
            self.transport.open(&mut self.plain)?;
            self.client.push(&self.plain);
            if let Some(event) = self.client.next_event()? {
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
            let read = match read_by(&mut self.stream, &mut self.chunk, deadline, &*self.clock) {
                Ok(read) => read,
                Err(wait) => return Err(unsent.unwrap_or_else(|| wait.into())),
            };
            if read == 0 {
                if let Some(error) = unsent {
                    return Err(error);
                }
                self.transport.end()?;
                self.client.eof()?;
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

impl Wait {
    fn into_connect_error(self, received_any: bool) -> ConnectError {
        match self {
            Self::Expired if received_any => ConnectError::Truncated,
            Self::Expired => ConnectError::Unanswered,
            Self::Io(error)
                if !received_any
                    && matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                    ) =>
            {
                ConnectError::Closed
            }
            Self::Io(error) => ConnectError::Io(error),
        }
    }
}

/// Returns the time left until `deadline` by `clock`, `None` once it has
/// passed: a socket timeout of zero would mean none at all.
fn left(deadline: Instant, clock: &dyn Clock) -> Option<Duration> {
    deadline
        .checked_duration_since(clock.now())
        .filter(|left| !left.is_zero())
}

fn connect_any(
    addresses: &[SocketAddr],
    deadline: Instant,
    clock: &dyn Clock,
) -> io::Result<TcpStream> {
    let mut last = io::Error::new(io::ErrorKind::InvalidInput, "no address to connect to");
    for address in addresses {
        let Some(left) = left(deadline, clock) else {
            return Err(io::ErrorKind::TimedOut.into());
        };
        match TcpStream::connect_timeout(address, left) {
            Ok(stream) => return Ok(stream),
            Err(error) => last = error,
        }
    }
    Err(last)
}

fn read_by(
    stream: &mut impl Stream,
    buf: &mut [u8],
    deadline: Instant,
    clock: &dyn Clock,
) -> Result<usize, Wait> {
    loop {
        let left = left(deadline, clock).ok_or(Wait::Expired)?;
        stream.set_read_timeout(Some(left)).map_err(Wait::Io)?;
        match stream.read(buf) {
            Ok(read) => return Ok(read),
            Err(error) if waited(&error) => {}
            Err(error) => return Err(Wait::Io(error)),
        }
    }
}

fn write_by(
    stream: &mut impl Stream,
    mut bytes: &[u8],
    deadline: Instant,
    clock: &dyn Clock,
) -> Result<(), Wait> {
    while !bytes.is_empty() {
        let left = left(deadline, clock).ok_or(Wait::Expired)?;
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

/// Returns whether `error` only interrupted a wait: a signal, or a socket
/// timeout, which Linux reports as `EAGAIN` (socket(7)). `ETIMEDOUT` is not
/// one: TCP gave up on the connection (tcp(7)).
fn waited(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
    )
}
