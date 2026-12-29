//! A connection against a query listener made of the wire's own server
//! ends, mostly over in-process streams.

use std::cell::Cell;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant, SystemClock};

use taipe_client::testing::{self, Request, Server};
use taipe_client::{
    ConnectError, Connection, Credential, Error, Stream, connect_unix_without_waiting,
};
use taipe_core::log::TopicId;
use taipe_core::registry::PublicKey;
use taipe_core::search::{Page, Query};
use taipe_wire::auth::ResponseKey;
use taipe_wire::message::write_encoded;
use taipe_wire::noise::{HandshakeError, Lifetime, ServerKey};
use taipe_wire::query::{self, Event, Failure, QueryServer, Reason, SearchArgs, SendError};
use zeroize::Zeroizing;

const TOPIC: TopicId = TopicId([6; 16]);

const SERVER: [u8; 32] = [42; 32];
const CLIENT: [u8; 32] = [7; 32];
/// Long enough that no answer the tests expect can miss it.
const ANSWERED: Duration = Duration::from_secs(10);
/// What the tests that wait out a deadline wait.
const UNANSWERED: Duration = Duration::from_millis(200);

fn key() -> ServerKey {
    ServerKey::new(SERVER.into())
}

fn credential(server_key: [u8; 32]) -> Credential {
    Credential {
        private_key: Zeroizing::new(CLIENT),
        server_key,
    }
}

/// Answers a search for `page` with an empty page, any other with a failure
/// naming its terms.
fn answer(request: Request, queries: &mut QueryServer) {
    let Request::Search { search, reply, .. } = request else {
        panic!("only searches are sent");
    };
    let answer = if search.query.terms == ["page"] {
        Ok(Page {
            hits: Vec::new(),
            next: None,
        })
    } else {
        Err(Failure::Invalid(search.query.terms.join(" ")))
    };
    reply.search(queries, answer);
}

/// Returns the client's end of a stream that `serve` serves on a thread of
/// its own.
fn pair(serve: impl FnOnce(UnixStream) + Send + 'static) -> UnixStream {
    let (ours, theirs) = UnixStream::pair().unwrap();
    thread::spawn(move || serve(theirs));
    ours
}

/// Accepts one TCP connection on the loopback and serves it with `serve`.
fn listen(serve: impl FnOnce(std::net::TcpStream) + Send + 'static) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || serve(listener.accept().unwrap().0));
    address
}

/// Binds a Unix socket at `path` that listens with a backlog of none and
/// accepts nothing, and fills that backlog with one connection, which it
/// returns with the listener.
fn full(path: &Path) -> (rustix::fd::OwnedFd, UnixStream) {
    use rustix::net::{AddressFamily, SocketAddrUnix, SocketType, bind, listen, socket};

    let listener = socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
    bind(&listener, &SocketAddrUnix::new(path).unwrap()).unwrap();
    listen(&listener, 0).unwrap();
    let queued = connect_unix_without_waiting(path).unwrap();
    (listener, queued)
}

/// Runs `connect` on a thread of its own, failing the test rather than
/// hanging it if the connect never returns.
fn bounded<T: Send + 'static>(connect: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, finished) = mpsc::channel();
    thread::spawn(move || done.send(connect()));
    finished
        .recv_timeout(ANSWERED)
        .expect("the connect returned")
}

fn answering(stream: impl Read + Write) {
    testing::serve(stream, &key(), answer);
}

fn shake(
    stream: UnixStream,
    server_key: [u8; 32],
    deadline: Instant,
) -> Result<Connection<UnixStream>, ConnectError> {
    Connection::handshake(
        stream,
        &credential(server_key),
        deadline,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
}

fn connected(serve: impl FnOnce(UnixStream) + Send + 'static) -> Connection<UnixStream> {
    shake(
        pair(serve),
        PublicKey::of(&SERVER).0,
        SystemClock.now() + ANSWERED,
    )
    .unwrap()
}

fn search(term: &str) -> SearchArgs {
    SearchArgs {
        query: Query {
            terms: vec![term.to_owned()],
            ..Query::default()
        },
    }
}

#[test]
fn searches_in_turn_and_ends() {
    let mut connection = connected(answering);
    let deadline = SystemClock.now() + ANSWERED;

    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    let Some(Event::Search {
        id: 0,
        answer: Ok(page),
    }) = connection.next_event(deadline).unwrap()
    else {
        panic!("no page");
    };
    assert_eq!(
        page,
        Page {
            hits: Vec::new(),
            next: None
        }
    );

    connection
        .client()
        .search(Some(TOPIC), &search("other"))
        .unwrap();
    assert_eq!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Search {
            id: 1,
            answer: Err(Failure::Invalid("other".to_owned())),
        })
    );

    connection.client().finish();
    assert_eq!(
        connection.next_event(deadline).unwrap(),
        Some(Event::End(Reason::Done))
    );
    assert_eq!(connection.next_event(deadline).unwrap(), None);
}

#[test]
fn the_last_start_is_the_margin_before_the_end_of_the_lifetime_its_reply_carried() {
    let before = SystemClock.now();
    let connection = connected(answering);
    let after = SystemClock.now();
    let lasting = Duration::from_nanos(testing::LIFETIME)
        .checked_sub(Lifetime::MARGIN)
        .unwrap();
    let last_start = connection.last_start();
    assert!(
        before + lasting <= last_start && last_start <= after + lasting,
        "{:?}",
        last_start - before
    );
}

#[test]
fn a_connection_sends_no_more_requests_at_once_than_its_reply_allows() {
    let mut connection = connected(answering);
    for _ in 0..4 {
        connection
            .client()
            .search(Some(TOPIC), &search("page"))
            .unwrap();
    }
    assert!(matches!(
        connection.client().search(Some(TOPIC), &search("page")),
        Err(SendError::NotReady)
    ));
}

#[test]
fn connects_over_tcp() {
    let deadline = SystemClock.now() + ANSWERED;
    let mut connection = Connection::connect(
        &[listen(answering)],
        &credential(PublicKey::of(&SERVER).0),
        deadline,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .unwrap();
    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    assert!(matches!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Search { answer: Ok(_), .. })
    ));
}

#[test]
fn no_address_is_a_failure_to_connect() {
    let error = Connection::connect(
        &[],
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now() + ANSWERED,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Connect(_)), "{error}");
}

#[test]
fn a_server_that_does_not_know_the_pinned_key_stays_silent_until_the_deadline() {
    let deadline = SystemClock.now() + UNANSWERED;
    let error = shake(pair(answering), PublicKey::of(&[9; 32]).0, deadline)
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Unanswered), "{error}");
    assert!(SystemClock.now() >= deadline);
}

#[test]
fn a_reply_announcing_no_room_for_a_request_fails_the_handshake() {
    let empty = |mut stream: UnixStream| {
        let answered =
            testing::hello_announcing(&mut stream, &key(), &query::Limits { max_in_flight: 0 })
                .unwrap();
        stream.write_all(&answered.reply).unwrap();
    };
    let error = shake(
        pair(empty),
        PublicKey::of(&SERVER).0,
        SystemClock.now() + ANSWERED,
    )
    .err()
    .unwrap();
    assert!(
        matches!(error, ConnectError::Handshake(HandshakeError::Malformed)),
        "{error}"
    );
}

#[test]
fn a_server_that_closes_before_answering_is_closed() {
    let closing = |mut stream: UnixStream| {
        testing::hello(&mut stream, &key());
    };
    let error = shake(
        pair(closing),
        PublicKey::of(&SERVER).0,
        SystemClock.now() + ANSWERED,
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Closed), "{error}");
}

#[test]
fn a_connection_closed_after_partial_reply_bytes_is_truncated() {
    let partial = |mut stream: UnixStream| {
        let answered = testing::hello(&mut stream, &key()).unwrap();
        stream.write_all(&answered.reply[..10]).unwrap();
    };
    let error = shake(
        pair(partial),
        PublicKey::of(&SERVER).0,
        SystemClock.now() + ANSWERED,
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Truncated), "{error}");
}

#[test]
fn a_connection_timing_out_after_partial_reply_bytes_is_truncated() {
    struct ManualClock(Rc<Cell<Instant>>);

    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.0.get()
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::from_second(1_700_000_000).unwrap()
        }
    }

    struct StallingStream {
        now: Rc<Cell<Instant>>,
        deadline: Instant,
        sent_partial: bool,
    }

    impl Read for StallingStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if !self.sent_partial {
                self.sent_partial = true;
                let partial = [0x5a; 10];
                buf[..partial.len()].copy_from_slice(&partial);
                return Ok(partial.len());
            }
            self.now.set(self.deadline);
            Err(io::ErrorKind::WouldBlock.into())
        }
    }

    impl Write for StallingStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Stream for StallingStream {
        fn set_read_timeout(&self, _: Option<Duration>) -> io::Result<()> {
            Ok(())
        }

        fn set_write_timeout(&self, _: Option<Duration>) -> io::Result<()> {
            Ok(())
        }
    }

    let now = Rc::new(Cell::new(Instant::from_nanos(1_000)));
    let deadline = now.get() + Duration::from_secs(10);
    let stream = StallingStream {
        now: Rc::clone(&now),
        deadline,
        sent_partial: false,
    };
    let error = Connection::handshake(
        stream,
        &credential(PublicKey::of(&SERVER).0),
        deadline,
        Arc::new(taipe_wire::OsRandom),
        Rc::new(ManualClock(Rc::clone(&now))),
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Truncated), "{error}");
    assert_eq!(now.get(), deadline);
}

struct FaultStream {
    write_error: Option<io::ErrorKind>,
    partial_reply: &'static [u8],
    read_error: Option<io::ErrorKind>,
}

impl Read for FaultStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !self.partial_reply.is_empty() {
            let take = buf.len().min(self.partial_reply.len());
            buf[..take].copy_from_slice(&self.partial_reply[..take]);
            self.partial_reply = &self.partial_reply[take..];
            return Ok(take);
        }
        match self.read_error {
            Some(kind) => Err(kind.into()),
            None => Ok(0),
        }
    }
}

impl Write for FaultStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.write_error {
            Some(kind) => Err(kind.into()),
            None => Ok(buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Stream for FaultStream {
    fn set_read_timeout(&self, _: Option<Duration>) -> io::Result<()> {
        Ok(())
    }

    fn set_write_timeout(&self, _: Option<Duration>) -> io::Result<()> {
        Ok(())
    }
}

impl FaultStream {
    fn handshake(self) -> ConnectError {
        Connection::handshake(
            self,
            &credential(PublicKey::of(&SERVER).0),
            SystemClock.now() + ANSWERED,
            Arc::new(taipe_wire::OsRandom),
            Rc::new(SystemClock),
        )
        .err()
        .unwrap()
    }
}

#[test]
fn a_reset_or_broken_pipe_before_any_reply_byte_is_closed() {
    for (label, write_error, read_error) in [
        ("read reset", None, Some(io::ErrorKind::ConnectionReset)),
        ("read broken pipe", None, Some(io::ErrorKind::BrokenPipe)),
        ("write broken pipe", Some(io::ErrorKind::BrokenPipe), None),
        ("write reset", Some(io::ErrorKind::ConnectionReset), None),
    ] {
        let error = FaultStream {
            write_error,
            partial_reply: &[],
            read_error,
        }
        .handshake();
        assert!(matches!(error, ConnectError::Closed), "{label}: {error}");
    }
}

#[test]
fn a_reset_or_broken_pipe_after_partial_reply_bytes_is_io_error() {
    for kind in [io::ErrorKind::ConnectionReset, io::ErrorKind::BrokenPipe] {
        let error = FaultStream {
            write_error: None,
            partial_reply: &[0x5a; 10],
            read_error: Some(kind),
        }
        .handshake();
        let ConnectError::Io(cause) = &error else {
            panic!("{kind:?}: {error}");
        };
        assert_eq!(cause.kind(), kind, "{error}");
    }
}

#[test]
fn a_non_close_io_error_before_any_reply_byte_stays_io_error() {
    for (label, write_error, read_error) in [
        ("write timed out", Some(io::ErrorKind::TimedOut), None),
        ("read timed out", None, Some(io::ErrorKind::TimedOut)),
    ] {
        let error = FaultStream {
            write_error,
            partial_reply: &[],
            read_error,
        }
        .handshake();
        let ConnectError::Io(cause) = &error else {
            panic!("{label}: {error}");
        };
        assert_eq!(cause.kind(), io::ErrorKind::TimedOut, "{label}: {error}");
    }
}

#[test]
fn a_peer_that_drops_an_unread_hello_is_closed() {
    let address = listen(|stream| {
        let mut byte = [0; 1];
        let _ = stream.peek(&mut byte);
    });
    let error = Connection::connect(
        &[address],
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now() + ANSWERED,
        Arc::new(taipe_wire::OsRandom),
        Rc::new(SystemClock),
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Closed), "tcp: {error}");

    let (ours, theirs) = UnixStream::pair().unwrap();
    drop(theirs);
    let error = shake(ours, PublicKey::of(&SERVER).0, SystemClock.now() + ANSWERED)
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Closed), "unix: {error}");
}

#[test]
fn an_answer_that_does_not_come_expires_at_the_deadline() {
    let mut connection = connected(|mut stream| {
        if let Some(handshake) = testing::hello(&mut stream, &key()) {
            Server::accept(stream, handshake).drain();
        }
    });
    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    let deadline = SystemClock.now() + UNANSWERED;
    assert!(matches!(
        connection.next_event(deadline),
        Err(Error::Expired)
    ));
    assert!(SystemClock.now() >= deadline);
}

#[test]
fn a_stream_without_an_end_is_truncated() {
    let mut connection = connected(|mut stream| {
        if let Some(handshake) = testing::hello(&mut stream, &key()) {
            drop(Server::accept(stream, handshake));
        }
    });
    assert!(matches!(
        connection.next_event(SystemClock.now() + ANSWERED),
        Err(Error::Query(query::Error::Truncated))
    ));
}

/// Serves a connection that sends its reply, then, once `go` says the
/// client has it, ends with `BUSY` and closes, as at a cap on connections,
/// and says so on `closed`.
fn refusing<S: Read + Write + Send + 'static>(
    go: mpsc::Receiver<()>,
    closed: mpsc::Sender<()>,
) -> impl FnOnce(S) + Send + 'static {
    move |mut stream| {
        let handshake = testing::hello(&mut stream, &key()).unwrap();
        let mut server = Server::accept(stream, handshake);
        go.recv().unwrap();
        server.queries.close(Reason::Busy {
            retry_after_ms: 5000,
        });
        server.flush().unwrap();
        drop(server);
        closed.send(()).unwrap();
    }
}

/// Sends a search on a connection whose server already ended and closed it,
/// and checks that the server's `End` still explains why.
fn refused<S: taipe_client::Stream>(
    mut connection: Connection<S>,
    go: &mpsc::Sender<()>,
    closed: &mpsc::Receiver<()>,
) {
    go.send(()).unwrap();
    closed.recv().unwrap();
    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    assert_eq!(
        connection.next_event(SystemClock.now() + ANSWERED).unwrap(),
        Some(Event::End(Reason::Busy {
            retry_after_ms: 5000
        }))
    );
}

#[test]
fn an_end_sent_before_the_request_explains_the_close() {
    let (go, going) = mpsc::channel();
    let (closing, closed) = mpsc::channel();
    let stream = pair(refusing(going, closing));
    let connection = shake(
        stream,
        PublicKey::of(&SERVER).0,
        SystemClock.now() + ANSWERED,
    )
    .unwrap();
    refused(connection, &go, &closed);
}

/// Over TCP the write after the server closed succeeds, into the kernel's
/// buffer, and the server's reset comes after: the `End` is still read
/// first.
#[test]
fn an_end_sent_before_the_request_explains_the_close_over_tcp() {
    let (go, going) = mpsc::channel();
    let (closing, closed) = mpsc::channel();
    let address = listen(refusing(going, closing));
    let connection = Connection::connect(
        &[address],
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now() + ANSWERED,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .unwrap();
    refused(connection, &go, &closed);
}

#[test]
fn a_response_without_its_mac_fails_the_connection() {
    let mut connection = connected(|mut stream| {
        let Some(handshake) = testing::hello(&mut stream, &key()) else {
            return;
        };
        let (mut transport, reply) = handshake.into_parts(std::rc::Rc::new(taipe_wire::OsRandom));
        stream.write_all(&reply).unwrap();
        let stale = query::Answer::Stale(None)
            .authenticate(&ResponseKey::new([0; ResponseKey::LEN].into()), 0, &[0; 32])
            .unwrap();
        let mut plain = Vec::new();
        write_encoded(&mut plain, stale.message()).unwrap();
        let mut queries = QueryServer::new(testing::LIMITS);
        queries.close(Reason::Done);
        queries.drain_output(&mut plain);
        let mut sealed = Vec::new();
        transport.seal(&plain, &mut sealed).unwrap();
        stream.write_all(&sealed).unwrap();
        let mut chunk = [0; 1024];
        while stream.read(&mut chunk).is_ok_and(|read| read > 0) {}
    });
    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    let error = connection
        .next_event(SystemClock.now() + ANSWERED)
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Query(query::Error::Violation(query::Violation::MacExpected))
        ),
        "{error}"
    );
}

#[test]
fn connects_through_a_unix_socket_forwarded_to_the_listener() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("query.sock");
    testing::forward(&path, listen(answering));
    let deadline = SystemClock.now() + ANSWERED;
    let mut connection = Connection::connect_unix(
        &path,
        &credential(PublicKey::of(&SERVER).0),
        deadline,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .unwrap();
    connection
        .client()
        .search(Some(TOPIC), &search("page"))
        .unwrap();
    assert!(matches!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Search { answer: Ok(_), .. })
    ));
}

#[test]
fn a_missing_unix_socket_is_a_failure_to_connect() {
    let dir = tempfile::tempdir().unwrap();
    let error = Connection::connect_unix(
        &dir.path().join("missing.sock"),
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now() + ANSWERED,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .err()
    .unwrap();
    let ConnectError::Connect(cause) = &error else {
        panic!("{error}");
    };
    assert_eq!(cause.kind(), io::ErrorKind::NotFound);
}

/// Returns a path in `dir` longer than a Unix socket address holds
/// (unix(7): `sun_path` is 108 bytes).
fn too_long(dir: &Path) -> std::path::PathBuf {
    dir.join("s".repeat(108))
}

#[test]
fn a_unix_socket_path_too_long_for_an_address_is_a_failure_to_connect() {
    let dir = tempfile::tempdir().unwrap();
    let error = Connection::connect_unix(
        &too_long(dir.path()),
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now() + ANSWERED,
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .err()
    .unwrap();
    let ConnectError::Connect(cause) = &error else {
        panic!("{error}");
    };
    assert_eq!(
        cause.raw_os_error(),
        Some(rustix::io::Errno::NAMETOOLONG.raw_os_error()),
        "{cause}"
    );
}

#[test]
fn a_connect_without_waiting_to_a_path_too_long_for_an_address_fails() {
    let dir = tempfile::tempdir().unwrap();
    let error = connect_unix_without_waiting(&too_long(dir.path())).unwrap_err();
    assert_eq!(
        error.raw_os_error(),
        Some(rustix::io::Errno::NAMETOOLONG.raw_os_error()),
        "{error}"
    );
}

#[test]
fn a_connect_without_waiting_to_a_full_backlog_fails_as_it_would_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full.sock");
    let _full = full(&path);
    let error = bounded(move || connect_unix_without_waiting(&path)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}");
}

#[test]
fn a_connect_without_waiting_returns_a_stream_that_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("query.sock");
    let _listener = UnixListener::bind(&path).unwrap();
    let stream = connect_unix_without_waiting(&path).unwrap();
    let flags = rustix::fs::fcntl_getfl(&stream).unwrap();
    assert!(!flags.contains(rustix::fs::OFlags::NONBLOCK), "{flags:?}");
}

#[test]
fn a_query_connect_to_a_full_backlog_is_a_failure_to_connect() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full.sock");
    let _full = full(&path);
    let error = bounded(move || {
        Connection::connect_unix(
            &path,
            &credential(PublicKey::of(&SERVER).0),
            SystemClock.now() + UNANSWERED,
            std::sync::Arc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        )
        .err()
        .unwrap()
        .to_string()
    });
    assert!(error.starts_with("cannot connect"), "{error}");
}

#[test]
fn a_unix_connect_past_its_deadline_is_not_tried() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("query.sock");
    let _listener = UnixListener::bind(&path).unwrap();
    let error = Connection::connect_unix(
        &path,
        &credential(PublicKey::of(&SERVER).0),
        SystemClock.now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
        std::rc::Rc::new(taipe_core::clock::SystemClock),
    )
    .err()
    .unwrap();
    let ConnectError::Connect(cause) = &error else {
        panic!("{error}");
    };
    assert_eq!(cause.kind(), io::ErrorKind::TimedOut);
}
