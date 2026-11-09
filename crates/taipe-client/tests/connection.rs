//! A connection against a server made of the wire's own server ends, over
//! TCP on the loopback.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::net::UnixStream;
use std::thread;
use std::time::{Duration, Instant};

use taipe_client::{ConnectError, Connection, Credential, Error};
use taipe_core::log::Lsn;
use taipe_core::registry::PublicKey;
use taipe_core::search::{Page, Query};
use taipe_wire::noise::{Hello, ServerHandshake, ServerKey, Transport};
use taipe_wire::query::{
    self, CursorBytes, Event, Failure, QueryClient, QueryServer, Reason, Request, SearchArgs,
};
use zeroize::Zeroizing;

const SERVER: [u8; 32] = [42; 32];
const CLIENT: [u8; 32] = [7; 32];
const WAIT: Duration = Duration::from_millis(200);

#[derive(Clone, Copy)]
enum Behaviour {
    /// Answers a search for `page` with an empty page, any other with a
    /// failure naming its terms.
    Answer,
    /// Sends its hello, then reads and answers nothing.
    Ignore,
    /// Closes the connection as soon as the hello arrives.
    Close,
    /// Sends its hello and closes without an end.
    Cut,
    /// Sends its hello and its end at once, then closes, as at a cap on
    /// connections.
    Refuse,
}

fn credential(server_key: [u8; 32]) -> Credential {
    Credential {
        private_key: Zeroizing::new(CLIENT),
        server_key,
    }
}

fn listen(behaviour: Behaviour) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        serve(stream, behaviour);
    });
    address
}

/// Returns the client's end of a stream that `behaviour` serves, with no
/// network between them.
fn pair(behaviour: Behaviour) -> UnixStream {
    let (ours, theirs) = UnixStream::pair().unwrap();
    thread::spawn(move || serve(theirs, behaviour));
    ours
}

fn read(stream: &mut impl Read) -> Option<Vec<u8>> {
    let mut chunk = vec![0; 1 << 16];
    let read = stream.read(&mut chunk).ok()?;
    chunk.truncate(read);
    (read > 0).then_some(chunk)
}

fn send(stream: &mut impl Write, transport: &mut Transport, server: &mut QueryServer) {
    let mut plain = Vec::new();
    server.drain_output(&mut plain);
    let mut sealed = Vec::new();
    transport.seal(&plain, &mut sealed).unwrap();
    stream.write_all(&sealed).unwrap();
}

/// Serves one connection; a hello it cannot answer leaves it reading and
/// discarding until the client gives up.
fn serve(mut stream: impl Read + Write, behaviour: Behaviour) {
    let mut handshake = ServerHandshake::new(query::SERVICE, &ServerKey::new(SERVER.into()));
    loop {
        let Some(chunk) = read(&mut stream) else {
            return;
        };
        handshake.push(&chunk);
        if let Hello::Arrived { .. } = handshake.hello() {
            break;
        }
    }
    if let Behaviour::Close = behaviour {
        return;
    }
    let (mut transport, reply) = handshake.accept().unwrap();
    stream.write_all(&reply).unwrap();
    let mut server = QueryServer::new(query::Hello { max_in_flight: 4 });
    if let Behaviour::Refuse = behaviour {
        server.close(Reason::Busy {
            retry_after_ms: 5000,
        });
    }
    send(&mut stream, &mut transport, &mut server);
    match behaviour {
        Behaviour::Cut | Behaviour::Refuse => return,
        Behaviour::Ignore => while read(&mut stream).is_some() {},
        Behaviour::Answer | Behaviour::Close => {}
    }
    while !server.is_finished() {
        let Some(chunk) = read(&mut stream) else {
            return;
        };
        transport.push(&chunk);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        server.push(&plain);
        while let Some(request) = server.next_request().unwrap() {
            let Request::Search { search, reply } = request else {
                panic!("only searches are sent");
            };
            let answer = if search.query.terms == ["page"] {
                Ok(Page {
                    hits: Vec::new(),
                    at: Lsn(3),
                    next: None,
                    ignored: Vec::new(),
                })
            } else {
                Err(Failure::Invalid(search.query.terms.join(" ")))
            };
            server.answer_search(reply, answer);
        }
        send(&mut stream, &mut transport, &mut server);
    }
}

fn shake(
    behaviour: Behaviour,
    server_key: [u8; 32],
    deadline: Instant,
) -> Result<Connection<UnixStream, QueryClient>, ConnectError> {
    Connection::handshake(
        pair(behaviour),
        query::SERVICE,
        &credential(server_key),
        QueryClient::new(),
        deadline,
    )
}

fn connected(behaviour: Behaviour) -> Connection<UnixStream, QueryClient> {
    let deadline = Instant::now() + WAIT;
    let mut connection = shake(behaviour, PublicKey::of(&SERVER).0, deadline).unwrap();
    assert!(matches!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Hello(_))
    ));
    connection
}

fn search(term: &str) -> SearchArgs<CursorBytes> {
    SearchArgs {
        query: Query {
            terms: vec![term.to_owned()],
            ..Query::default()
        },
        budget: None,
    }
}

#[test]
fn searches_in_turn_and_ends() {
    let mut connection = connected(Behaviour::Answer);
    let deadline = Instant::now() + WAIT;

    connection.protocol().search(&search("page")).unwrap();
    let Some(Event::Search {
        id: 0,
        answer: Ok(page),
    }) = connection.next_event(deadline).unwrap()
    else {
        panic!("no page");
    };
    assert_eq!(page.at, Lsn(3));

    connection.protocol().search(&search("other")).unwrap();
    assert_eq!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Search {
            id: 1,
            answer: Err(Failure::Invalid("other".to_owned())),
        })
    );

    connection.protocol().finish();
    assert_eq!(
        connection.next_event(deadline).unwrap(),
        Some(Event::End(Reason::Done))
    );
    assert_eq!(connection.next_event(deadline).unwrap(), None);
}

#[test]
fn connects_over_tcp() {
    let deadline = Instant::now() + WAIT;
    let mut connection = Connection::connect(
        &[listen(Behaviour::Answer)],
        query::SERVICE,
        &credential(PublicKey::of(&SERVER).0),
        QueryClient::new(),
        deadline,
    )
    .unwrap();
    assert!(matches!(
        connection.next_event(deadline).unwrap(),
        Some(Event::Hello(_))
    ));
}

#[test]
fn no_address_is_a_failure_to_connect() {
    let error = Connection::connect(
        &[],
        query::SERVICE,
        &credential(PublicKey::of(&SERVER).0),
        QueryClient::new(),
        Instant::now() + WAIT,
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Connect(_)), "{error}");
    assert!(!error.is_silence());
}

#[test]
fn a_server_that_does_not_know_the_pinned_key_stays_silent_until_the_deadline() {
    let deadline = Instant::now() + WAIT;
    let error = shake(Behaviour::Answer, PublicKey::of(&[9; 32]).0, deadline)
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Unanswered), "{error}");
    assert!(error.is_silence());
    assert!(Instant::now() >= deadline);
}

#[test]
fn a_server_that_closes_before_answering_is_silence() {
    let error = shake(
        Behaviour::Close,
        PublicKey::of(&SERVER).0,
        Instant::now() + WAIT,
    )
    .err()
    .unwrap();
    assert!(matches!(error, ConnectError::Closed), "{error}");
    assert!(error.is_silence());
}

#[test]
fn an_answer_that_does_not_come_expires_at_the_deadline() {
    let mut connection = connected(Behaviour::Ignore);
    connection.protocol().search(&search("page")).unwrap();
    let deadline = Instant::now() + WAIT;
    assert!(matches!(
        connection.next_event(deadline),
        Err(Error::Expired)
    ));
    assert!(Instant::now() >= deadline);
}

#[test]
fn a_stream_without_an_end_is_truncated() {
    let mut connection = connected(Behaviour::Cut);
    assert!(matches!(
        connection.next_event(Instant::now() + WAIT),
        Err(Error::Protocol(query::Error::Truncated))
    ));
}

#[test]
fn an_end_sent_before_the_request_is_read_explains_the_close() {
    let mut connection = connected(Behaviour::Refuse);
    connection.protocol().search(&search("page")).unwrap();
    assert_eq!(
        connection.next_event(Instant::now() + WAIT).unwrap(),
        Some(Event::End(Reason::Busy {
            retry_after_ms: 5000
        }))
    );
}
