//! A connection against a server made of the wire's own server ends, over
//! TCP on the loopback.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::{TcpListener, TcpStream};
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
const WAIT: Duration = Duration::from_millis(500);

#[derive(Clone, Copy)]
enum Behaviour {
    /// Answers a search for `page` with an empty page, any other with a
    /// failure naming its terms.
    Answer,
    /// Closes the connection as soon as the hello arrives.
    Close,
    /// Sends its hello and closes without an end.
    Cut,
}

fn credential(server_key: [u8; 32]) -> Credential {
    Credential {
        private_key: Zeroizing::new(CLIENT),
        server_key,
    }
}

async fn listen(behaviour: Behaviour) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    compio::runtime::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve(stream, behaviour).await;
    })
    .detach();
    address
}

async fn read(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let BufResult(read, chunk) = stream.read(Vec::with_capacity(1 << 16)).await;
    (read.unwrap() > 0).then_some(chunk)
}

async fn write(stream: &mut TcpStream, bytes: Vec<u8>) {
    let BufResult(written, _) = stream.write_all(bytes).await;
    written.unwrap();
}

async fn send(stream: &mut TcpStream, transport: &mut Transport, server: &mut QueryServer) {
    let mut plain = Vec::new();
    server.drain_output(&mut plain);
    let mut sealed = Vec::new();
    transport.seal(&plain, &mut sealed).unwrap();
    write(stream, sealed).await;
}

/// Serves one connection; a hello it cannot answer leaves it reading and
/// discarding until the client gives up.
async fn serve(mut stream: TcpStream, behaviour: Behaviour) {
    let mut handshake = ServerHandshake::new(query::SERVICE, &ServerKey::new(SERVER.into()));
    loop {
        let Some(chunk) = read(&mut stream).await else {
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
    write(&mut stream, reply).await;
    let mut server = QueryServer::new(query::Hello { max_in_flight: 4 });
    send(&mut stream, &mut transport, &mut server).await;
    if let Behaviour::Cut = behaviour {
        return;
    }
    while !server.is_finished() {
        let Some(chunk) = read(&mut stream).await else {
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
        send(&mut stream, &mut transport, &mut server).await;
    }
}

async fn connect(
    address: SocketAddr,
    server_key: [u8; 32],
) -> Result<Connection<TcpStream, QueryClient>, ConnectError> {
    Connection::connect(
        address,
        query::SERVICE,
        &credential(server_key),
        QueryClient::new(),
        Instant::now() + WAIT,
    )
    .await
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

#[compio::test]
async fn searches_in_turn_and_ends() {
    let address = listen(Behaviour::Answer).await;
    let mut connection = connect(address, PublicKey::of(&SERVER).0).await.unwrap();
    assert!(matches!(
        connection.next_event().await.unwrap(),
        Some(Event::Hello(_))
    ));

    connection.protocol().search(&search("page")).unwrap();
    let Some(Event::Search {
        id: 0,
        answer: Ok(page),
    }) = connection.next_event().await.unwrap()
    else {
        panic!("no page");
    };
    assert_eq!(page.at, Lsn(3));

    connection.protocol().search(&search("other")).unwrap();
    assert_eq!(
        connection.next_event().await.unwrap(),
        Some(Event::Search {
            id: 1,
            answer: Err(Failure::Invalid("other".to_owned())),
        })
    );

    connection.protocol().finish();
    assert_eq!(
        connection.next_event().await.unwrap(),
        Some(Event::End(Reason::Done))
    );
    assert_eq!(connection.next_event().await.unwrap(), None);
}

#[compio::test]
async fn a_server_that_does_not_know_the_pinned_key_stays_silent_until_the_deadline() {
    let address = listen(Behaviour::Answer).await;
    let started = Instant::now();
    let error = connect(address, PublicKey::of(&[9; 32]).0)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Unanswered), "{error}");
    assert!(error.is_silence());
    assert!(started.elapsed() >= WAIT);
    assert!(started.elapsed() < WAIT * 4);
}

#[compio::test]
async fn a_server_that_closes_before_answering_is_silence() {
    let address = listen(Behaviour::Close).await;
    let error = connect(address, PublicKey::of(&SERVER).0)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Closed), "{error}");
    assert!(error.is_silence());
}

#[compio::test]
async fn nothing_listening_is_a_failure_to_connect() {
    let address = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let error = connect(address, PublicKey::of(&SERVER).0)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, ConnectError::Connect(_)), "{error}");
    assert!(!error.is_silence());
}

#[compio::test]
async fn a_stream_without_an_end_is_truncated() {
    let address = listen(Behaviour::Cut).await;
    let mut connection = connect(address, PublicKey::of(&SERVER).0).await.unwrap();
    assert!(matches!(
        connection.next_event().await.unwrap(),
        Some(Event::Hello(_))
    ));
    assert!(matches!(
        connection.next_event().await,
        Err(Error::Protocol(query::Error::Truncated))
    ));
}
