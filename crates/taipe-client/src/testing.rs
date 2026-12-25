//! A query listener made of the wire's own server ends, for testing
//! clients without a server, and a forwarder to reach a listener through a
//! Unix socket.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::thread;

use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::TopicPage;
use taipe_core::search::{Ambiguous, Page, Shown};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, VoucherKey, WorkerKeys,
};
use taipe_wire::noise::{
    Answer, HASH_LEN, HelloReader, ServerKey, ServerKeys, StartNonce, Transport,
};
use taipe_wire::query::{
    self, Failure, ListArgs, QueryServer, SearchArgs, ShowArgs, Unauthenticated,
};
use taipe_wire::{OsRandom, Random};
use zeroize::Zeroizing;

/// Takes one connection on a Unix socket bound at `path` and forwards it,
/// both ways, to the TCP `listener`, as a forwarder the operator runs
/// would.
///
/// # Panics
///
/// Panics, on its own thread past the bind, if the socket cannot be bound,
/// accept or the listener cannot be reached.
pub fn forward(path: &Path, listener: SocketAddr) {
    let socket = UnixListener::bind(path).unwrap();
    thread::spawn(move || {
        let (client, _) = socket.accept().unwrap();
        let server = TcpStream::connect(listener).unwrap();
        let (mut client_in, mut server_out) =
            (client.try_clone().unwrap(), server.try_clone().unwrap());
        thread::spawn(move || {
            let _ = io::copy(&mut client_in, &mut server_out);
            let _ = server_out.shutdown(Shutdown::Write);
        });
        let (mut server_in, mut client_out) = (server, client);
        let _ = io::copy(&mut server_in, &mut client_out);
        let _ = client_out.shutdown(Shutdown::Write);
    });
}

/// The limits [`hello`]'s reply announces: 4 requests in flight.
pub const LIMITS: query::Limits = query::Limits { max_in_flight: 4 };

/// The lifetime each reply announces, in nanoseconds: half an hour.
pub const LIFETIME: u64 = 30 * 60 * 1_000_000_000;

/// The topic a search or a show naming none runs on.
pub const ONLY_ALLOWED: TopicId = TopicId([0xa1; 16]);

/// The id every connection gets.
const CONNECTION: ConnectionId = ConnectionId([1; ConnectionId::LEN]);

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([9; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]))
}

/// A request a client sent, as the query worker reads it, with the topic a
/// search or a show names, `None` if it names none.
#[derive(Debug)]
pub enum Request {
    List {
        list: ListArgs,
        reply: Reply,
    },
    Search {
        topic: Option<TopicId>,
        search: Box<SearchArgs>,
        reply: Reply,
    },
    Show {
        topic: Option<TopicId>,
        show: ShowArgs,
        reply: Reply,
    },
}

/// What answers one request as its worker and its front do.
#[must_use]
#[derive(Debug)]
pub struct Reply {
    wire: query::Reply,
    id: u64,
    hash: [u8; HASH_LEN],
}

impl Reply {
    /// Answers the search on `server` with `answer`.
    pub fn search(self, server: &mut QueryServer, answer: Result<Page, Failure>) {
        self.answer(server, answer.map(query::Answer::Search));
    }

    /// Answers the show on `server` with `answer`.
    pub fn show(self, server: &mut QueryServer, answer: Result<Shown, Failure>) {
        self.answer(server, answer.map(query::Answer::Show));
    }

    /// Answers the list on `server` with `answer`.
    pub fn list(self, server: &mut QueryServer, answer: Result<TopicPage, Failure>) {
        self.answer(server, answer.map(query::Answer::List));
    }

    /// Answers on `server` with `answer`, MAC'd under the connection's
    /// response key unless it is a failure sent without a `Mac`.
    ///
    /// # Panics
    ///
    /// Panics for [`Failure::Unsupported`], [`Failure::Unspecified`] and an
    /// ambiguous failure without its input, which no worker answers with.
    fn answer(self, server: &mut QueryServer, answer: Result<query::Answer, Failure>) {
        let answer = match answer {
            Ok(answer) => answer,
            Err(Failure::Denied) => query::Answer::Denied,
            Err(Failure::Invalid(detail)) => query::Answer::Invalid(detail),
            Err(Failure::NotIndexed) => query::Answer::NotIndexed,
            Err(Failure::Stale(input)) => query::Answer::Stale(input),
            Err(Failure::Ambiguous {
                input: Some(input),
                candidates,
                more,
            }) => query::Answer::Ambiguous(Ambiguous {
                input,
                candidates,
                more,
            }),
            Err(Failure::Unavailable) => {
                return server.fail(self.wire, Unauthenticated::Unavailable);
            }
            Err(Failure::Deadline) => return server.fail(self.wire, Unauthenticated::Deadline),
            Err(Failure::Busy { retry_after_ms }) => {
                return server.fail(self.wire, Unauthenticated::Busy { retry_after_ms });
            }
            Err(
                failure @ (Failure::Unsupported
                | Failure::Unspecified
                | Failure::Ambiguous { input: None, .. }),
            ) => {
                panic!("no worker answers {failure:?}")
            }
        };
        let key = root().response_key(CONNECTION);
        let answer = answer
            .authenticate(&key, self.id, &self.hash)
            .expect("an answer that fits a message");
        server.answer(self.wire, answer);
    }
}

/// Reads `request`, as a query front hands it out, as the query worker
/// does, with a voucher it issues itself: on the topic it names, or on
/// [`ONLY_ALLOWED`] if it names none.
///
/// # Panics
///
/// Panics if the request fails the worker's checks, or if it is not one it
/// can answer as asked.
#[must_use]
pub fn open(request: query::Request) -> Request {
    let keys = WorkerKeys::new(voucher_key(), root());
    let (id, hash) = (request.sent().id, request.sent().hash);
    let issue = |topic: Option<TopicId>, method| {
        let voucher = voucher_key().issue(Authorized {
            connection: CONNECTION,
            identity: IdentityId([0; 16]),
            topic: topic.unwrap_or(ONLY_ALLOWED),
            named: topic.is_some(),
            method,
            id,
            hash,
            expiry: u64::MAX,
        });
        (topic, voucher)
    };
    match request {
        query::Request::Search { sent, topic, reply } => {
            let (topic, voucher) = issue(topic, sent.method);
            let search = query::open_search(&keys, &Forwarded::new(voucher, sent), 0)
                .expect("a request its client sent")
                .expect("a search the worker can run");
            Request::Search {
                topic,
                search: Box::new(search),
                reply: Reply {
                    wire: reply,
                    id,
                    hash,
                },
            }
        }
        query::Request::Show { sent, topic, reply } => {
            let (topic, voucher) = issue(topic, sent.method);
            let show = query::open_show(&keys, &Forwarded::new(voucher, sent), 0)
                .expect("a request its client sent")
                .expect("a show the worker can run");
            Request::Show {
                topic,
                show,
                reply: Reply {
                    wire: reply,
                    id,
                    hash,
                },
            }
        }
        query::Request::List { sent, reply } => {
            let (_, _, list) = ListArgs::read(&sent.bytes).expect("a list request");
            let voucher = voucher_key().list(CONNECTION, id, hash, u64::MAX, TopicPage::default());
            query::open_list(&keys, &Forwarded::new(voucher, sent), 0)
                .expect("a request its client sent");
            Request::List {
                list: list.expect("a list the worker can answer"),
                reply: Reply {
                    wire: reply,
                    id,
                    hash,
                },
            }
        }
    }
}

/// Most bytes one read takes from the stream.
const READ_CHUNK: usize = 1 << 16;

fn read(stream: &mut dyn Read) -> Option<Vec<u8>> {
    let mut chunk = vec![0; READ_CHUNK];
    let read = stream.read(&mut chunk).ok()?;
    chunk.truncate(read);
    (read > 0).then_some(chunk)
}

/// Reads a client's hello to the query listener whose key is `key`, and
/// answers it as a front and its key holder do, with a reply announcing
/// [`LIMITS`]. A hello it cannot answer, such as one to another key, is read
/// and discarded until the client leaves, as the server does, and gives
/// `None`. The reply announces [`LIFETIME`] too.
pub fn hello(stream: &mut dyn Read, key: &ServerKey) -> Option<Answer> {
    hello_announcing(stream, key, &LIMITS)
}

/// Answers a hello as [`hello`] does, with a reply announcing `limits`.
///
/// # Panics
///
/// Panics if writing the reply fails.
pub fn hello_announcing(
    stream: &mut dyn Read,
    key: &ServerKey,
    limits: &query::Limits,
) -> Option<Answer> {
    let keys = ServerKeys::from(key.clone());
    let random: Arc<dyn Random + Send + Sync> = Arc::new(OsRandom);
    let mut reader = HelloReader::default();
    let opened = loop {
        reader.push(&read(stream)?);
        if reader.is_reached() {
            break keys.open::<query::Limits>(reader.held(), &[0], &random);
        }
    };
    let Some(opened) = opened else {
        loop {
            read(stream)?;
        }
    };
    reader.told(opened.len);
    while !reader.is_whole() {
        reader.push(&read(stream)?);
    }
    let answered = opened
        .reply(
            limits,
            &root().keys(CONNECTION),
            LIFETIME,
            StartNonce([0; StartNonce::LEN]),
            &*random,
        )
        .expect("a reply");
    Some(answered.answer)
}

/// The server's end of one connection, past its handshake.
pub struct Server<S> {
    stream: S,
    transport: Transport,
    pub queries: QueryServer,
}

impl<S: Read + Write> Server<S> {
    /// Sends the reply of `answer`, as [`hello`] returns it, and serves the
    /// connection.
    pub fn accept(mut stream: S, answer: Answer) -> Self {
        let (transport, reply) = answer.into_parts(Rc::new(OsRandom));
        let _ = stream.write_all(&reply);
        Self {
            stream,
            transport,
            queries: QueryServer::new(LIMITS),
        }
    }

    /// Sends what the server has to send.
    ///
    /// # Errors
    ///
    /// Returns the stream's error, such as for a client that left.
    ///
    /// # Panics
    ///
    /// Panics if sealing fails.
    pub fn flush(&mut self) -> io::Result<()> {
        let mut plain = Vec::new();
        self.queries.drain_output(&mut plain);
        let mut sealed = Vec::new();
        self.transport.seal(&plain, &mut sealed).expect("sealing");
        self.stream.write_all(&sealed)
    }

    /// Sends what the server has to send, then returns the next request,
    /// reading until one arrives, as [`open`] reads it; `None` once the
    /// client left or ended.
    ///
    /// # Panics
    ///
    /// Panics if the client breaks the protocol.
    pub fn request(&mut self) -> Option<Request> {
        loop {
            if let Some(request) = self.queries.next_request().expect("a valid request") {
                return Some(open(request));
            }
            if self.flush().is_err() || self.queries.is_finished() {
                return None;
            }
            self.transport.push(&read(&mut self.stream)?);
            let mut plain = Vec::new();
            self.transport.open(&mut plain).expect("a valid frame");
            self.queries.push(&plain);
        }
    }

    /// Reads and discards what the client sends until it leaves.
    pub fn drain(mut self) {
        while read(&mut self.stream).is_some() {}
    }
}

/// Serves one connection on `stream` as the query listener whose key is
/// `key`, answering each request with `answer` until the client leaves.
pub fn serve<S: Read + Write>(
    mut stream: S,
    key: &ServerKey,
    mut answer: impl FnMut(Request, &mut QueryServer),
) {
    let Some(handshake) = hello(&mut stream, key) else {
        return;
    };
    let mut server = Server::accept(stream, handshake);
    while let Some(request) = server.request() {
        answer(request, &mut server.queries);
    }
}
