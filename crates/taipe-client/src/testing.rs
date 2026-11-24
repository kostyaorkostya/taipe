//! A query listener made of the wire's own server ends, for testing
//! clients without a server.

use std::io::{self, Read, Write};

use taipe_wire::noise::{Answer, HelloReader, ServerKey, ServerKeys, Transport};
use taipe_wire::query::{self, QueryServer, Request};

/// The limits [`hello`]'s reply announces: 4 requests in flight.
pub const LIMITS: query::Limits = query::Limits { max_in_flight: 4 };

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
/// `None`.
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
    let mut reader = HelloReader::new(&[*key.public()]);
    loop {
        if let Some(reached) = reader.push(&read(stream)?) {
            let answered = keys
                .answer(&reached.hello, &reached.candidates, limits)
                .expect("a reply");
            if let Some(answered) = answered {
                return Some(answered.answer);
            }
        }
    }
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
        let (transport, reply) = answer.into_parts();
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
    /// reading until one arrives; `None` once the client left or ended.
    ///
    /// # Panics
    ///
    /// Panics if the client breaks the protocol.
    pub fn request(&mut self) -> Option<Request> {
        loop {
            if let Some(request) = self.queries.next_request().expect("a valid request") {
                return Some(request);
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
