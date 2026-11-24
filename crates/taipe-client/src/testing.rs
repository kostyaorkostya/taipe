//! A query listener made of the wire's own server ends, for testing
//! clients without a server.

use std::io::{self, Read, Write};

use taipe_wire::noise::{Hello, ServerHandshake, ServerKey, Transport};
use taipe_wire::query::{self, QueryServer, Request};

/// Most bytes one read takes from the stream.
const READ_CHUNK: usize = 1 << 16;

fn read(stream: &mut impl Read) -> Option<Vec<u8>> {
    let mut chunk = vec![0; READ_CHUNK];
    let read = stream.read(&mut chunk).ok()?;
    chunk.truncate(read);
    (read > 0).then_some(chunk)
}

/// Reads a client's hello to the query listener whose key is `key`, and
/// returns the handshake once it can be answered. A hello it cannot answer,
/// such as one to another key, is read and discarded until the client
/// leaves, as the server does, and gives `None`.
pub fn hello(stream: &mut impl Read, key: &ServerKey) -> Option<ServerHandshake<query::Limits>> {
    let mut handshake = ServerHandshake::new(&key.clone().into());
    loop {
        handshake.push(&read(stream)?);
        if let Hello::Arrived { .. } = handshake.hello() {
            return Some(handshake);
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
    /// Answers `handshake` with a reply announcing a cap of 4 requests in
    /// flight.
    ///
    /// # Panics
    ///
    /// Panics if answering the handshake fails.
    pub fn accept(mut stream: S, handshake: ServerHandshake<query::Limits>) -> Self {
        let limits = query::Limits { max_in_flight: 4 };
        let (transport, reply) = handshake.accept(&limits).expect("an answerable hello");
        let _ = stream.write_all(&reply);
        Self {
            stream,
            transport,
            queries: QueryServer::new(limits),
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
