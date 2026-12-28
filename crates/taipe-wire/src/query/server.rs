use std::collections::VecDeque;

use bytes::Bytes;
use taipe_core::log::TopicId;
use taipe_proto::query::v1::{
    self, QueryClientMessage, QueryServerMessage, query_client_message, query_request,
    query_response, query_server_message,
};

use super::{Error, Failure, Limits, Reason, Unauthenticated, Violation};
use crate::auth::{Authenticated, MAC_LEN, Method, Sent};
use crate::message::{Framed, MAX_MESSAGE, MessageReader, write_encoded, write_message};

/// The server's end of one query connection.
///
/// Every request read gets at most one answer, and answers leave in the
/// order of their requests whatever order they are given in; one abandoned,
/// and those read after it, get none. A request is
/// handed out once its `Mac` has arrived, with its message as it arrived,
/// for its worker to read again; the server reads of it only what it needs
/// to schedule it. A request of a method the server does not know is
/// answered so in its turn without being handed out. It sends the answers
/// its worker MACs as they are, each followed by its `Mac`, and makes only
/// those sent without one.
pub struct QueryServer {
    limits: Limits,
    reader: MessageReader,
    out: Vec<u8>,
    last_id: Option<u64>,
    /// The request read whose `Mac` is still to arrive.
    awaiting: Option<Awaiting>,
    pending: VecDeque<Slot>,
    closing: Option<Reason>,
    client_ended: bool,
    truncated: bool,
    ended: bool,
}

/// Why a query connection ended, as observed by [`QueryServer`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CloseReason {
    Done,
    Idle,
    Expired,
    Shutdown,
    Protocol,
    Busy,
    Eof,
    Unspecified,
}

impl CloseReason {
    /// Returns the report label for this close reason.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Idle => "idle",
            Self::Expired => "expired",
            Self::Shutdown => "shutdown",
            Self::Protocol => "protocol",
            Self::Busy => "busy",
            Self::Eof => "eof",
            Self::Unspecified => "unspecified",
        }
    }
}

impl From<Reason> for CloseReason {
    fn from(reason: Reason) -> Self {
        match reason {
            Reason::Unspecified => Self::Unspecified,
            Reason::Done => Self::Done,
            Reason::Shutdown => Self::Shutdown,
            Reason::Protocol => Self::Protocol,
            Reason::Busy { .. } => Self::Busy,
            Reason::Idle => Self::Idle,
            Reason::Expired => Self::Expired,
        }
    }
}

struct Slot {
    id: u64,
    answer: Option<Out>,
}

/// An answer as it is sent.
enum Out {
    /// One the server makes, sent without a `Mac`.
    Plain(Failure),
    /// One its worker made and MAC'd.
    Authenticated(Authenticated),
}

/// A request read whose `Mac` is still to arrive, with its message and the
/// topic it names unless it is of a method the server does not know.
struct Awaiting {
    id: u64,
    held: Option<(Kind, Bytes, Option<TopicId>)>,
}

enum Kind {
    Search,
    Show,
    List,
}

/// A request read with its `Mac`, and, for a search or a show, the topic it
/// names, `None` if its topic field is not 16 bytes.
#[derive(Debug)]
pub enum Request {
    Search {
        sent: Sent,
        topic: Option<TopicId>,
        reply: Reply,
    },
    Show {
        sent: Sent,
        topic: Option<TopicId>,
        reply: Reply,
    },
    List {
        sent: Sent,
        reply: Reply,
    },
}

impl Request {
    /// Returns the request as its client sent it.
    #[must_use]
    pub fn sent(&self) -> &Sent {
        match self {
            Self::Search { sent, .. } | Self::Show { sent, .. } | Self::List { sent, .. } => sent,
        }
    }

    /// Returns the topic a search or a show names, `None` if its topic
    /// field is not 16 bytes, and for a list, which names none.
    #[must_use]
    pub fn topic(&self) -> Option<TopicId> {
        match self {
            Self::Search { topic, .. } | Self::Show { topic, .. } => *topic,
            Self::List { .. } => None,
        }
    }
}

/// What answers one request, once.
#[must_use]
#[derive(Debug)]
pub struct Reply {
    id: u64,
}

impl QueryServer {
    /// Opens a connection whose reply announced `limits`.
    ///
    /// # Panics
    ///
    /// Panics if `limits` has a zero cap.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        assert!(limits.max_in_flight > 0);
        Self {
            limits,
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            awaiting: None,
            pending: VecDeque::new(),
            closing: None,
            client_ended: false,
            truncated: false,
            ended: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended && !self.client_ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the client.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        if out.is_empty() {
            std::mem::swap(out, &mut self.out);
        } else {
            out.append(&mut self.out);
        }
    }

    /// Returns whether bytes pushed now would be read: false at the cap on
    /// requests in flight, while more than a message of output waits to be
    /// taken, and once either side ends, unless a request's `Mac` is still
    /// to arrive. A client that does not read its answers thus stops being
    /// read, rather than leaving them to pile up.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        !self.ended
            && !self.client_ended
            && (self.awaiting.is_some() || self.has_room() && self.out.len() <= MAX_MESSAGE)
    }

    /// Returns how many requests were read and not yet answered.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.pending.len()
    }

    /// Returns whether the server sent its last message, or the stream was
    /// cut short; the connection can close once the output is drained.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.ended
    }

    /// Returns why the connection is closing or ended, or `None` while open.
    #[must_use]
    pub fn close_reason(&self) -> Option<CloseReason> {
        match self.closing {
            Some(reason) => Some(CloseReason::from(reason)),
            None if self.truncated => Some(CloseReason::Eof),
            None => None,
        }
    }

    /// Returns the next request whose `Mac` has arrived, unless the cap on
    /// requests in flight is reached.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the client broke
    /// the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self) -> Result<Option<Request>, Error> {
        while self.wants_input() {
            let framed = match self.reader.next_framed::<QueryClientMessage>() {
                Ok(Some(framed)) => framed,
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.violated(error.into())),
            };
            match self.receive(framed) {
                Ok(Some(request)) => return Ok(Some(request)),
                Ok(None) => {}
                Err(violation) => return Err(self.violated(violation.into())),
            }
        }
        Ok(None)
    }

    /// Reads the end of the client's stream.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if the client sent no `End`.
    pub fn eof(&mut self) -> Result<(), Error> {
        if self.ended || self.client_ended {
            return Ok(());
        }
        self.ended = true;
        self.truncated = true;
        Err(Error::Truncated)
    }

    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered. A request whose `Mac` is still to
    /// arrive is dropped unanswered.
    pub fn close(&mut self, reason: Reason) {
        self.awaiting = None;
        if !self.ended {
            self.closing.get_or_insert(reason);
        }
        self.flush();
    }

    /// Answers the request `reply` answers with `answer`, a response its
    /// worker MAC'd for it.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer(&mut self, reply: Reply, answer: Authenticated) {
        self.give(reply.id, Out::Authenticated(answer));
    }

    /// Answers the request `reply` answers with `failure`, sent without a
    /// `Mac`.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn fail(&mut self, reply: Reply, failure: Unauthenticated) {
        self.give(reply.id, Out::Plain(failure.into()));
    }

    /// Leaves the request `reply` answers, and every request read after it,
    /// unanswered, and ends the connection with `PROTOCOL` once the requests
    /// before it are answered, unless it was closed with another reason
    /// before.
    pub fn abandon(&mut self, Reply { id }: Reply) {
        self.pending.retain(|slot| slot.id < id);
        self.close(Reason::Protocol);
    }

    fn has_room(&self) -> bool {
        self.closing.is_none() && self.pending.len() < self.limits.max_in_flight as usize
    }

    fn receive(
        &mut self,
        framed: Framed<QueryClientMessage>,
    ) -> Result<Option<Request>, Violation> {
        let Framed { message, bytes, .. } = framed;
        let body = message.body.ok_or(Violation::UnknownBody)?;
        match (body, self.awaiting.is_some()) {
            (query_client_message::Body::Mac(mac), true) => self.mac(&mac),
            (_, true) => Err(Violation::MacExpected),
            (query_client_message::Body::Mac(_), false) => Err(Violation::UnexpectedMac),
            (query_client_message::Body::End(_), false) => {
                self.client_ended = true;
                self.closing.get_or_insert(Reason::Done);
                self.flush();
                Ok(None)
            }
            (query_client_message::Body::Request(request), false) => self.request(&request, bytes),
        }
    }

    fn request(
        &mut self,
        request: &v1::QueryRequest,
        bytes: Bytes,
    ) -> Result<Option<Request>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        let kind = match &request.body {
            None => None,
            Some(query_request::Body::Search(_)) => Some(Kind::Search),
            Some(query_request::Body::Show(_)) => Some(Kind::Show),
            Some(query_request::Body::List(_)) => Some(Kind::List),
        };
        self.awaiting = Some(Awaiting {
            id,
            held: kind.map(|kind| (kind, bytes, TopicId::try_from(&request.topic[..]).ok())),
        });
        Ok(None)
    }

    /// Takes the `Mac` of the request read last, and returns the request
    /// unless it is of a method the server does not know.
    fn mac(&mut self, mac: &v1::Mac) -> Result<Option<Request>, Violation> {
        let mac = <[u8; MAC_LEN]>::try_from(&mac.tag[..]).map_err(|_| Violation::MacLength)?;
        let Awaiting { id, held } = self
            .awaiting
            .take()
            .expect("a MAC is read only after its request");
        let Some((kind, bytes, topic)) = held else {
            self.pending.push_back(Slot {
                id,
                answer: Some(Out::Plain(Failure::Unsupported)),
            });
            self.flush();
            return Ok(None);
        };
        self.pending.push_back(Slot { id, answer: None });
        let method = match kind {
            Kind::Search => Method::Search,
            Kind::Show => Method::Show,
            Kind::List => Method::List,
        };
        let sent = Sent {
            method,
            id,
            hash: *blake3::hash(&bytes).as_bytes(),
            bytes,
            mac,
        };
        let reply = Reply { id };
        Ok(Some(match kind {
            Kind::Search => Request::Search { sent, topic, reply },
            Kind::Show => Request::Show { sent, topic, reply },
            Kind::List => Request::List { sent, reply },
        }))
    }

    fn give(&mut self, id: u64, answer: Out) {
        if let Some(slot) = self.pending.iter_mut().find(|slot| slot.id == id) {
            slot.answer.get_or_insert(answer);
            self.flush();
        }
    }

    /// Sends the answers that have their turn, then the `End` once the
    /// connection is closing and nothing is left to answer.
    fn flush(&mut self) {
        while let Some(answer) = self.pending.front_mut().and_then(|slot| slot.answer.take()) {
            let id = self.pending.pop_front().map_or(0, |slot| slot.id);
            match answer {
                Out::Plain(failure) => {
                    self.send(query_server_message::Body::Response(v1::QueryResponse {
                        id,
                        body: Some(query_response::Body::Failure(failure.into())),
                    }));
                }
                Out::Authenticated(answer) => self.send_authenticated(&answer),
            }
        }
        if let Some(reason) = self.closing
            && self.pending.is_empty()
        {
            self.end(reason);
        }
    }

    fn violated(&mut self, error: Error) -> Error {
        self.awaiting = None;
        self.pending.clear();
        self.closing.get_or_insert(Reason::Protocol);
        self.end(Reason::Protocol);
        error
    }

    fn end(&mut self, reason: Reason) {
        if !self.ended {
            self.send(query_server_message::Body::End(reason.into()));
            self.ended = true;
        }
    }

    fn send(&mut self, body: query_server_message::Body) {
        if !self.ended {
            write_message(&mut self.out, &QueryServerMessage { body: Some(body) })
                .expect("ends, failures and MACs are smaller than the cap");
        }
    }

    /// Sends `answer`, which its worker MAC'd, as it is, then its `Mac`.
    fn send_authenticated(&mut self, answer: &Authenticated) {
        if !self.ended {
            write_encoded(&mut self.out, answer.message())
                .expect("a worker's answers are smaller than the cap");
            self.send(query_server_message::Body::Mac(v1::Mac {
                tag: Bytes::copy_from_slice(answer.tag()),
            }));
        }
    }
}
