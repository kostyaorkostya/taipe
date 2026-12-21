use std::collections::VecDeque;

use bytes::Bytes;
use taipe_core::log::TopicId;
use taipe_core::registry::TopicPage;
use taipe_core::search::{Page, Shown};
use taipe_proto::query::v1::{
    self, QueryClientMessage, QueryServerMessage, failure, query_client_message, query_request,
    query_response, query_server_message,
};

use super::convert::Wire;
use super::{Error, Failure, Limits, ListArgs, Reason, SearchArgs, ShowArgs, Violation};
use crate::auth::{ConnectionKeys, MAC_LEN, Method};
use crate::message::{Framed, MessageReader, write_message};
use crate::noise::HASH_LEN;

/// The query CLI's end of one query connection.
///
/// It acts on a response the server sends with a `Mac` only once the `Mac`
/// verifies under the connection's response key, and fails the connection
/// on one that does not, or that is missing or out of place. The few that
/// leave a request's outcome unknown arrive without a `Mac`
/// (docs/spec/wire.md "Response MACs"): the front could have made them.
pub struct QueryClient {
    reader: MessageReader,
    out: Vec<u8>,
    limits: Limits,
    keys: ConnectionKeys,
    next_id: u64,
    pending: VecDeque<Pending>,
    /// The response read whose `Mac` is still to arrive, with its bytes,
    /// prefix excluded.
    held: Option<(v1::QueryResponse, Bytes)>,
    finished: bool,
    ended: bool,
}

/// A request in flight: its id and method, and the hash of its message as
/// sent, which the `Mac` of its answer covers.
struct Pending {
    id: u64,
    kind: Kind,
    hash: [u8; HASH_LEN],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Search,
    Show,
    List,
}

#[derive(Debug, PartialEq)]
pub enum Event {
    Search {
        id: u64,
        answer: Result<Page, Failure>,
    },
    Show {
        id: u64,
        answer: Result<Shown, Failure>,
    },
    List {
        id: u64,
        answer: Result<TopicPage, Failure>,
    },
    /// The server's last message; requests still unanswered have no answer.
    End(Reason),
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("at the cap on requests in flight, or finished")]
    NotReady,
    #[error("the request does not fit one message")]
    TooLarge,
}

impl QueryClient {
    /// Opens a connection whose reply announced `limits` and `keys`, the
    /// keys its requests and its server's answers are MAC'd under.
    #[must_use]
    pub fn new(limits: Limits, keys: ConnectionKeys) -> Self {
        Self {
            reader: MessageReader::new(),
            out: Vec::new(),
            limits,
            keys,
            next_id: 0,
            pending: VecDeque::new(),
            held: None,
            finished: false,
            ended: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the server.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        if out.is_empty() {
            std::mem::swap(out, &mut self.out);
        } else {
            out.append(&mut self.out);
        }
    }

    /// Returns whether a request can be sent now: the cap on requests in
    /// flight leaves room, and neither side has ended.
    #[must_use]
    pub fn can_send(&self) -> bool {
        !self.finished && !self.ended && self.pending.len() < self.limits.max_in_flight as usize
    }

    /// Returns whether the server's `End` arrived.
    #[must_use]
    pub fn is_ended(&self) -> bool {
        self.ended
    }

    /// Asks for a page of what `search` names in `topic`, or in the
    /// identity's only allowed topic if `None`, and returns the request's
    /// id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`], and
    /// [`SendError::TooLarge`] for a query past the core's caps that does not
    /// fit one message. Nothing is sent then.
    pub fn search(
        &mut self,
        topic: Option<TopicId>,
        search: &SearchArgs,
    ) -> Result<u64, SendError> {
        let body = query_request::Body::Search(search.to_wire());
        self.request(Self::topic_field(topic), body, Kind::Search)
    }

    /// Asks to be shown what `show` names in `topic`, or in the identity's
    /// only allowed topic if `None`, and returns the request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`].
    pub fn show(&mut self, topic: Option<TopicId>, show: &ShowArgs) -> Result<u64, SendError> {
        let body = query_request::Body::Show(show.to_wire());
        self.request(Self::topic_field(topic), body, Kind::Show)
    }

    /// Returns the topic field naming `topic`, empty for none.
    fn topic_field(topic: Option<TopicId>) -> Bytes {
        topic.map_or_else(Bytes::new, |topic| Bytes::copy_from_slice(&topic.0))
    }

    /// Asks for the page of the topics the identity may use that `list`
    /// names, and returns the request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`].
    pub fn list(&mut self, list: ListArgs) -> Result<u64, SendError> {
        let after = list
            .after
            .map_or_else(Bytes::new, |after| Bytes::copy_from_slice(&after.0));
        let body = query_request::Body::List(v1::ListRequest { after });
        self.request(Bytes::new(), body, Kind::List)
    }

    /// Sends the client's `End`; the server answers what it read, then ends
    /// too.
    pub fn finish(&mut self) {
        if !self.finished && !self.ended {
            self.send(query_client_message::Body::End(Reason::Done.into()));
            self.finished = true;
        }
    }

    /// Returns the next message from the server, if it has arrived whole.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the server broke
    /// the protocol; the connection is then of no further use.
    pub fn next_event(&mut self) -> Result<Option<Event>, Error> {
        if self.ended {
            return Ok(None);
        }
        let event = self.read_event();
        if event.is_err() {
            self.ended = true;
        }
        event
    }

    /// Reads the end of the server's stream.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if the server sent no `End`.
    pub fn eof(&mut self) -> Result<(), Error> {
        if self.ended {
            Ok(())
        } else {
            self.ended = true;
            Err(Error::Truncated)
        }
    }

    fn request(
        &mut self,
        topic: Bytes,
        body: query_request::Body,
        kind: Kind,
    ) -> Result<u64, SendError> {
        if !self.can_send() {
            return Err(SendError::NotReady);
        }
        let id = self.next_id;
        let message = QueryClientMessage {
            body: Some(query_client_message::Body::Request(v1::QueryRequest {
                id,
                body: Some(body),
                topic,
            })),
        };
        let start = self.out.len();
        write_message(&mut self.out, &message).map_err(|_| SendError::TooLarge)?;
        let method = match kind {
            Kind::Search => Method::Search,
            Kind::Show => Method::Show,
            Kind::List => Method::List,
        };
        let hash = *blake3::hash(&self.out[start..]).as_bytes();
        let mac = self.keys.request.mac(method, id, &hash);
        self.send(query_client_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(&mac),
        }));
        self.next_id += 1;
        self.pending.push_back(Pending { id, kind, hash });
        Ok(id)
    }

    fn read_event(&mut self) -> Result<Option<Event>, Error> {
        while let Some(framed) = self.reader.next_framed::<QueryServerMessage>()? {
            if let Some(event) = self.receive(framed)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// Takes the message `framed`: acts on one sent without a `Mac`, holds
    /// any other until its `Mac`, and acts on the response held once its
    /// `Mac` verifies.
    fn receive(&mut self, framed: Framed<QueryServerMessage>) -> Result<Option<Event>, Violation> {
        let bytes = framed.body();
        let body = framed.message.body.ok_or(Violation::UnknownBody)?;
        if let Some((response, held)) = self.held.take() {
            let query_server_message::Body::Mac(mac) = body else {
                return Err(Violation::MacExpected);
            };
            let tag = <[u8; MAC_LEN]>::try_from(&mac.tag[..]).map_err(|_| Violation::MacLength)?;
            let pending = self
                .pending
                .front()
                .ok_or(Violation::Unsolicited { id: response.id })?;
            if !self
                .keys
                .response
                .verifies_response(pending.id, &pending.hash, &held, &tag)
            {
                return Err(Violation::Mac);
            }
            return self.response(response).map(Some);
        }
        let unauthenticated = Self::is_unauthenticated(&body);
        match body {
            query_server_message::Body::Mac(_) => Err(Violation::UnexpectedMac),
            query_server_message::Body::End(end) => {
                self.ended = true;
                Ok(Some(Event::End(end.into())))
            }
            query_server_message::Body::Response(response) if unauthenticated => {
                self.response(response).map(Some)
            }
            query_server_message::Body::Response(response) => {
                self.held = Some((response, bytes));
                Ok(None)
            }
        }
    }

    /// Returns whether the server sends `body` without a `Mac`.
    fn is_unauthenticated(body: &query_server_message::Body) -> bool {
        match body {
            query_server_message::Body::Response(v1::QueryResponse {
                body: Some(query_response::Body::Failure(failure)),
                ..
            }) => matches!(
                failure::Reason::try_from(failure.reason),
                Ok(failure::Reason::Busy
                    | failure::Reason::Unavailable
                    | failure::Reason::Deadline
                    | failure::Reason::Unsupported)
            ),
            query_server_message::Body::End(_) => true,
            query_server_message::Body::Response(_) | query_server_message::Body::Mac(_) => false,
        }
    }

    fn response(&mut self, response: v1::QueryResponse) -> Result<Event, Violation> {
        let id = response.id;
        let Some(&Pending {
            id: expected, kind, ..
        }) = self.pending.front()
        else {
            return Err(Violation::Unsolicited { id });
        };
        if id != expected {
            return Err(Violation::Unsolicited { id });
        }
        let event = match (kind, response.body) {
            (Kind::Search, Some(query_response::Body::Search(page))) => Event::Search {
                id,
                answer: Ok(Page::from_wire(page)?),
            },
            (Kind::Search, Some(query_response::Body::Failure(failure))) => Event::Search {
                id,
                answer: Err(Failure::from_wire(failure)?),
            },
            (Kind::Show, Some(query_response::Body::Show(shown))) => Event::Show {
                id,
                answer: Ok(Shown::from_wire(shown)?),
            },
            (Kind::Show, Some(query_response::Body::Failure(failure))) => Event::Show {
                id,
                answer: Err(Failure::from_wire(failure)?),
            },
            (Kind::List, Some(query_response::Body::List(page))) => Event::List {
                id,
                answer: Ok(TopicPage::from_wire(page)?),
            },
            (Kind::List, Some(query_response::Body::Failure(failure))) => Event::List {
                id,
                answer: Err(Failure::from_wire(failure)?),
            },
            _ => return Err(Violation::WrongKind { id }),
        };
        self.pending.pop_front();
        Ok(event)
    }

    fn send(&mut self, body: query_client_message::Body) {
        if !self.ended {
            write_message(&mut self.out, &QueryClientMessage { body: Some(body) })
                .expect("a MAC or an end is smaller than the cap");
        }
    }
}
