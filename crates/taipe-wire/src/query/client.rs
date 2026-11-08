use std::collections::VecDeque;
use std::time::Duration;

use taipe_core::search::{Page, Query, Shown};
use taipe_proto::query::v1::{
    self, QueryClientMessage, QueryServerMessage, query_client_message, query_request,
    query_response, query_server_message,
};

use super::convert::{
    page_from_wire, search_request_to_wire, show_request_to_wire, shown_from_wire,
};
use super::{Error, Failure, Hello, Reason, ShowArgs, Violation};
use crate::message::{MessageReader, write_message};

/// The query CLI's end of one query connection.
pub struct QueryClient {
    reader: MessageReader,
    out: Vec<u8>,
    hello: Option<Hello>,
    next_id: u64,
    pending: VecDeque<(u64, Kind)>,
    finished: bool,
    ended: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Search,
    Show,
}

#[derive(Debug, PartialEq)]
pub enum Event {
    Hello(Hello),
    Search {
        id: u64,
        answer: Result<Page, Failure>,
    },
    Show {
        id: u64,
        answer: Result<Shown, Failure>,
    },
    /// The server's last message; requests still unanswered have no answer.
    End(Reason),
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("no hello yet, at the cap on requests in flight, or finished")]
    NotReady,
    #[error("the request does not fit one message")]
    TooLarge,
}

impl Default for QueryClient {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryClient {
    #[must_use]
    pub fn new() -> Self {
        Self {
            reader: MessageReader::new(),
            out: Vec::new(),
            hello: None,
            next_id: 0,
            pending: VecDeque::new(),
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

    #[must_use]
    pub fn hello(&self) -> Option<Hello> {
        self.hello
    }

    /// Returns whether a request can be sent now: the hello has arrived, the
    /// cap on requests in flight leaves room, and neither side has ended.
    #[must_use]
    pub fn can_send(&self) -> bool {
        self.hello.is_some_and(|hello| {
            !self.finished && !self.ended && self.pending.len() < hello.max_in_flight as usize
        })
    }

    /// Returns whether the server's `End` arrived.
    #[must_use]
    pub fn is_ended(&self) -> bool {
        self.ended
    }

    /// Asks for a page of `query`, allowing it `budget`, or the server's
    /// default, and returns the request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`], and
    /// [`SendError::TooLarge`] for a query past the core's caps that does not
    /// fit one message. Nothing is sent then.
    pub fn search(&mut self, query: &Query, budget: Option<Duration>) -> Result<u64, SendError> {
        let body = query_request::Body::Search(search_request_to_wire(query, budget));
        self.request(body, Kind::Search)
    }

    /// Asks to be shown what `show` names, and returns the request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`].
    pub fn show(&mut self, show: &ShowArgs) -> Result<u64, SendError> {
        let body = query_request::Body::Show(show_request_to_wire(show));
        self.request(body, Kind::Show)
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
        let event = self
            .reader
            .next_message::<QueryServerMessage>()
            .map_err(Error::from)
            .and_then(|message| {
                message
                    .map(|message| self.receive(message).map_err(Error::from))
                    .transpose()
            });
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

    fn request(&mut self, body: query_request::Body, kind: Kind) -> Result<u64, SendError> {
        if !self.can_send() {
            return Err(SendError::NotReady);
        }
        let id = self.next_id;
        let message = QueryClientMessage {
            body: Some(query_client_message::Body::Request(v1::QueryRequest {
                id,
                body: Some(body),
            })),
        };
        write_message(&mut self.out, &message).map_err(|_| SendError::TooLarge)?;
        self.next_id += 1;
        self.pending.push_back((id, kind));
        Ok(id)
    }

    fn receive(&mut self, message: QueryServerMessage) -> Result<Event, Violation> {
        match message.body.ok_or(Violation::UnknownBody)? {
            query_server_message::Body::Hello(_) if self.hello.is_some() => {
                Err(Violation::SecondHello)
            }
            query_server_message::Body::Hello(announced) => {
                let announced = Hello::try_from(announced)?;
                self.hello = Some(announced);
                Ok(Event::Hello(announced))
            }
            _ if self.hello.is_none() => Err(Violation::NoHello),
            query_server_message::Body::Response(response) => self.response(response),
            query_server_message::Body::End(end) => {
                self.ended = true;
                Ok(Event::End(end.into()))
            }
        }
    }

    fn response(&mut self, response: v1::QueryResponse) -> Result<Event, Violation> {
        let id = response.id;
        let Some(&(expected, kind)) = self.pending.front() else {
            return Err(Violation::Unsolicited { id });
        };
        if id != expected {
            return Err(Violation::Unsolicited { id });
        }
        let event = match (kind, response.body) {
            (Kind::Search, Some(query_response::Body::Search(page))) => Event::Search {
                id,
                answer: Ok(page_from_wire(page)?),
            },
            (Kind::Search, Some(query_response::Body::Failure(failure))) => Event::Search {
                id,
                answer: Err(failure.into()),
            },
            (Kind::Show, Some(query_response::Body::Show(shown))) => Event::Show {
                id,
                answer: Ok(shown_from_wire(shown)?),
            },
            (Kind::Show, Some(query_response::Body::Failure(failure))) => Event::Show {
                id,
                answer: Err(failure.into()),
            },
            _ => return Err(Violation::WrongKind { id }),
        };
        self.pending.pop_front();
        Ok(event)
    }

    fn send(&mut self, body: query_client_message::Body) {
        if !self.ended {
            write_message(&mut self.out, &QueryClientMessage { body: Some(body) })
                .expect("an end is smaller than the cap");
        }
    }
}
