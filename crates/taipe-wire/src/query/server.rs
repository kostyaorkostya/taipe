use std::collections::VecDeque;
use std::time::Duration;

use taipe_core::search::{Page, Query, Shown};
use taipe_proto::query::v1::{
    self, QueryClientMessage, QueryServerMessage, query_client_message, query_request,
    query_response, query_server_message,
};

use super::convert::{Refusal, page_to_wire, search_request, show_request, shown_to_wire};
use super::{Error, Failure, Hello, Reason, ShowArgs, Violation};
use crate::message::{self, MAX_MESSAGE, MessageReader, write_message};

/// The server's end of one query connection.
///
/// Every request read gets exactly one answer, and answers leave in the
/// order of their requests whatever order they are given in. A request the
/// server cannot run as asked, such as one naming an order it does not
/// know, is answered so in its turn without being handed out.
pub struct QueryServer {
    hello: Hello,
    reader: MessageReader,
    out: Vec<u8>,
    last_id: Option<u64>,
    pending: VecDeque<Slot>,
    closing: Option<Reason>,
    client_ended: bool,
    ended: bool,
}

struct Slot {
    id: u64,
    answer: Option<query_response::Body>,
}

#[derive(Debug)]
pub enum Request {
    /// `budget` is unset for the server's default.
    Search {
        query: Box<Query>,
        budget: Option<Duration>,
        reply: SearchReply,
    },
    Show {
        show: ShowArgs,
        reply: ShowReply,
    },
}

#[must_use]
#[derive(Debug)]
pub struct SearchReply {
    id: u64,
}

#[must_use]
#[derive(Debug)]
pub struct ShowReply {
    id: u64,
}

impl QueryServer {
    /// Opens a connection whose first output is `hello`.
    ///
    /// # Panics
    ///
    /// Panics if `hello` announces a zero cap.
    #[must_use]
    pub fn new(hello: Hello) -> Self {
        assert!(hello.max_in_flight > 0);
        let mut server = Self {
            hello,
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            pending: VecDeque::new(),
            closing: None,
            client_ended: false,
            ended: false,
        };
        server.send(query_server_message::Body::Hello(hello.into()));
        server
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
    /// taken, and once either side ends. A client that does not read its
    /// answers thus stops being read, rather than leaving them to pile up.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        !self.ended && !self.client_ended && self.has_room() && self.out.len() <= MAX_MESSAGE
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

    /// Returns the next request that has arrived, unless the cap on requests
    /// in flight is reached.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the client broke
    /// the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self) -> Result<Option<Request>, Error> {
        while self.wants_input() {
            let message = match self.reader.next_message::<QueryClientMessage>() {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.violated(error.into())),
            };
            match self.receive(message) {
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
        Err(Error::Truncated)
    }

    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered.
    pub fn close(&mut self, reason: Reason) {
        self.closing.get_or_insert(reason);
        self.flush();
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer_search(&mut self, reply: SearchReply, answer: Result<Page, Failure>) {
        let body = match answer {
            Ok(page) => query_response::Body::Search(page_to_wire(&page)),
            Err(failure) => query_response::Body::Failure(failure.into()),
        };
        self.answer(reply.id, body);
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer_show(&mut self, reply: ShowReply, answer: Result<Shown, Failure>) {
        let body = match answer {
            Ok(shown) => query_response::Body::Show(shown_to_wire(&shown)),
            Err(failure) => query_response::Body::Failure(failure.into()),
        };
        self.answer(reply.id, body);
    }

    fn has_room(&self) -> bool {
        self.closing.is_none() && self.pending.len() < self.hello.max_in_flight as usize
    }

    fn receive(&mut self, message: QueryClientMessage) -> Result<Option<Request>, Violation> {
        match message.body {
            None => Err(Violation::UnknownBody),
            Some(query_client_message::Body::End(_)) => {
                self.client_ended = true;
                self.closing.get_or_insert(Reason::Done);
                self.flush();
                Ok(None)
            }
            Some(query_client_message::Body::Request(request)) => self.request(request),
        }
    }

    fn request(&mut self, request: v1::QueryRequest) -> Result<Option<Request>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        let decoded = match request.body {
            None => Err(Failure::Unsupported),
            Some(query_request::Body::Search(search)) => match search_request(search) {
                Ok((query, budget)) => Ok(Request::Search {
                    query: Box::new(query),
                    budget,
                    reply: SearchReply { id },
                }),
                Err(refusal) => Err(Self::refused(refusal)?),
            },
            Some(query_request::Body::Show(show)) => match show_request(&show) {
                Ok(show) => Ok(Request::Show {
                    show,
                    reply: ShowReply { id },
                }),
                Err(refusal) => Err(Self::refused(refusal)?),
            },
        };
        match decoded {
            Ok(request) => {
                self.pending.push_back(Slot { id, answer: None });
                Ok(Some(request))
            }
            Err(failure) => {
                self.pending.push_back(Slot {
                    id,
                    answer: Some(query_response::Body::Failure(failure.into())),
                });
                self.flush();
                Ok(None)
            }
        }
    }

    fn refused(refusal: Refusal) -> Result<Failure, Violation> {
        match refusal {
            Refusal::Violation(violation) => Err(violation),
            Refusal::Invalid(detail) => Ok(Failure::Invalid(detail)),
        }
    }

    fn answer(&mut self, id: u64, body: query_response::Body) {
        if let Some(slot) = self.pending.iter_mut().find(|slot| slot.id == id) {
            slot.answer.get_or_insert(body);
            self.flush();
        }
    }

    /// Sends the answers that have their turn, then the `End` once the
    /// connection is closing and nothing is left to answer.
    fn flush(&mut self) {
        while let Some(body) = self.pending.front_mut().and_then(|slot| slot.answer.take()) {
            let id = self.pending.pop_front().map_or(0, |slot| slot.id);
            let response = |body| {
                query_server_message::Body::Response(v1::QueryResponse {
                    id,
                    body: Some(body),
                })
            };
            if self.try_send(response(body)).is_err() {
                // The core's caps keep every answer within a message; one
                // that is not is a bug, and the client is told it failed.
                let failed = query_response::Body::Failure(Failure::Unavailable.into());
                self.send(response(failed));
            }
        }
        if let Some(reason) = self.closing
            && self.pending.is_empty()
        {
            self.end(reason);
        }
    }

    fn violated(&mut self, error: Error) -> Error {
        self.pending.clear();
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
        self.try_send(body)
            .expect("hellos, ends and failures are smaller than the cap");
    }

    fn try_send(&mut self, body: query_server_message::Body) -> Result<(), message::Error> {
        if self.ended {
            return Ok(());
        }
        write_message(&mut self.out, &QueryServerMessage { body: Some(body) })
    }
}
