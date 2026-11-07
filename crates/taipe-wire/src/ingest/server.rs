use std::collections::VecDeque;
use std::mem;
use std::path::PathBuf;

use bytes::{Bytes, BytesMut};
use taipe_core::log::{self, Appended, Harness, Line};
use taipe_proto::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, ingest_client_message,
    ingest_request, ingest_response, ingest_server_message,
};

use super::{
    AppendFailure, Error, Failure, Hello, Reason, Shape, Violation, check_shapes, digest,
    end_to_wire, failure_to_wire, head_to_wire, path,
};
use crate::message::{MessageReader, write_message};

/// The server's end of one ingest connection.
///
/// Every request read gets exactly one answer, and answers leave in the
/// order of their requests whatever order they are given in.
pub struct IngestServer {
    hello: Hello,
    reader: MessageReader,
    out: Vec<u8>,
    last_id: Option<u64>,
    receiving: Option<Receiving>,
    pending: VecDeque<Slot>,
    closing: Option<Reason>,
    client_ended: bool,
    ended: bool,
}

struct Slot {
    id: u64,
    answer: Option<ingest_response::Body>,
}

/// An append whose data is still arriving.
struct Receiving {
    id: u64,
    path: PathBuf,
    append: log::Append,
    shapes: Vec<Shape>,
    total: u64,
    received: u64,
    pieces: Vec<Bytes>,
}

#[derive(Debug)]
pub enum Request {
    Head {
        path: PathBuf,
        reply: HeadReply,
    },
    Append {
        path: PathBuf,
        append: log::Append,
        reply: AppendReply,
    },
}

#[must_use]
#[derive(Debug)]
pub struct HeadReply {
    id: u64,
}

#[must_use]
#[derive(Debug)]
pub struct AppendReply {
    id: u64,
}

impl IngestServer {
    /// Opens a connection whose first output is `hello`.
    ///
    /// # Panics
    ///
    /// Panics if `hello` announces a zero ceiling or cap.
    #[must_use]
    pub fn new(hello: Hello) -> Self {
        assert!(hello.line_ceiling > 0 && hello.max_in_flight > 0);
        let mut server = Self {
            hello,
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            receiving: None,
            pending: VecDeque::new(),
            closing: None,
            client_ended: false,
            ended: false,
        };
        server.send(ingest_server_message::Body::Hello(v1::IngestHello {
            line_ceiling: hello.line_ceiling,
            max_in_flight: hello.max_in_flight,
        }));
        server
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended && !self.client_ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the collector.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        out.append(&mut self.out);
    }

    /// Returns whether bytes pushed now would be read: false at the cap on
    /// requests in flight, and once either side ends.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        !self.ended && !self.client_ended && (self.receiving.is_some() || self.has_room())
    }

    /// Returns whether the server sent its last message, or the stream was
    /// cut short; the connection can close once the output is drained.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.ended
    }

    /// Returns the next request whose bytes have all arrived, unless the cap on
    /// requests in flight is reached.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the collector
    /// broke the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self) -> Result<Option<Request>, Error> {
        while !self.ended && !self.client_ended && (self.receiving.is_some() || self.has_room()) {
            let message = match self.reader.next_message::<IngestClientMessage>() {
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

    /// Reads the end of the collector's stream.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if the collector sent no `End`.
    pub fn eof(&mut self) -> Result<(), Error> {
        if self.ended || self.client_ended {
            return Ok(());
        }
        self.ended = true;
        self.receiving = None;
        Err(Error::Truncated)
    }

    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered. An append whose data is still arriving
    /// is dropped unanswered.
    pub fn close(&mut self, reason: Reason) {
        if let Some(receiving) = self.receiving.take() {
            self.pending.retain(|slot| slot.id != receiving.id);
        }
        self.closing.get_or_insert(reason);
        self.flush();
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer_head(&mut self, reply: HeadReply, answer: Result<Option<log::Head>, Failure>) {
        let body = match answer {
            Ok(head) => ingest_response::Body::Head(v1::HeadResponse {
                head: head.map(head_to_wire),
            }),
            Err(failure) => ingest_response::Body::Failure(failure_to_wire(failure)),
        };
        self.answer(reply.id, body);
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer_append(&mut self, reply: AppendReply, answer: Result<Appended, AppendFailure>) {
        let outcome = match answer {
            Ok(Appended::Committed(head)) => {
                append_response::Outcome::Committed(head_to_wire(head))
            }
            Ok(Appended::Duplicate(head)) => {
                append_response::Outcome::Duplicate(head_to_wire(head))
            }
            Ok(Appended::Conflict(head)) => append_response::Outcome::Conflict(head_to_wire(head)),
            Err(AppendFailure::Corrupt(corrupt)) => {
                append_response::Outcome::Corrupt(v1::Corrupt {
                    claimed: super::digest_bytes(corrupt.claimed),
                    computed: super::digest_bytes(corrupt.computed),
                })
            }
            Err(AppendFailure::Failure(failure)) => {
                self.answer(
                    reply.id,
                    ingest_response::Body::Failure(failure_to_wire(failure)),
                );
                return;
            }
        };
        self.answer(
            reply.id,
            ingest_response::Body::Append(v1::AppendResponse {
                outcome: Some(outcome),
            }),
        );
    }

    fn has_room(&self) -> bool {
        self.closing.is_none() && self.pending.len() < self.hello.max_in_flight as usize
    }

    fn receive(&mut self, message: IngestClientMessage) -> Result<Option<Request>, Violation> {
        match message.body {
            None => Err(Violation::UnknownBody),
            Some(ingest_client_message::Body::Data(data)) => self.data(data.data),
            Some(_) if self.receiving.is_some() => Err(Violation::DataExpected),
            Some(ingest_client_message::Body::End(_)) => {
                self.client_ended = true;
                self.closing.get_or_insert(Reason::Done);
                self.flush();
                Ok(None)
            }
            Some(ingest_client_message::Body::Request(request)) => self.request(request),
        }
    }

    fn request(&mut self, request: v1::IngestRequest) -> Result<Option<Request>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        match request.body {
            None => {
                self.pending.push_back(Slot {
                    id,
                    answer: Some(ingest_response::Body::Failure(failure_to_wire(
                        Failure::Unsupported,
                    ))),
                });
                self.flush();
                Ok(None)
            }
            Some(ingest_request::Body::Head(head)) => {
                self.pending.push_back(Slot { id, answer: None });
                Ok(Some(Request::Head {
                    path: path(&head.path),
                    reply: HeadReply { id },
                }))
            }
            Some(ingest_request::Body::Append(append)) => {
                let shapes = append
                    .lines
                    .iter()
                    .map(Shape::from_wire)
                    .collect::<Result<Vec<_>, _>>()?;
                let total = check_shapes(&shapes, self.hello.line_ceiling)?;
                self.pending.push_back(Slot { id, answer: None });
                self.receiving = Some(Receiving {
                    id,
                    path: path(&append.path),
                    append: log::Append {
                        harness: Harness(append.harness),
                        generation: append.generation,
                        start: append.start,
                        before: digest(&append.before)?,
                        after: digest(&append.after)?,
                        lines: Vec::with_capacity(shapes.len()),
                    },
                    shapes,
                    total,
                    received: 0,
                    pieces: Vec::new(),
                });
                Ok(self.complete())
            }
        }
    }

    fn data(&mut self, data: Bytes) -> Result<Option<Request>, Violation> {
        let receiving = self.receiving.as_mut().ok_or(Violation::UnexpectedData)?;
        receiving.received += data.len() as u64;
        if receiving.received > receiving.total {
            return Err(Violation::DataOverrun);
        }
        receiving.pieces.push(data);
        Ok(self.complete())
    }

    /// Returns the append being received once all of its data has arrived.
    fn complete(&mut self) -> Option<Request> {
        if self
            .receiving
            .as_ref()
            .is_none_or(|receiving| receiving.received < receiving.total)
        {
            return None;
        }
        let mut receiving = self.receiving.take()?;
        let mut data = match mem::take(&mut receiving.pieces).as_mut_slice() {
            [] => Bytes::new(),
            [one] => mem::take(one),
            many => {
                let mut joined = BytesMut::with_capacity(data_len(receiving.total));
                for piece in many {
                    joined.extend_from_slice(piece);
                }
                joined.freeze()
            }
        };
        for shape in receiving.shapes {
            receiving.append.lines.push(match shape {
                Shape::Whole(len) => Line::Whole(data.split_to(data_len(len))),
                Shape::Stub {
                    prefix,
                    suffix,
                    len,
                    digest,
                } => Line::Stub {
                    prefix: data.split_to(data_len(prefix)),
                    suffix: data.split_to(data_len(suffix)),
                    len,
                    digest,
                },
            });
        }
        Some(Request::Append {
            path: receiving.path,
            append: receiving.append,
            reply: AppendReply { id: receiving.id },
        })
    }

    fn answer(&mut self, id: u64, body: ingest_response::Body) {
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
            self.send(ingest_server_message::Body::Response(v1::IngestResponse {
                id,
                body: Some(body),
            }));
        }
        if let Some(reason) = self.closing
            && self.pending.is_empty()
            && self.receiving.is_none()
        {
            self.end(reason);
        }
    }

    fn violated(&mut self, error: Error) -> Error {
        self.receiving = None;
        self.pending.clear();
        self.end(Reason::Protocol);
        error
    }

    fn end(&mut self, reason: Reason) {
        if !self.ended {
            self.send(ingest_server_message::Body::End(end_to_wire(reason)));
            self.ended = true;
        }
    }

    fn send(&mut self, body: ingest_server_message::Body) {
        if !self.ended {
            write_message(&mut self.out, &IngestServerMessage { body: Some(body) })
                .expect("server messages are smaller than the cap");
        }
    }
}

/// Converts a length of data that arrived, so that it fits in memory.
fn data_len(len: u64) -> usize {
    usize::try_from(len).expect("no longer than the data received")
}
