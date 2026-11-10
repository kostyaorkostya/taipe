use std::collections::VecDeque;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use taipe_core::log::{self, Appended, Digest};
use taipe_proto::ingest::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, ingest_client_message,
    ingest_request, ingest_response, ingest_server_message,
};

use super::budget::{Lease, Share};
use super::{
    AppendFailure, Budget, Error, Failure, Hello, LINE_COST, Reason, Shape, ShapeError, Violation,
    Wire, harness, path,
};
use crate::message::{MessageReader, write_message};

/// The server's end of one ingest connection.
///
/// Every request read gets exactly one answer, and answers leave in the
/// order of their requests whatever order they are given in.
///
/// Each request takes what it costs from a [`Budget`] when its header is read,
/// and gives it back when it is answered. A connection holding its fair part
/// of the budget is not read until it holds less, so that collectors sending
/// much leave room for those sending little. One that does not fit is
/// answered [`Failure::Busy`], its data read and dropped, and so is every
/// later one until the wait it suggests has passed: the requests the
/// collector sent before it saw the refusal arrive within a round trip, and
/// its retry after the wait.
pub struct IngestServer {
    hello: Hello,
    share: Share,
    /// While refusing requests, the wait suggested to the collector and when
    /// it ends.
    busy: Option<(u32, Instant)>,
    /// When the requests being read arrived, as the caller last said.
    now: Instant,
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
    total: usize,
    received: usize,
    /// What the append holds of the budget; without one it was refused, and
    /// its data is dropped as it arrives.
    lease: Option<Lease>,
    data: BytesMut,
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
    lease: Lease,
}

#[must_use]
#[derive(Debug)]
pub struct AppendReply {
    id: u64,
    lease: Lease,
}

impl HeadReply {
    /// Returns what the request counts against the budget, which is what
    /// it is taken to cost the worker.
    #[must_use]
    pub fn cost(&self) -> u64 {
        self.lease.cost()
    }
}

impl AppendReply {
    /// Returns what the append counts against the budget, its bytes and
    /// [`LINE_COST`] per line, which is what it is taken to cost the worker.
    #[must_use]
    pub fn cost(&self) -> u64 {
        self.lease.cost()
    }
}

impl IngestServer {
    /// Opens a connection whose first output is `hello`, holding its requests
    /// against `budget`.
    ///
    /// # Panics
    ///
    /// Panics if `hello` announces a zero ceiling or cap.
    #[must_use]
    pub fn new(hello: Hello, budget: Rc<Budget>) -> Self {
        assert!(hello.line_ceiling > 0 && hello.max_in_flight > 0);
        let mut server = Self {
            hello,
            share: Share::new(budget),
            busy: None,
            now: Instant::now(),
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            receiving: None,
            pending: VecDeque::new(),
            closing: None,
            client_ended: false,
            ended: false,
        };
        server.send(ingest_server_message::Body::Hello(hello.into()));
        server
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended && !self.client_ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the collector.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        if out.is_empty() {
            std::mem::swap(out, &mut self.out);
        } else {
            out.append(&mut self.out);
        }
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
    /// requests in flight is reached. `now` is when its bytes arrived, which
    /// decides whether a refusal to take more is over.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the collector
    /// broke the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self, now: Instant) -> Result<Option<Request>, Error> {
        self.now = now;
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
                head: head.as_ref().map(Wire::to_wire),
            }),
            Err(failure) => ingest_response::Body::Failure(failure.into()),
        };
        self.answer(reply.id, body);
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer_append(&mut self, reply: AppendReply, answer: Result<Appended, AppendFailure>) {
        let outcome = match answer {
            Ok(Appended::Committed(head)) => append_response::Outcome::Committed(head.to_wire()),
            Ok(Appended::Duplicate(head)) => append_response::Outcome::Duplicate(head.to_wire()),
            Ok(Appended::Conflict(head)) => append_response::Outcome::Conflict(head.to_wire()),
            Err(AppendFailure::Corrupt(corrupt)) => {
                append_response::Outcome::Corrupt(corrupt.to_wire())
            }
            Err(AppendFailure::Failure(failure)) => {
                self.answer(reply.id, ingest_response::Body::Failure(failure.into()));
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
        self.closing.is_none()
            && self.pending.len() < self.hello.max_in_flight as usize
            && self.share.under_fair_part()
    }

    fn receive(&mut self, message: IngestClientMessage) -> Result<Option<Request>, Violation> {
        match message.body {
            None => Err(Violation::UnknownBody),
            Some(ingest_client_message::Body::Data(data)) => self.data(&data.data),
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
        if self.busy.is_some_and(|(_, until)| self.now >= until) {
            self.busy = None;
        }
        match request.body {
            None => {
                self.pending.push_back(Slot {
                    id,
                    answer: Some(ingest_response::Body::Failure(Failure::Unsupported.into())),
                });
                self.flush();
                Ok(None)
            }
            Some(ingest_request::Body::Head(head)) => {
                let path = path(&head.path)?;
                let cost = LINE_COST.saturating_add(head.path.len() as u64);
                let Some(lease) = self.admit(id, cost) else {
                    self.flush();
                    return Ok(None);
                };
                self.pending.push_back(Slot { id, answer: None });
                Ok(Some(Request::Head {
                    path,
                    reply: HeadReply { id, lease },
                }))
            }
            Some(ingest_request::Body::Append(append)) => {
                let path = path(&append.path)?;
                let harness = harness(append.harness)?;
                let shapes = append
                    .lines
                    .iter()
                    .map(Shape::from_wire)
                    .collect::<Result<Vec<_>, _>>()?;
                let total = Shape::check_all(&shapes, self.hello.line_ceiling)?;
                let lease = self.admit(id, Shape::cost(&shapes, total));
                let total = usize::try_from(total).map_err(|_| ShapeError::AppendTooLarge)?;
                if lease.is_some() {
                    self.pending.push_back(Slot { id, answer: None });
                }
                let capacity = if lease.is_some() { total } else { 0 };
                self.receiving = Some(Receiving {
                    id,
                    path,
                    append: log::Append {
                        harness,
                        generation: append.generation,
                        start: append.start,
                        before: Digest::from_wire(&append.before)?,
                        after: Digest::from_wire(&append.after)?,
                        lines: Vec::with_capacity(shapes.len()),
                    },
                    shapes,
                    total,
                    received: 0,
                    lease,
                    data: BytesMut::with_capacity(capacity),
                });
                self.flush();
                Ok(self.complete())
            }
        }
    }

    fn data(&mut self, data: &[u8]) -> Result<Option<Request>, Violation> {
        let receiving = self.receiving.as_mut().ok_or(Violation::UnexpectedData)?;
        if data.len() > receiving.total - receiving.received {
            return Err(Violation::DataOverrun);
        }
        receiving.received += data.len();
        if receiving.lease.is_some() {
            receiving.data.extend_from_slice(data);
        }
        Ok(self.complete())
    }

    /// Returns the append being received once all of its data has arrived,
    /// unless it was refused.
    fn complete(&mut self) -> Option<Request> {
        if self
            .receiving
            .as_ref()
            .is_none_or(|receiving| receiving.received < receiving.total)
        {
            return None;
        }
        let mut receiving = self.receiving.take()?;
        let lease = receiving.lease.take()?;
        self.flush();
        let mut data = receiving.data.freeze();
        for shape in receiving.shapes {
            receiving.append.lines.push(shape.take_line(&mut data));
        }
        Some(Request::Append {
            path: receiving.path,
            append: receiving.append,
            reply: AppendReply {
                id: receiving.id,
                lease,
            },
        })
    }

    /// Takes `cost` from the budget for request `id`, or, while refusing or
    /// once it does not fit, queues its answer as busy and returns `None`.
    fn admit(&mut self, id: u64, cost: u64) -> Option<Lease> {
        let lease = match self.busy {
            Some(_) => None,
            None => self.share.take(cost),
        };
        if lease.is_none() {
            let now = self.now;
            let (retry_after_ms, _) = *self.busy.get_or_insert_with(|| {
                let retry_after_ms = self.share.budget().retry_after_ms();
                (
                    retry_after_ms,
                    now + Duration::from_millis(retry_after_ms.into()),
                )
            });
            self.pending.push_back(Slot {
                id,
                answer: Some(ingest_response::Body::Failure(
                    Failure::Busy { retry_after_ms }.into(),
                )),
            });
        }
        lease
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
            self.send(ingest_server_message::Body::End(reason.into()));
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
