use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use taipe_core::log::{self, Appended, Digest};
use taipe_proto::ingest::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, ingest_client_message,
    ingest_request, ingest_response, ingest_server_message,
};

use super::budget::{Lease, Share};
use super::client::IngestClient;
use super::{
    AppendFailure, Budget, Error, Failure, LINE_COST, Limits, MAX_DATA, Reason, Shape, ShapeError,
    Violation, Wire, check_path, harness,
};
use crate::auth::{MAC_LEN, Method, Sent};
use crate::message::{Framed, MessageReader, write_message};

/// The server's end of one ingest connection.
///
/// Every request read gets at most one answer, and answers leave in the
/// order of their requests whatever order they are given in; one abandoned,
/// and those read after it, get none. A request is handed out once its
/// `Mac` has arrived, with its messages as they arrived, for its worker to
/// read again; the server checks their shape, and not their `Mac`.
///
/// Each request takes what it costs from a [`Budget`] when its header is
/// read: a head 256 bytes and its path, an append what its lines cost
/// against the ceiling, its path and its harness name; and gives it back
/// when it is answered. A connection holding its fair part of the budget,
/// or as much as would leave too little room for the largest request, is
/// not read until it holds less, so that collectors sending much leave room
/// for those sending little. One that does not fit is answered
/// [`Failure::Busy`], its data read and dropped, and so is every later one
/// until the wait it suggests has passed: the requests the collector sent
/// before it saw the refusal arrive within a round trip, and its retry after
/// the wait.
pub struct IngestServer {
    limits: Limits,
    share: Rc<Share>,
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

/// A request whose messages, or whose `Mac`, are still arriving.
struct Receiving {
    id: u64,
    /// Bytes of data still to arrive: zero once only the `Mac` is.
    left: usize,
    /// The request as it is held to be handed out; `None` for one already
    /// answered, whose messages are read and dropped.
    held: Option<Held>,
}

/// A request being read whole, to be handed out.
struct Held {
    kind: Kind,
    /// Where the path it names lies in `bytes`.
    path: Range<usize>,
    lease: Lease,
    bytes: BytesMut,
}

#[derive(Clone, Copy)]
enum Kind {
    Head,
    Append,
}

impl Kind {
    fn method(self) -> Method {
        match self {
            Self::Head => Method::Head,
            Self::Append => Method::Append,
        }
    }
}

/// A request read whole, with the path it names, as raw bytes: a slice of
/// its messages as sent.
#[derive(Debug)]
pub enum Request {
    Head {
        path: Bytes,
        sent: Sent,
        reply: HeadReply,
    },
    Append {
        path: Bytes,
        sent: Sent,
        reply: AppendReply,
    },
}

impl Request {
    /// Returns the request as its client sent it.
    #[must_use]
    pub fn sent(&self) -> &Sent {
        match self {
            Self::Head { sent, .. } | Self::Append { sent, .. } => sent,
        }
    }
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
    #[must_use]
    pub fn cost(&self) -> u64 {
        self.lease.cost()
    }
}

impl AppendReply {
    #[must_use]
    pub fn cost(&self) -> u64 {
        self.lease.cost()
    }
}

impl IngestServer {
    /// Opens a connection whose reply announced `limits`, holding its
    /// requests against `budget`.
    ///
    /// # Panics
    ///
    /// Panics if `limits` has a zero ceiling or cap.
    #[must_use]
    pub fn new(limits: Limits, budget: Rc<Budget>) -> Self {
        assert!(limits.line_ceiling > 0 && limits.max_in_flight > 0);
        Self {
            limits,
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
        }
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

    /// Returns the next request whose messages and `Mac` have all arrived,
    /// unless the cap on requests in flight is reached. `now` is when its
    /// bytes arrived, which decides whether a refusal to take more is over.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the collector
    /// broke the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self, now: Instant) -> Result<Option<Request>, Error> {
        self.now = now;
        while !self.ended && !self.client_ended && (self.receiving.is_some() || self.has_room()) {
            let framed = match self.reader.next_framed::<IngestClientMessage>() {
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
    /// every request read is answered. A request whose messages or `Mac` are
    /// still arriving is dropped unanswered.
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

    /// Leaves the head request `reply` answers, and every request read after
    /// it, unanswered, and ends the connection with `PROTOCOL` once the
    /// requests before it are answered, unless it was closed with another
    /// reason before.
    pub fn abandon_head(&mut self, HeadReply { id, lease }: HeadReply) {
        self.abandon(id, lease);
    }

    /// Leaves the append `reply` answers unanswered, as
    /// [`Self::abandon_head`] does.
    pub fn abandon_append(&mut self, AppendReply { id, lease }: AppendReply) {
        self.abandon(id, lease);
    }

    /// Gives back what request `id` holds of the budget, and abandons it as
    /// [`Self::abandon_head`] says.
    fn abandon(&mut self, id: u64, lease: Lease) {
        drop(lease);
        self.pending.retain(|slot| slot.id < id);
        self.close(Reason::Protocol);
    }

    fn has_room(&self) -> bool {
        self.closing.is_none()
            && self.pending.len() < self.limits.max_in_flight as usize
            && self.share.may_read(self.limits.largest_request())
    }

    /// Returns where `field`, decoded from `message` without a copy, lies in
    /// it; an empty field, which need not point into `message`, at `0..0`.
    fn range_of(message: &Bytes, field: &Bytes) -> Range<usize> {
        if field.is_empty() {
            return 0..0;
        }
        let start = field
            .as_ptr()
            .addr()
            .checked_sub(message.as_ptr().addr())
            .filter(|start| start + field.len() <= message.len())
            .expect("prost decodes a `bytes` field as a slice of its message");
        start..start + field.len()
    }

    fn receive(
        &mut self,
        framed: Framed<IngestClientMessage>,
    ) -> Result<Option<Request>, Violation> {
        let minimal = framed.is_minimal();
        let Framed { message, bytes } = framed;
        let body = message.body.ok_or(Violation::UnknownBody)?;
        match (
            body,
            self.receiving.as_ref().map(|receiving| receiving.left),
        ) {
            (ingest_client_message::Body::Data(data), Some(left)) if left > 0 => {
                self.data(&data.data, &bytes, minimal)
            }
            (ingest_client_message::Body::Mac(mac), Some(0)) => self.mac(&mac),
            (_, Some(0)) => Err(Violation::MacExpected),
            (_, Some(_)) => Err(Violation::DataExpected),
            (ingest_client_message::Body::Data(_), None) => Err(Violation::UnexpectedData),
            (ingest_client_message::Body::Mac(_), None) => Err(Violation::UnexpectedMac),
            (ingest_client_message::Body::End(_), None) => {
                self.client_ended = true;
                self.closing.get_or_insert(Reason::Done);
                self.flush();
                Ok(None)
            }
            (ingest_client_message::Body::Request(request), None) => {
                self.request(request, &bytes, minimal)
            }
        }
    }

    fn request(
        &mut self,
        request: v1::IngestRequest,
        bytes: &Bytes,
        minimal: bool,
    ) -> Result<Option<Request>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        if self.busy.is_some_and(|(_, until)| self.now >= until) {
            self.busy = None;
        }
        let (kind, path, cost, total) = match request.body {
            None => {
                self.pending.push_back(Slot {
                    id,
                    answer: Some(ingest_response::Body::Failure(Failure::Unsupported.into())),
                });
                self.receiving = Some(Receiving {
                    id,
                    left: 0,
                    held: None,
                });
                self.flush();
                return Ok(None);
            }
            Some(ingest_request::Body::Head(head)) => {
                check_path(&head.path)?;
                let cost = LINE_COST.saturating_add(head.path.len() as u64);
                (Kind::Head, Self::range_of(bytes, &head.path), cost, 0)
            }
            Some(ingest_request::Body::Append(append)) => {
                check_path(&append.path)?;
                let named = (append.path.len() + append.harness.len()) as u64;
                harness(append.harness)?;
                let shapes = append
                    .lines
                    .iter()
                    .map(Shape::from_wire)
                    .collect::<Result<Vec<_>, _>>()?;
                let total = Shape::check_all(&shapes, self.limits.line_ceiling)?;
                Digest::from_wire(&append.before)?;
                Digest::from_wire(&append.after)?;
                let cost = Shape::cost(&shapes, total).saturating_add(named);
                let total = usize::try_from(total).map_err(|_| ShapeError::AppendTooLarge)?;
                (
                    Kind::Append,
                    Self::range_of(bytes, &append.path),
                    cost,
                    total,
                )
            }
        };
        if !minimal {
            return Err(Violation::Unminimal);
        }
        let held = self.admit(id, cost).map(|lease| {
            self.pending.push_back(Slot { id, answer: None });
            let mut held =
                BytesMut::with_capacity(bytes.len() + IngestClient::data_messages_len(total));
            held.extend_from_slice(bytes);
            Held {
                kind,
                path,
                lease,
                bytes: held,
            }
        });
        self.receiving = Some(Receiving {
            id,
            left: total,
            held,
        });
        self.flush();
        Ok(None)
    }

    fn data(
        &mut self,
        data: &[u8],
        bytes: &Bytes,
        minimal: bool,
    ) -> Result<Option<Request>, Violation> {
        let receiving = self
            .receiving
            .as_mut()
            .expect("data is read only while an append's data arrives");
        if data.len() > receiving.left {
            return Err(Violation::DataOverrun);
        }
        if data.len() != receiving.left.min(MAX_DATA) {
            return Err(Violation::DataSplit);
        }
        if !minimal {
            return Err(Violation::Unminimal);
        }
        receiving.left -= data.len();
        if let Some(held) = &mut receiving.held {
            held.bytes.extend_from_slice(bytes);
        }
        Ok(None)
    }

    /// Takes the `Mac` of the request being received, and returns the
    /// request unless it was answered already.
    fn mac(&mut self, mac: &v1::Mac) -> Result<Option<Request>, Violation> {
        let mac = <[u8; MAC_LEN]>::try_from(&mac.tag[..]).map_err(|_| Violation::MacLength)?;
        let receiving = self
            .receiving
            .take()
            .expect("a MAC is read only after its request");
        self.flush();
        let Some(Held {
            kind,
            path,
            lease,
            bytes,
        }) = receiving.held
        else {
            return Ok(None);
        };
        let bytes = bytes.freeze();
        let path = bytes.slice(path);
        let (id, method) = (receiving.id, kind.method());
        let sent = Sent {
            method,
            id,
            hash: *blake3::hash(&bytes).as_bytes(),
            bytes,
            mac,
        };
        Ok(Some(match kind {
            Kind::Head => Request::Head {
                path,
                sent,
                reply: HeadReply { id, lease },
            },
            Kind::Append => Request::Append {
                path,
                sent,
                reply: AppendReply { id, lease },
            },
        }))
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
