use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;
use taipe_core::clock::Instant;

use bytes::{Bytes, BytesMut};
use taipe_core::log::Digest;
use taipe_proto::ingest::v1::{
    self, IngestClientMessage, IngestServerMessage, ingest_client_message, ingest_request,
    ingest_response, ingest_server_message,
};

use super::budget::{Lease, Share};
use super::client::IngestClient;
use super::{
    Budget, Error, Failure, LINE_COST, Limits, MAX_DATA, MIN_LINE_CEILING, Reason, Shape,
    ShapeError, Violation, Wire, check_path, harness,
};
use crate::auth::{Authenticated, MAC_LEN, Method, Sent};
use crate::message::{Framed, MessageReader, write_encoded, write_message};

/// The server's end of one ingest connection.
///
/// Every request read gets at most one answer, and answers leave in the
/// order of their requests whatever order they are given in; one abandoned,
/// and those read after it, get none. A request is handed out once its
/// `Mac` has arrived, with its messages as they arrived, for its worker to
/// read again; the server checks their shape, and not their `Mac`. It sends
/// the answers its worker MACs as they are, each followed by its `Mac`, and
/// makes only those sent without one.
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
    /// Requests answered busy since [`Self::take_refused`] last took them.
    refused: u64,
    reader: MessageReader,
    out: Vec<u8>,
    last_id: Option<u64>,
    receiving: Option<Receiving>,
    pending: VecDeque<Slot>,
    closing: Option<Closing>,
    client_ended: bool,
    truncated: bool,
    ended: bool,
}

/// Why an ingest connection ended, as observed by [`IngestServer`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CloseReason {
    Done,
    Expired,
    Fenced,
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
            Self::Expired => "expired",
            Self::Fenced => "fenced",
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
    Plain(ingest_response::Body),
    /// One its worker made and MAC'd.
    Authenticated(Authenticated),
}

/// How the connection ends once every request read is answered.
enum Closing {
    /// With an `End` the server makes, sent without a `Mac`.
    Plain(Reason),
    /// With the `End` with `FENCED` its worker made and MAC'd, once given.
    Fenced(Option<Authenticated>),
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
        reply: Reply,
    },
    Append {
        path: Bytes,
        sent: Sent,
        reply: Reply,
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

/// What answers one request, once.
#[must_use]
#[derive(Debug)]
pub struct Reply {
    id: u64,
    lease: Lease,
}

impl Reply {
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
    /// Panics if `limits` has a ceiling below [`MIN_LINE_CEILING`] or a zero
    /// cap.
    #[must_use]
    pub fn new(limits: Limits, budget: Rc<Budget>) -> Self {
        assert!(limits.line_ceiling >= MIN_LINE_CEILING && limits.max_in_flight > 0);
        Self {
            limits,
            share: Share::new(budget),
            busy: None,
            refused: 0,
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            receiving: None,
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

    /// Returns why the connection is closing or ended, or `None` while open.
    #[must_use]
    pub fn close_reason(&self) -> Option<CloseReason> {
        match &self.closing {
            Some(Closing::Plain(reason)) => Some(CloseReason::from(*reason)),
            Some(Closing::Fenced(_)) => Some(CloseReason::Fenced),
            None if self.truncated => Some(CloseReason::Eof),
            None => None,
        }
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
        while !self.ended && !self.client_ended && (self.receiving.is_some() || self.has_room()) {
            let framed = match self.reader.next_framed::<IngestClientMessage>() {
                Ok(Some(framed)) => framed,
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.violated(error.into())),
            };
            match self.receive(framed, now) {
                Ok(Some(request)) => return Ok(Some(request)),
                Ok(None) => {}
                Err(violation) => return Err(self.violated(violation.into())),
            }
        }
        Ok(None)
    }

    /// Returns how many requests the server answered busy since the last
    /// call, and counts again from zero.
    pub fn take_refused(&mut self) -> u64 {
        std::mem::take(&mut self.refused)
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
        self.truncated = true;
        Err(Error::Truncated)
    }

    /// Stops reading requests, and ends the connection with `reason` once
    /// every request read is answered. A request whose messages or `Mac` are
    /// still arriving is dropped unanswered.
    pub fn close(&mut self, reason: Reason) {
        self.stop(Closing::Plain(reason));
    }

    /// Stops reading requests as [`Self::close`] does, and ends the
    /// connection, once every request read is answered, with the `End`
    /// with `FENCED` that [`Self::fenced`] gives, unless it was closed with
    /// another reason before.
    pub fn fence(&mut self) {
        self.stop(Closing::Fenced(None));
    }

    /// Gives the `End` with `FENCED` its worker MAC'd for the connection,
    /// which ends it as [`Self::fence`] says; `None` if the worker gave
    /// none, when the connection ends at once without an `End`, as one cut
    /// short.
    pub fn fenced(&mut self, end: Option<Authenticated>) {
        if let Some(Closing::Fenced(waiting @ None)) = &mut self.closing {
            match end {
                Some(end) => {
                    *waiting = Some(end);
                    self.flush();
                }
                None => self.ended = true,
            }
        }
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

    /// Answers the request `reply` answers with `UNAVAILABLE`, sent without
    /// a `Mac`.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn unavailable(&mut self, reply: Reply) {
        let failure = ingest_response::Body::Failure(Failure::Unavailable.into());
        self.give(reply.id, Out::Plain(failure));
    }

    /// Answers the request `reply` answers with `denied`, the `DENIED` its
    /// worker MAC'd for it, leaves every request read after it unanswered,
    /// and ends the connection with `DONE` once it is answered, unless it
    /// was closed with another reason before.
    pub fn deny(&mut self, reply: Reply, denied: Authenticated) {
        self.pending.retain(|slot| slot.id <= reply.id);
        self.answer(reply, denied);
        self.close(Reason::Done);
    }

    /// Leaves the request `reply` answers, and every request read after it,
    /// unanswered, gives back what it holds of the budget, and ends the
    /// connection with `PROTOCOL` once the requests before it are answered,
    /// unless it was closed with another reason before.
    pub fn abandon(&mut self, Reply { id, lease }: Reply) {
        drop(lease);
        self.pending.retain(|slot| slot.id < id);
        self.close(Reason::Protocol);
    }

    fn stop(&mut self, closing: Closing) {
        if let Some(receiving) = self.receiving.take() {
            self.pending.retain(|slot| slot.id != receiving.id);
        }
        if !self.ended {
            self.closing.get_or_insert(closing);
        }
        self.flush();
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
        now: Instant,
    ) -> Result<Option<Request>, Violation> {
        let minimal = framed.is_minimal();
        let Framed { message, bytes, .. } = framed;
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
                self.closing.get_or_insert(Closing::Plain(Reason::Done));
                self.flush();
                Ok(None)
            }
            (ingest_client_message::Body::Request(request), None) => {
                self.request(request, &bytes, minimal, now)
            }
        }
    }

    fn request(
        &mut self,
        request: v1::IngestRequest,
        bytes: &Bytes,
        minimal: bool,
        now: Instant,
    ) -> Result<Option<Request>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        if self.busy.is_some_and(|(_, until)| now >= until) {
            self.busy = None;
        }
        let (kind, path, cost, total) = match request.body {
            None => {
                self.pending.push_back(Slot {
                    id,
                    answer: Some(Out::Plain(ingest_response::Body::Failure(
                        Failure::Unsupported.into(),
                    ))),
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
        let held = self.admit(id, cost, now).map(|lease| {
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
        let reply = Reply { id, lease };
        Ok(Some(match kind {
            Kind::Head => Request::Head { path, sent, reply },
            Kind::Append => Request::Append { path, sent, reply },
        }))
    }

    /// Takes `cost` from the budget for request `id`, read at `now`, or,
    /// while refusing or once it does not fit, queues its answer as busy and
    /// returns `None`.
    fn admit(&mut self, id: u64, cost: u64, now: Instant) -> Option<Lease> {
        let lease = match self.busy {
            Some(_) => None,
            None => self.share.take(cost),
        };
        if lease.is_none() {
            self.refused += 1;
            let (retry_after_ms, _) = *self.busy.get_or_insert_with(|| {
                let retry_after_ms = self.share.budget().retry_after_ms();
                (
                    retry_after_ms,
                    now + Duration::from_millis(retry_after_ms.into()),
                )
            });
            self.pending.push_back(Slot {
                id,
                answer: Some(Out::Plain(ingest_response::Body::Failure(
                    Failure::Busy { retry_after_ms }.into(),
                ))),
            });
        }
        lease
    }

    fn give(&mut self, id: u64, answer: Out) {
        if let Some(slot) = self.pending.iter_mut().find(|slot| slot.id == id) {
            slot.answer.get_or_insert(answer);
            self.flush();
        }
    }

    /// Sends the answers that have their turn, then the `End` once the
    /// connection is closing, nothing is left to answer and the `End` is
    /// known.
    fn flush(&mut self) {
        while let Some(answer) = self.pending.front_mut().and_then(|slot| slot.answer.take()) {
            let id = self.pending.pop_front().map_or(0, |slot| slot.id);
            match answer {
                Out::Plain(body) => {
                    self.send(ingest_server_message::Body::Response(v1::IngestResponse {
                        id,
                        body: Some(body),
                    }));
                }
                Out::Authenticated(answer) => self.send_authenticated(&answer),
            }
        }
        if !self.pending.is_empty() || self.receiving.is_some() {
            return;
        }
        match &mut self.closing {
            Some(Closing::Plain(reason)) => {
                let reason = *reason;
                self.end(reason);
            }
            Some(Closing::Fenced(end)) => {
                if let Some(end) = end.take() {
                    self.send_authenticated(&end);
                    self.ended = true;
                }
            }
            None => {}
        }
    }

    fn violated(&mut self, error: Error) -> Error {
        self.receiving = None;
        self.pending.clear();
        self.closing.get_or_insert(Closing::Plain(Reason::Protocol));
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

    /// Sends `message`, which its worker MAC'd, as it is, then its `Mac`.
    fn send_authenticated(&mut self, message: &Authenticated) {
        if !self.ended {
            write_encoded(&mut self.out, message.message())
                .expect("a worker's answers are smaller than the cap");
            self.send(ingest_server_message::Body::Mac(v1::Mac {
                tag: Bytes::copy_from_slice(message.tag()),
            }));
        }
    }
}
