use std::collections::VecDeque;

use bytes::Bytes;
use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len};
use taipe_core::log::{self, Appended, Corrupt, Line};
use taipe_proto::ingest::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, end, failure,
    ingest_client_message, ingest_request, ingest_response, ingest_server_message,
};

use super::{
    AppendFailure, Error, Failure, Limits, MAX_DATA, MAX_HARNESS, MAX_PATH, Reason, Shape,
    ShapeError, Violation, Wire,
};
use crate::auth::{ConnectionKeys, MAC_LEN, Method};
use crate::message::{self, Framed, MAX_MESSAGE, MessageReader, write_message};
use crate::noise::HASH_LEN;

/// The collector's end of one ingest connection.
///
/// It acts on a message the server sends with a `Mac` only once the `Mac`
/// verifies under the connection's response key, and fails the connection
/// on one that does not, or that is missing or out of place. The few that
/// leave a request's outcome unknown arrive without a `Mac`
/// (docs/spec/wire.md "Response MACs"): the front could have made them.
pub struct IngestClient {
    reader: MessageReader,
    out: Vec<u8>,
    limits: Limits,
    keys: ConnectionKeys,
    next_id: u64,
    pending: VecDeque<Pending>,
    /// The message read whose `Mac` is still to arrive.
    held: Option<Held>,
    finished: bool,
    ended: bool,
}

/// A request in flight: its id and method, and the hash of its messages
/// as sent, which the `Mac` of its answer covers.
struct Pending {
    id: u64,
    kind: Kind,
    hash: [u8; HASH_LEN],
}

/// A message read that needs a `Mac`, with its bytes, prefix excluded.
enum Held {
    Response {
        response: v1::IngestResponse,
        bytes: Bytes,
    },
    End {
        end: v1::End,
        bytes: Bytes,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Head,
    Append,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Head {
        id: u64,
        answer: Result<Option<log::Head>, Failure>,
    },
    Append {
        id: u64,
        answer: Result<Appended, AppendFailure>,
    },
    /// The server's last message, sent without a `Mac`; requests still
    /// unanswered have an unknown outcome.
    End(Reason),
    /// The server's last message, with a `Mac`: a connection of the same
    /// identity whose hello was sent at `hello`, by its client's clock, was
    /// admitted.
    Fenced { hello: jiff::Timestamp },
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("at the cap on requests in flight, or finished")]
    NotReady,
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("the request does not fit one message")]
    TooLarge,
    #[error("the path is longer than {MAX_PATH} bytes")]
    PathTooLong,
    #[error("the harness name is longer than {MAX_HARNESS} bytes")]
    HarnessTooLong,
}

impl IngestClient {
    /// Field of `AppendData` in `IngestClientMessage`, and of the bytes in
    /// `AppendData`, as `ingest.proto` numbers them.
    const DATA_FIELD: u32 = 2;
    const DATA_BYTES_FIELD: u32 = 1;
    /// Field of the lines' headers in `AppendRequest`, as `ingest.proto`
    /// numbers it.
    const LINES_FIELD: u32 = 7;

    /// Most bytes the headers of an append's lines take, as
    /// [`Self::line_header_len`] counts them, in a request that fits one
    /// message whatever its path, harness name and numbers: [`MAX_MESSAGE`]
    /// less the keys and the lengths, three bytes each, of the request and
    /// its append, the widest id, the longest path and harness name, the
    /// widest generation and start, and `before` and `after`.
    pub const MAX_LINE_HEADERS: usize = MAX_MESSAGE
        - 2 * (1 + 3)
        - (1 + 10)
        - (1 + 2 + MAX_PATH)
        - (1 + 1 + MAX_HARNESS)
        - (1 + 5)
        - (1 + 10)
        - 2 * (1 + 1 + 32);

    /// Returns the bytes `line`'s header takes in its append's request.
    #[must_use]
    pub fn line_header_len(line: &Line) -> usize {
        prost::encoding::message::encoded_len(Self::LINES_FIELD, &Shape::of(line).to_wire())
    }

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

    /// Asks for the head of the stream of the file at `path`, and returns the
    /// request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`], and
    /// [`SendError::PathTooLong`] past [`MAX_PATH`].
    pub fn head(&mut self, path: &[u8]) -> Result<u64, SendError> {
        if !self.can_send() {
            return Err(SendError::NotReady);
        }
        let path = checked_path(path)?;
        let id = self.next_id;
        let start = self.out.len();
        self.send_request(id, ingest_request::Body::Head(v1::HeadRequest { path }))
            .map_err(|_| SendError::TooLarge)?;
        self.sent(start, id, Kind::Head);
        Ok(id)
    }

    /// Appends to the stream of the file at `path`, and returns the request's
    /// id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`],
    /// [`SendError::PathTooLong`] or [`SendError::HarnessTooLong`] past
    /// [`MAX_PATH`] or [`MAX_HARNESS`], [`SendError::Shape`] if the lines do
    /// not fit the server's line ceiling, and [`SendError::TooLarge`] if the
    /// request without its data does not fit one message, which it does
    /// when its lines' headers take at most [`Self::MAX_LINE_HEADERS`]
    /// bytes. Nothing is sent on an error.
    pub fn append(&mut self, path: &[u8], append: &log::Append) -> Result<u64, SendError> {
        if !self.can_send() {
            return Err(SendError::NotReady);
        }
        let path = checked_path(path)?;
        if append.harness.0.len() > MAX_HARNESS {
            return Err(SendError::HarnessTooLong);
        }
        let shapes: Vec<Shape> = append.lines.iter().map(Shape::of).collect();
        Shape::check_all(&shapes, self.limits.line_ceiling)?;
        let id = self.next_id;
        let start = self.out.len();
        self.send_request(
            id,
            ingest_request::Body::Append(v1::AppendRequest {
                path,
                harness: append.harness.0.clone(),
                generation: append.generation,
                start: append.start,
                before: append.before.to_wire(),
                after: append.after.to_wire(),
                lines: shapes.iter().map(|shape| shape.to_wire()).collect(),
            }),
        )
        .map_err(|_| SendError::TooLarge)?;
        self.send_data(&append.lines);
        self.sent(start, id, Kind::Append);
        Ok(id)
    }

    /// Sends the collector's `End`; the server answers what it read, then
    /// ends too.
    pub fn finish(&mut self) {
        if !self.finished && !self.ended {
            self.send(ingest_client_message::Body::End(Reason::Done.into()));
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

    fn read_event(&mut self) -> Result<Option<Event>, Error> {
        while let Some(framed) = self.reader.next_framed::<IngestServerMessage>()? {
            if let Some(event) = self.receive(framed)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// Takes the message `framed`: acts on one sent without a `Mac`, holds
    /// any other until its `Mac`, and acts on the message held once its
    /// `Mac` verifies.
    fn receive(&mut self, framed: Framed<IngestServerMessage>) -> Result<Option<Event>, Violation> {
        let bytes = framed.body();
        let body = framed.message.body.ok_or(Violation::UnknownBody)?;
        if let Some(held) = self.held.take() {
            let ingest_server_message::Body::Mac(mac) = body else {
                return Err(Violation::MacExpected);
            };
            let tag = <[u8; MAC_LEN]>::try_from(&mac.tag[..]).map_err(|_| Violation::MacLength)?;
            return match held {
                Held::Response { response, bytes } => {
                    let pending = self
                        .pending
                        .front()
                        .ok_or(Violation::Unsolicited { id: response.id })?;
                    if !self.keys.response.verifies_response(
                        pending.id,
                        &pending.hash,
                        &bytes,
                        &tag,
                    ) {
                        return Err(Violation::Mac);
                    }
                    self.response(response).map(Some)
                }
                Held::End { end, bytes } => {
                    if !self.keys.response.verifies_end(&bytes, &tag) {
                        return Err(Violation::Mac);
                    }
                    Ok(Some(self.end(&end)))
                }
            };
        }
        let unauthenticated = Self::is_unauthenticated(&body);
        match body {
            ingest_server_message::Body::Mac(_) => Err(Violation::UnexpectedMac),
            ingest_server_message::Body::Response(response) if unauthenticated => {
                self.response(response).map(Some)
            }
            ingest_server_message::Body::End(end) if unauthenticated => Ok(Some(self.end(&end))),
            ingest_server_message::Body::Response(response) => {
                self.held = Some(Held::Response { response, bytes });
                Ok(None)
            }
            ingest_server_message::Body::End(end) => {
                self.held = Some(Held::End { end, bytes });
                Ok(None)
            }
        }
    }

    /// Returns whether the server sends `body` without a `Mac`.
    fn is_unauthenticated(body: &ingest_server_message::Body) -> bool {
        match body {
            ingest_server_message::Body::Response(v1::IngestResponse {
                body: Some(ingest_response::Body::Failure(failure)),
                ..
            }) => matches!(
                failure::Reason::try_from(failure.reason),
                Ok(failure::Reason::Busy
                    | failure::Reason::Unavailable
                    | failure::Reason::Unsupported)
            ),
            ingest_server_message::Body::End(end) => end.reason != end::Reason::Fenced as i32,
            ingest_server_message::Body::Response(_) | ingest_server_message::Body::Mac(_) => false,
        }
    }

    fn end(&mut self, end: &v1::End) -> Event {
        self.ended = true;
        let reason = match end::Reason::try_from(end.reason) {
            Ok(end::Reason::Fenced) => {
                let nanos = i128::from(end.fencing_hello_ns);
                return Event::Fenced {
                    hello: jiff::Timestamp::from_nanosecond(nanos)
                        .expect("a u64 of nanoseconds since the epoch is a timestamp"),
                };
            }
            Ok(end::Reason::Done) => Reason::Done,
            Ok(end::Reason::Shutdown) => Reason::Shutdown,
            Ok(end::Reason::Protocol) => Reason::Protocol,
            Ok(end::Reason::Busy) => Reason::Busy {
                retry_after_ms: end.retry_after_ms,
            },
            Ok(end::Reason::Expired) => Reason::Expired,
            Ok(end::Reason::Unspecified) | Err(_) => Reason::Unspecified,
        };
        Event::End(reason)
    }

    fn response(&mut self, response: v1::IngestResponse) -> Result<Event, Violation> {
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
            (Kind::Head, Some(ingest_response::Body::Head(head))) => Event::Head {
                id,
                answer: Ok(head.head.as_ref().map(log::Head::from_wire).transpose()?),
            },
            (Kind::Head, Some(ingest_response::Body::Failure(failure))) => Event::Head {
                id,
                answer: Err(failure.into()),
            },
            (Kind::Append, Some(ingest_response::Body::Append(append))) => Event::Append {
                id,
                answer: Self::append_outcome(append.outcome.ok_or(Violation::WrongKind { id })?)?,
            },
            (Kind::Append, Some(ingest_response::Body::Failure(failure))) => Event::Append {
                id,
                answer: Err(Failure::from(failure).into()),
            },
            _ => return Err(Violation::WrongKind { id }),
        };
        self.pending.pop_front();
        Ok(event)
    }

    /// Returns the append's answer an `AppendResponse` carries.
    fn append_outcome(
        outcome: append_response::Outcome,
    ) -> Result<Result<Appended, AppendFailure>, Violation> {
        Ok(match outcome {
            append_response::Outcome::Committed(head) => {
                Ok(Appended::Committed(log::Head::from_wire(&head)?))
            }
            append_response::Outcome::Duplicate(head) => {
                Ok(Appended::Duplicate(log::Head::from_wire(&head)?))
            }
            append_response::Outcome::Conflict(head) => {
                Ok(Appended::Conflict(log::Head::from_wire(&head)?))
            }
            append_response::Outcome::Corrupt(corrupt) => {
                Err(AppendFailure::Corrupt(Corrupt::from_wire(&corrupt)?))
            }
        })
    }

    /// Sends the `Mac` of request `id`, whose messages are the output from
    /// `start` on, and counts the request in flight.
    fn sent(&mut self, start: usize, id: u64, kind: Kind) {
        let method = match kind {
            Kind::Head => Method::Head,
            Kind::Append => Method::Append,
        };
        let hash = *blake3::hash(&self.out[start..]).as_bytes();
        let mac = self.keys.request.mac(method, id, &hash);
        self.send(ingest_client_message::Body::Mac(v1::Mac {
            tag: Bytes::copy_from_slice(&mac),
        }));
        self.pending.push_back(Pending { id, kind, hash });
        self.next_id += 1;
    }

    fn send_request(&mut self, id: u64, body: ingest_request::Body) -> Result<(), message::Error> {
        let message = IngestClientMessage {
            body: Some(ingest_client_message::Body::Request(v1::IngestRequest {
                id,
                body: Some(body),
            })),
        };
        write_message(&mut self.out, &message)
    }

    /// Writes the lines' bytes as `AppendData` messages of up to [`MAX_DATA`]
    /// bytes each, copying them straight into the output.
    fn send_data(&mut self, lines: &[Line]) {
        let slices = || {
            lines.iter().flat_map(|line| match line {
                Line::Whole(bytes) => [bytes.as_ref(), &[], &[]],
                Line::Stub(stub) => [
                    stub.prefix().as_ref(),
                    stub.suffix(),
                    stub.chaining_values(),
                ],
            })
        };
        let mut left: usize = slices().map(<[u8]>::len).sum();
        let mut in_message = 0;
        for mut slice in slices() {
            while !slice.is_empty() {
                if in_message == 0 {
                    in_message = left.min(MAX_DATA);
                    Self::write_data_prefix(&mut self.out, in_message);
                }
                let (now, later) = slice.split_at(slice.len().min(in_message));
                self.out.extend_from_slice(now);
                slice = later;
                in_message -= now.len();
                left -= now.len();
            }
        }
    }

    fn send(&mut self, body: ingest_client_message::Body) {
        write_message(&mut self.out, &IngestClientMessage { body: Some(body) })
            .expect("data, MAC and end messages fit one message");
    }

    /// Returns the bytes the `AppendData` messages carrying `total` bytes
    /// of an append take as [`Self::append`] sends them, prefixes included:
    /// each carries [`MAX_DATA`] bytes, but the last, which carries the
    /// rest.
    pub(super) fn data_messages_len(total: usize) -> usize {
        let (full, rest) = (total / MAX_DATA, total % MAX_DATA);
        let last = if rest > 0 {
            Self::data_message_len(rest)
        } else {
            0
        };
        full * Self::data_message_len(MAX_DATA) + last
    }

    /// Returns the bytes an `AppendData` message carrying `len` bytes takes,
    /// prefix included.
    fn data_message_len(len: usize) -> usize {
        let outer = Self::data_lens(len).1;
        encoded_len_varint(outer as u64) + outer
    }

    /// Returns the lengths of the `AppendData` that carries `len` bytes, and
    /// of the `IngestClientMessage` that holds it.
    fn data_lens(len: usize) -> (usize, usize) {
        let inner = key_len(Self::DATA_BYTES_FIELD) + encoded_len_varint(len as u64) + len;
        let outer = key_len(Self::DATA_FIELD) + encoded_len_varint(inner as u64) + inner;
        (inner, outer)
    }

    /// Writes what precedes `len` bytes of data in an `IngestClientMessage`
    /// holding one `AppendData`: the message's length prefix and the two
    /// fields' keys and lengths.
    fn write_data_prefix(out: &mut Vec<u8>, len: usize) {
        let (inner, outer) = Self::data_lens(len);
        debug_assert!(outer <= MAX_MESSAGE);
        encode_varint(outer as u64, out);
        encode_key(Self::DATA_FIELD, WireType::LengthDelimited, out);
        encode_varint(inner as u64, out);
        encode_key(Self::DATA_BYTES_FIELD, WireType::LengthDelimited, out);
        encode_varint(len as u64, out);
    }
}

fn checked_path(path: &[u8]) -> Result<Bytes, SendError> {
    if path.len() > MAX_PATH {
        return Err(SendError::PathTooLong);
    }
    Ok(Bytes::copy_from_slice(path))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn the_widest_append_whose_line_headers_take_their_bound_is_one_message_long() {
        let header = |len| v1::LineHeader {
            kind: Some(v1::line_header::Kind::Whole(len)),
        };
        let (short, longer) = (header(1), header(128));
        let short_len = prost::encoding::message::encoded_len(IngestClient::LINES_FIELD, &short);
        let longer_len = prost::encoding::message::encoded_len(IngestClient::LINES_FIELD, &longer);
        let longer_lines = IngestClient::MAX_LINE_HEADERS % short_len;
        let short_lines = (IngestClient::MAX_LINE_HEADERS - longer_lines * longer_len) / short_len;
        let mut lines = vec![longer; longer_lines];
        lines.extend(vec![short; short_lines]);
        let message = IngestClientMessage {
            body: Some(ingest_client_message::Body::Request(v1::IngestRequest {
                id: u64::MAX,
                body: Some(ingest_request::Body::Append(v1::AppendRequest {
                    path: vec![b'p'; MAX_PATH].into(),
                    harness: "h".repeat(MAX_HARNESS),
                    generation: u32::MAX,
                    start: u64::MAX,
                    before: vec![1; 32].into(),
                    after: vec![2; 32].into(),
                    lines,
                })),
            })),
        };
        assert_eq!(prost::Message::encoded_len(&message), MAX_MESSAGE);
    }

    #[test]
    fn data_framing_matches_prosts_encoding() {
        for len in [1, 127, 128, 16_383, 16_384, MAX_DATA] {
            let data = vec![7; len];
            let mut expected = Vec::new();
            write_message(
                &mut expected,
                &IngestClientMessage {
                    body: Some(ingest_client_message::Body::Data(v1::AppendData {
                        data: Bytes::from(data.clone()),
                    })),
                },
            )
            .unwrap();
            let mut written = Vec::new();
            IngestClient::write_data_prefix(&mut written, len);
            written.extend_from_slice(&data);
            assert_eq!(written, expected, "{len} bytes");
        }
    }
}
