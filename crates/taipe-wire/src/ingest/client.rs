use std::collections::VecDeque;
use std::path::Path;

use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len};
use taipe_core::log::{self, Appended, Corrupt, Line};
use taipe_proto::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, ingest_client_message,
    ingest_request, ingest_response, ingest_server_message,
};

use super::{
    AppendFailure, Error, Failure, Hello, MAX_DATA, Reason, Shape, ShapeError, Violation,
    check_shapes, digest, digest_bytes, end_from_wire, end_to_wire, failure_from_wire,
    head_from_wire, path_bytes,
};
use crate::message::{self, MAX_MESSAGE, MessageReader, write_message};

/// The collector's end of one ingest connection.
pub struct IngestClient {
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
    Head,
    Append,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Hello(Hello),
    Head {
        id: u64,
        answer: Result<Option<log::Head>, Failure>,
    },
    Append {
        id: u64,
        answer: Result<Appended, AppendFailure>,
    },
    /// The server's last message; requests still unanswered have an unknown
    /// outcome.
    End(Reason),
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("no hello yet, at the cap on requests in flight, or finished")]
    NotReady,
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("the request does not fit one message")]
    TooLarge,
}

impl Default for IngestClient {
    fn default() -> Self {
        Self::new()
    }
}

impl IngestClient {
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

    /// Asks for the head of the stream of the file at `path`, and returns the
    /// request's id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`], and
    /// [`SendError::TooLarge`] if the path does not fit one message.
    pub fn head(&mut self, path: &Path) -> Result<u64, SendError> {
        if !self.can_send() {
            return Err(SendError::NotReady);
        }
        let id = self.next_id;
        self.send_request(
            id,
            ingest_request::Body::Head(v1::HeadRequest {
                path: path_bytes(path),
            }),
        )
        .map_err(|_| SendError::TooLarge)?;
        self.sent(id, Kind::Head);
        Ok(id)
    }

    /// Appends to the stream of the file at `path`, and returns the request's
    /// id.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotReady`] unless [`Self::can_send`],
    /// [`SendError::Shape`] if the lines do not fit the server's line ceiling,
    /// and [`SendError::TooLarge`] if the request without its data does not
    /// fit one message. Nothing is sent then.
    pub fn append(&mut self, path: &Path, append: &log::Append) -> Result<u64, SendError> {
        let Some(hello) = self.hello.filter(|_| self.can_send()) else {
            return Err(SendError::NotReady);
        };
        let shapes: Vec<Shape> = append.lines.iter().map(Shape::of).collect();
        check_shapes(&shapes, hello.line_ceiling)?;
        let id = self.next_id;
        self.send_request(
            id,
            ingest_request::Body::Append(v1::AppendRequest {
                path: path_bytes(path),
                harness: append.harness.0.clone(),
                generation: append.generation,
                start: append.start,
                before: digest_bytes(append.before),
                after: digest_bytes(append.after),
                lines: shapes.iter().map(|shape| shape.to_wire()).collect(),
            }),
        )
        .map_err(|_| SendError::TooLarge)?;
        self.send_data(&append.lines);
        self.sent(id, Kind::Append);
        Ok(id)
    }

    /// Sends the collector's `End`; the server answers what it read, then
    /// ends too.
    pub fn finish(&mut self) {
        if !self.finished && !self.ended {
            self.send(ingest_client_message::Body::End(end_to_wire(Reason::Done)));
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
        let Some(message) = self.reader.next_message::<IngestServerMessage>()? else {
            return Ok(None);
        };
        let event = self.receive(message).inspect_err(|_| self.ended = true)?;
        Ok(Some(event))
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

    fn receive(&mut self, message: IngestServerMessage) -> Result<Event, Violation> {
        match message.body.ok_or(Violation::UnknownBody)? {
            ingest_server_message::Body::Hello(_) if self.hello.is_some() => {
                Err(Violation::SecondHello)
            }
            ingest_server_message::Body::Hello(announced) => {
                if announced.line_ceiling == 0 || announced.max_in_flight == 0 {
                    return Err(Violation::EmptyHello);
                }
                let announced = Hello {
                    line_ceiling: announced.line_ceiling,
                    max_in_flight: announced.max_in_flight,
                };
                self.hello = Some(announced);
                Ok(Event::Hello(announced))
            }
            _ if self.hello.is_none() => Err(Violation::NoHello),
            ingest_server_message::Body::Response(response) => self.response(response),
            ingest_server_message::Body::End(end) => {
                self.ended = true;
                Ok(Event::End(end_from_wire(end)))
            }
        }
    }

    fn response(&mut self, response: v1::IngestResponse) -> Result<Event, Violation> {
        let id = response.id;
        let Some(&(expected, kind)) = self.pending.front() else {
            return Err(Violation::Unsolicited { id });
        };
        if id != expected {
            return Err(Violation::Unsolicited { id });
        }
        let event = match (kind, response.body) {
            (Kind::Head, Some(ingest_response::Body::Head(head))) => Event::Head {
                id,
                answer: Ok(head.head.as_ref().map(head_from_wire).transpose()?),
            },
            (Kind::Head, Some(ingest_response::Body::Failure(failure))) => Event::Head {
                id,
                answer: Err(failure_from_wire(failure)),
            },
            (Kind::Append, Some(ingest_response::Body::Append(append))) => Event::Append {
                id,
                answer: append_outcome(append.outcome.ok_or(Violation::WrongKind { id })?)?,
            },
            (Kind::Append, Some(ingest_response::Body::Failure(failure))) => Event::Append {
                id,
                answer: Err(failure_from_wire(failure).into()),
            },
            _ => return Err(Violation::WrongKind { id }),
        };
        self.pending.pop_front();
        Ok(event)
    }

    fn sent(&mut self, id: u64, kind: Kind) {
        self.pending.push_back((id, kind));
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
                Line::Whole(bytes) => [bytes.as_ref(), &[]],
                Line::Stub { prefix, suffix, .. } => [prefix.as_ref(), suffix.as_ref()],
            })
        };
        let mut left: usize = slices().map(<[u8]>::len).sum();
        let mut in_message = 0;
        for mut slice in slices() {
            while !slice.is_empty() {
                if in_message == 0 {
                    in_message = left.min(MAX_DATA);
                    write_data_prefix(&mut self.out, in_message);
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
            .expect("data and end messages fit one message");
    }
}

fn append_outcome(
    outcome: append_response::Outcome,
) -> Result<Result<Appended, AppendFailure>, Violation> {
    Ok(match outcome {
        append_response::Outcome::Committed(head) => {
            Ok(Appended::Committed(head_from_wire(&head)?))
        }
        append_response::Outcome::Duplicate(head) => {
            Ok(Appended::Duplicate(head_from_wire(&head)?))
        }
        append_response::Outcome::Conflict(head) => Ok(Appended::Conflict(head_from_wire(&head)?)),
        append_response::Outcome::Corrupt(corrupt) => Err(AppendFailure::Corrupt(Corrupt {
            claimed: digest(&corrupt.claimed)?,
            computed: digest(&corrupt.computed)?,
        })),
    })
}

/// Field of `AppendData` in `IngestClientMessage`, and of the bytes in
/// `AppendData`, as `ingest.proto` numbers them.
const DATA_FIELD: u32 = 2;
const DATA_BYTES_FIELD: u32 = 1;

/// Writes what precedes `len` bytes of data in an `IngestClientMessage`
/// holding one `AppendData`: the message's length prefix and the two fields'
/// keys and lengths.
fn write_data_prefix(out: &mut Vec<u8>, len: usize) {
    let inner = key_len(DATA_BYTES_FIELD) + encoded_len_varint(len as u64) + len;
    let outer = key_len(DATA_FIELD) + encoded_len_varint(inner as u64) + inner;
    debug_assert!(outer <= MAX_MESSAGE);
    encode_varint(outer as u64, out);
    encode_key(DATA_FIELD, WireType::LengthDelimited, out);
    encode_varint(inner as u64, out);
    encode_key(DATA_BYTES_FIELD, WireType::LengthDelimited, out);
    encode_varint(len as u64, out);
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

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
            write_data_prefix(&mut written, len);
            written.extend_from_slice(&data);
            assert_eq!(written, expected, "{len} bytes");
        }
    }
}
