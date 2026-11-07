//! The ingest protocol between a collector and the ingest front, above the
//! message layer.

mod client;
mod server;

use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_core::log::{self, Corrupt, Digest, Line};
use taipe_proto::v1::{self, end, failure, line_header};

use crate::message::{self, MAX_MESSAGE};

pub use client::{Event, IngestClient, SendError};
pub use server::{AppendReply, HeadReply, IngestServer, Request};

/// Most bytes of lines one `AppendData` message carries.
pub const MAX_DATA: usize = MAX_MESSAGE - 8;

/// What the server announces when a connection opens.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Hello {
    pub line_ceiling: u64,
    pub max_in_flight: u32,
}

/// Why a request was not answered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Failure {
    /// Reason of a newer server that this build does not know.
    Unspecified,
    Denied,
    Unavailable,
    Unsupported,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AppendFailure {
    Corrupt(Corrupt),
    Failure(Failure),
}

impl From<Failure> for AppendFailure {
    fn from(failure: Failure) -> Self {
        Self::Failure(failure)
    }
}

/// Why a side ended the connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reason {
    /// Reason of a newer peer that this build does not know.
    Unspecified,
    Done,
    Fenced,
    Denied,
    Shutdown,
    Protocol,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Message(#[from] message::Error),
    #[error("the stream ended without an end message")]
    Truncated,
    #[error("the peer broke the protocol: {0}")]
    Violation(#[from] Violation),
}

#[derive(Debug, thiserror::Error)]
pub enum Violation {
    #[error("a message has no body this build knows")]
    UnknownBody,
    #[error("request {id} does not follow request {last}")]
    IdNotIncreasing { id: u64, last: u64 },
    #[error(transparent)]
    Shape(#[from] ShapeError),
    #[error("a digest is not 32 bytes")]
    DigestLength,
    #[error("a message other than data arrived inside an append")]
    DataExpected,
    #[error("data arrived outside an append")]
    UnexpectedData,
    #[error("data runs past what its append declared")]
    DataOverrun,
    #[error("the server sent no hello first")]
    NoHello,
    #[error("the server sent a second hello")]
    SecondHello,
    #[error("the server announces a zero ceiling or cap")]
    EmptyHello,
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's kind")]
    WrongKind { id: u64 },
}

/// Why an append's lines do not fit the line ceiling.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum ShapeError {
    #[error("a line header has no kind")]
    NoKind,
    #[error("a whole line of {len} bytes is longer than the ceiling")]
    LineTooLong { len: u64 },
    #[error("a stub keeps {kept} bytes of a line of {len}, past the ceiling or not fewer")]
    StubTooLarge { kept: u64, len: u64 },
    #[error("the append's lines total more bytes than the ceiling")]
    AppendTooLarge,
}

/// One line as an append's header declares it.
#[derive(Clone, Copy)]
enum Shape {
    Whole(u64),
    Stub {
        prefix: u64,
        suffix: u64,
        len: u64,
        digest: Digest,
    },
}

impl Shape {
    fn of(line: &Line) -> Self {
        match line {
            Line::Whole(bytes) => Self::Whole(bytes.len() as u64),
            Line::Stub {
                prefix,
                suffix,
                len,
                digest,
            } => Self::Stub {
                prefix: prefix.len() as u64,
                suffix: suffix.len() as u64,
                len: *len,
                digest: *digest,
            },
        }
    }

    fn from_wire(header: &v1::LineHeader) -> Result<Self, Violation> {
        match &header.kind {
            None => Err(ShapeError::NoKind.into()),
            Some(line_header::Kind::Whole(len)) => Ok(Self::Whole(*len)),
            Some(line_header::Kind::Stub(stub)) => Ok(Self::Stub {
                prefix: stub.prefix,
                suffix: stub.suffix,
                len: stub.len,
                digest: digest(&stub.digest)?,
            }),
        }
    }

    fn to_wire(self) -> v1::LineHeader {
        let kind = match self {
            Self::Whole(len) => line_header::Kind::Whole(len),
            Self::Stub {
                prefix,
                suffix,
                len,
                digest,
            } => line_header::Kind::Stub(v1::StubHeader {
                prefix,
                suffix,
                len,
                digest: digest_bytes(digest),
            }),
        };
        v1::LineHeader { kind: Some(kind) }
    }

    /// Returns the bytes of data the line takes.
    fn kept(self) -> u64 {
        match self {
            Self::Whole(len) => len,
            Self::Stub { prefix, suffix, .. } => prefix.saturating_add(suffix),
        }
    }
}

/// Checks `shapes` against `ceiling` and returns the bytes of data they take.
fn check_shapes(shapes: &[Shape], ceiling: u64) -> Result<u64, ShapeError> {
    let mut total: u64 = 0;
    for &shape in shapes {
        match shape {
            Shape::Whole(len) if len > ceiling => return Err(ShapeError::LineTooLong { len }),
            Shape::Stub { len, .. } if shape.kept() > ceiling || shape.kept() >= len => {
                return Err(ShapeError::StubTooLarge {
                    kept: shape.kept(),
                    len,
                });
            }
            _ => {}
        }
        total = total.saturating_add(shape.kept());
    }
    if total > ceiling {
        return Err(ShapeError::AppendTooLarge);
    }
    Ok(total)
}

fn digest(bytes: &Bytes) -> Result<Digest, Violation> {
    <[u8; 32]>::try_from(&bytes[..])
        .map(Digest::from_bytes)
        .map_err(|_| Violation::DigestLength)
}

fn digest_bytes(digest: Digest) -> Bytes {
    Bytes::copy_from_slice(digest.as_bytes())
}

fn path(bytes: &Bytes) -> PathBuf {
    OsString::from_vec(bytes.to_vec()).into()
}

fn path_bytes(path: &Path) -> Bytes {
    Bytes::copy_from_slice(path.as_os_str().as_bytes())
}

fn head_to_wire(head: log::Head) -> v1::StreamHead {
    v1::StreamHead {
        generation: head.generation,
        end: head.end,
        seq: head.seq,
        chain: digest_bytes(head.chain),
    }
}

fn head_from_wire(head: &v1::StreamHead) -> Result<log::Head, Violation> {
    Ok(log::Head {
        generation: head.generation,
        end: head.end,
        seq: head.seq,
        chain: digest(&head.chain)?,
    })
}

fn failure_to_wire(failure: Failure) -> v1::Failure {
    let reason = match failure {
        Failure::Unspecified => failure::Reason::Unspecified,
        Failure::Denied => failure::Reason::Denied,
        Failure::Unavailable => failure::Reason::Unavailable,
        Failure::Unsupported => failure::Reason::Unsupported,
    };
    v1::Failure {
        reason: reason.into(),
    }
}

fn failure_from_wire(failure: v1::Failure) -> Failure {
    match failure::Reason::try_from(failure.reason) {
        Ok(failure::Reason::Denied) => Failure::Denied,
        Ok(failure::Reason::Unavailable) => Failure::Unavailable,
        Ok(failure::Reason::Unsupported) => Failure::Unsupported,
        Ok(failure::Reason::Unspecified) | Err(_) => Failure::Unspecified,
    }
}

fn end_to_wire(reason: Reason) -> v1::End {
    let reason = match reason {
        Reason::Unspecified => end::Reason::Unspecified,
        Reason::Done => end::Reason::Done,
        Reason::Fenced => end::Reason::Fenced,
        Reason::Denied => end::Reason::Denied,
        Reason::Shutdown => end::Reason::Shutdown,
        Reason::Protocol => end::Reason::Protocol,
    };
    v1::End {
        reason: reason.into(),
    }
}

fn end_from_wire(end: v1::End) -> Reason {
    match end::Reason::try_from(end.reason) {
        Ok(end::Reason::Done) => Reason::Done,
        Ok(end::Reason::Fenced) => Reason::Fenced,
        Ok(end::Reason::Denied) => Reason::Denied,
        Ok(end::Reason::Shutdown) => Reason::Shutdown,
        Ok(end::Reason::Protocol) => Reason::Protocol,
        Ok(end::Reason::Unspecified) | Err(_) => Reason::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use taipe_proto::v1::{AppendData, IngestClientMessage, ingest_client_message};

    use super::*;

    #[test]
    fn a_full_data_message_fits_the_message_cap() {
        let message = IngestClientMessage {
            body: Some(ingest_client_message::Body::Data(AppendData {
                data: Bytes::from(vec![0; MAX_DATA]),
            })),
        };
        assert!(message.encoded_len() <= MAX_MESSAGE);
    }
}
