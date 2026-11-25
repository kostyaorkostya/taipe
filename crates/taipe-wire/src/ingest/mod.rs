//! The ingest protocol between a collector and the ingest front, above the
//! message layer.

mod budget;
mod client;
mod forwarded;
mod server;

use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_core::log::{self, Corrupt, Digest, Harness, Line};
use taipe_proto::ingest::v1::{self, end, failure, line_header};

use crate::auth::{Listener, MAC_LEN};
use crate::message::{self, MAX_MESSAGE};
use crate::noise;

pub use budget::Budget;
pub use client::{Event, IngestClient, SendError};
pub use forwarded::{open_append, open_head};
pub use server::{AppendReply, HeadReply, IngestServer, Request};

/// Most bytes of lines one `AppendData` message carries.
pub const MAX_DATA: usize = MAX_MESSAGE - 8;
/// Longest path a request may name, in bytes: Linux's `PATH_MAX`.
pub const MAX_PATH: usize = 4096;
/// Longest harness name an append may carry, in bytes.
pub const MAX_HARNESS: usize = 64;
/// Bytes each line of an append counts against the line ceiling beyond its
/// own: about what the server holds for it while the append is received,
/// so that the ceiling bounds a request's memory, however many lines it
/// declares. A constant of the protocol, the same on every platform, so a
/// whole line is at most the ceiling less this.
pub const LINE_COST: u64 = 256;

/// What the reply announces of an ingest connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub line_ceiling: u64,
    pub max_in_flight: u32,
}

impl noise::Limits for Limits {
    const LISTENER: Listener = Listener::Ingest;
    const LEN: usize = size_of::<u64>() + size_of::<u32>();

    fn write(&self, out: &mut [u8]) {
        let (ceiling, cap) = out.split_at_mut(size_of::<u64>());
        ceiling.copy_from_slice(&self.line_ceiling.to_be_bytes());
        cap.copy_from_slice(&self.max_in_flight.to_be_bytes());
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (ceiling, cap) = bytes.split_at(size_of::<u64>());
        let limits = Self {
            line_ceiling: u64::from_be_bytes(ceiling.try_into().expect("a ceiling is a u64")),
            max_in_flight: u32::from_be_bytes(cap.try_into().expect("a cap is a u32")),
        };
        (limits.line_ceiling > 0 && limits.max_in_flight > 0).then_some(limits)
    }
}

impl Limits {
    /// Returns the most one request costs from the memory budget: an append
    /// as long as the ceiling naming the longest path and harness name, or a
    /// head naming the longest path, whichever costs more.
    #[must_use]
    pub fn largest_request(&self) -> u64 {
        let head = LINE_COST + MAX_PATH as u64;
        let named = (MAX_PATH + MAX_HARNESS) as u64;
        self.line_ceiling.saturating_add(named).max(head)
    }
}

/// Why a request was not answered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Failure {
    /// Reason of a newer server that this build does not know.
    Unspecified,
    Denied,
    Unavailable,
    Unsupported,
    /// The server holds all it can; the collector sends nothing more on this
    /// connection until it has every answer, and starts over after
    /// `retry_after_ms`.
    Busy {
        retry_after_ms: u32,
    },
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
    /// The server has as many connections as it serves; the collector
    /// connects again after `retry_after_ms`.
    Busy {
        retry_after_ms: u32,
    },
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
    #[error("a path of {0} bytes is longer than {MAX_PATH}")]
    PathTooLong(usize),
    #[error("a harness name of {0} bytes is longer than {MAX_HARNESS}")]
    HarnessTooLong(usize),
    #[error("a message other than data arrived inside an append")]
    DataExpected,
    #[error("data arrived outside an append")]
    UnexpectedData,
    #[error("data runs past what its append declared")]
    DataOverrun,
    #[error("an append's data falls short of what it declared")]
    DataShort,
    #[error(
        "an `AppendData` carries neither as many bytes as one can nor the rest of its append's"
    )]
    DataSplit,
    #[error("a request or its data is longer than protobuf's encoding of what it holds")]
    Unminimal,
    #[error("a message other than its `Mac` follows a request")]
    MacExpected,
    #[error("a `Mac` follows no request")]
    UnexpectedMac,
    #[error("a MAC is not {MAC_LEN} bytes")]
    MacLength,
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's method")]
    WrongKind { id: u64 },
}

/// Why an append's lines do not fit the line ceiling.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum ShapeError {
    #[error("a line header has no kind")]
    NoKind,
    #[error("a whole line is empty, though every line ends in a newline")]
    EmptyLine,
    #[error("a whole line of {len} bytes is longer than the ceiling")]
    LineTooLong { len: u64 },
    #[error("a stub keeps {kept} bytes of a line of {len}, past the ceiling or not fewer")]
    StubTooLarge { kept: u64, len: u64 },
    #[error("the append's lines, and what each costs to hold, total more than the ceiling")]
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
                digest: Digest::from_wire(&stub.digest)?,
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
                digest: digest.to_wire(),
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

    /// Checks `shapes` against `ceiling` and returns the bytes of data they
    /// take.
    /// Returns what an append of `shapes`, taking `total` bytes of data,
    /// counts against the ceiling and against a [`Budget`].
    fn cost(shapes: &[Self], total: u64) -> u64 {
        let lines = u64::try_from(shapes.len()).unwrap_or(u64::MAX);
        total.saturating_add(lines.saturating_mul(LINE_COST))
    }

    fn check_all(shapes: &[Self], ceiling: u64) -> Result<u64, ShapeError> {
        let mut total: u64 = 0;
        for &shape in shapes {
            match shape {
                Self::Whole(0) => return Err(ShapeError::EmptyLine),
                Self::Whole(len) if len > ceiling => return Err(ShapeError::LineTooLong { len }),
                Self::Stub { len, .. } if shape.kept() > ceiling || shape.kept() >= len => {
                    return Err(ShapeError::StubTooLarge {
                        kept: shape.kept(),
                        len,
                    });
                }
                _ => {}
            }
            total = total.saturating_add(shape.kept());
        }
        if Self::cost(shapes, total) > ceiling {
            return Err(ShapeError::AppendTooLarge);
        }
        Ok(total)
    }

    /// Takes the line from the front of `data`, which holds at least the bytes
    /// it keeps.
    fn take_line(self, data: &mut Bytes) -> Line {
        let mut take = |len: u64| {
            data.split_to(usize::try_from(len).expect("no longer than the append's data"))
        };
        match self {
            Self::Whole(len) => Line::Whole(take(len)),
            Self::Stub {
                prefix,
                suffix,
                len,
                digest,
            } => Line::Stub {
                prefix: take(prefix),
                suffix: take(suffix),
                len,
                digest,
            },
        }
    }
}

/// Converts a core type to the message the wire carries it in, and back. A
/// trait, as `From` cannot join two types foreign to this crate.
trait Wire: Sized {
    type Message;

    fn to_wire(&self) -> Self::Message;

    fn from_wire(message: &Self::Message) -> Result<Self, Violation>;
}

impl Wire for Digest {
    type Message = Bytes;

    fn to_wire(&self) -> Bytes {
        Bytes::copy_from_slice(self.as_bytes())
    }

    fn from_wire(bytes: &Bytes) -> Result<Self, Violation> {
        <[u8; 32]>::try_from(&bytes[..])
            .map(Self::from_bytes)
            .map_err(|_| Violation::DigestLength)
    }
}

impl Wire for log::Head {
    type Message = v1::StreamHead;

    fn to_wire(&self) -> v1::StreamHead {
        v1::StreamHead {
            generation: self.generation,
            end: self.end,
            seq: self.seq,
            chain: self.chain.to_wire(),
        }
    }

    fn from_wire(head: &v1::StreamHead) -> Result<Self, Violation> {
        Ok(Self {
            generation: head.generation,
            end: head.end,
            seq: head.seq,
            chain: Digest::from_wire(&head.chain)?,
        })
    }
}

impl Wire for Corrupt {
    type Message = v1::Corrupt;

    fn to_wire(&self) -> v1::Corrupt {
        v1::Corrupt {
            claimed: self.claimed.to_wire(),
            computed: self.computed.to_wire(),
        }
    }

    fn from_wire(corrupt: &v1::Corrupt) -> Result<Self, Violation> {
        Ok(Self {
            claimed: Digest::from_wire(&corrupt.claimed)?,
            computed: Digest::from_wire(&corrupt.computed)?,
        })
    }
}

impl From<Failure> for v1::Failure {
    fn from(failure: Failure) -> Self {
        let (reason, retry_after_ms) = match failure {
            Failure::Unspecified => (failure::Reason::Unspecified, 0),
            Failure::Denied => (failure::Reason::Denied, 0),
            Failure::Unavailable => (failure::Reason::Unavailable, 0),
            Failure::Unsupported => (failure::Reason::Unsupported, 0),
            Failure::Busy { retry_after_ms } => (failure::Reason::Busy, retry_after_ms),
        };
        Self {
            reason: reason.into(),
            retry_after_ms,
        }
    }
}

impl From<v1::Failure> for Failure {
    fn from(failure: v1::Failure) -> Self {
        match failure::Reason::try_from(failure.reason) {
            Ok(failure::Reason::Denied) => Self::Denied,
            Ok(failure::Reason::Unavailable) => Self::Unavailable,
            Ok(failure::Reason::Unsupported) => Self::Unsupported,
            Ok(failure::Reason::Busy) => Self::Busy {
                retry_after_ms: failure.retry_after_ms,
            },
            Ok(failure::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}

impl From<Reason> for v1::End {
    fn from(reason: Reason) -> Self {
        let (reason, retry_after_ms) = match reason {
            Reason::Unspecified => (end::Reason::Unspecified, 0),
            Reason::Done => (end::Reason::Done, 0),
            Reason::Fenced => (end::Reason::Fenced, 0),
            Reason::Denied => (end::Reason::Denied, 0),
            Reason::Shutdown => (end::Reason::Shutdown, 0),
            Reason::Protocol => (end::Reason::Protocol, 0),
            Reason::Busy { retry_after_ms } => (end::Reason::Busy, retry_after_ms),
        };
        Self {
            reason: reason.into(),
            retry_after_ms,
        }
    }
}

impl From<v1::End> for Reason {
    fn from(end: v1::End) -> Self {
        match end::Reason::try_from(end.reason) {
            Ok(end::Reason::Done) => Self::Done,
            Ok(end::Reason::Fenced) => Self::Fenced,
            Ok(end::Reason::Denied) => Self::Denied,
            Ok(end::Reason::Shutdown) => Self::Shutdown,
            Ok(end::Reason::Protocol) => Self::Protocol,
            Ok(end::Reason::Busy) => Self::Busy {
                retry_after_ms: end.retry_after_ms,
            },
            Ok(end::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}

fn path(bytes: &Bytes) -> Result<PathBuf, Violation> {
    check_path(bytes)?;
    Ok(OsString::from_vec(bytes.to_vec()).into())
}

fn check_path(bytes: &Bytes) -> Result<(), Violation> {
    if bytes.len() > MAX_PATH {
        return Err(Violation::PathTooLong(bytes.len()));
    }
    Ok(())
}

fn harness(name: String) -> Result<Harness, Violation> {
    if name.len() > MAX_HARNESS {
        return Err(Violation::HarnessTooLong(name.len()));
    }
    Ok(Harness(name))
}

fn path_bytes(path: &Path) -> Bytes {
    Bytes::copy_from_slice(path.as_os_str().as_bytes())
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use taipe_proto::ingest::v1::{AppendData, IngestClientMessage, ingest_client_message};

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
