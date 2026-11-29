//! The query protocol between a query CLI and the query front, above the
//! message layer.

mod client;
mod convert;
mod cursor;
mod forwarded;
mod server;

use taipe_core::index::{Kind, Printed, Timestamp};
use taipe_core::search::{Ambiguous, Candidate, Cursor, EntryRef, Input, Query, TextPosition};
use taipe_proto::query::v1::{self, end, failure};

use self::convert::Wire;
use crate::auth::{Listener, MAC_LEN};
use crate::{message, noise};

pub use client::{Event, QueryClient, SendError};
pub use cursor::{CursorBytes, MAX_CURSOR};
pub use forwarded::{Answer, open_denied, open_search, open_show};
pub use server::{QueryServer, Reply, Request};

/// What the reply announces of a query connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub max_in_flight: u32,
}

impl noise::Limits for Limits {
    const LISTENER: Listener = Listener::Query;
    const LEN: usize = size_of::<u32>();

    fn write(&self, out: &mut [u8]) {
        out.copy_from_slice(&self.max_in_flight.to_be_bytes());
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let max_in_flight = u32::from_be_bytes(bytes.try_into().expect("a cap is a u32"));
        (max_in_flight > 0).then_some(Self { max_in_flight })
    }
}

/// What a query CLI asks to search for. The client's cursor is
/// [`CursorBytes`], the server's the core's [`Cursor`].
#[derive(Clone, PartialEq, Debug)]
pub struct SearchArgs<C = Cursor> {
    pub query: Query<C>,
}

/// What a query CLI asks to be shown: an entry a hit named, with up to
/// `before` and `after` entries around it, its text starting at `from`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ShowArgs {
    pub entry: EntryRef,
    pub before: u32,
    pub after: u32,
    pub from: Option<TextPosition>,
}

/// Why a request was not answered as asked.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Failure {
    /// Reason of a newer server that this build does not know.
    Unspecified,
    Denied,
    Unavailable,
    Unsupported,
    /// The request breaks the rule the text states.
    Invalid(String),
    NotIndexed,
    /// Names the input it refuses, if it is one input's and this build knows
    /// the field.
    Stale(Option<Input>),
    /// More than one session starts with the session prefix `input` names.
    Ambiguous {
        input: Option<Input>,
        candidates: Vec<Candidate>,
        more: bool,
    },
    Deadline,
    /// Refused before it ran; the client sends it again after
    /// `retry_after_ms`.
    Busy {
        retry_after_ms: u32,
    },
}

impl From<Ambiguous> for Failure {
    fn from(ambiguous: Ambiguous) -> Self {
        Self::Ambiguous {
            input: Some(ambiguous.input),
            candidates: ambiguous.candidates,
            more: ambiguous.more,
        }
    }
}

/// A failure the front makes and sends without a `Mac`, which tells the
/// client only that the request's outcome is unknown.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Unauthenticated {
    Unavailable,
    Deadline,
    Busy { retry_after_ms: u32 },
}

impl From<Unauthenticated> for Failure {
    fn from(failure: Unauthenticated) -> Self {
        match failure {
            Unauthenticated::Unavailable => Self::Unavailable,
            Unauthenticated::Deadline => Self::Deadline,
            Unauthenticated::Busy { retry_after_ms } => Self::Busy { retry_after_ms },
        }
    }
}

/// Why a side ended the connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reason {
    /// Reason of a newer peer that this build does not know.
    Unspecified,
    Done,
    Shutdown,
    Protocol,
    /// The server has as many connections as it serves; the client connects
    /// again after `retry_after_ms`.
    Busy {
        retry_after_ms: u32,
    },
    Idle,
    /// The connection reached the end of the lifetime its reply carried.
    Expired,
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
    #[error("a digest is not 32 bytes")]
    DigestLength,
    #[error("an identity is not 16 bytes")]
    IdentityLength,
    #[error("a required field is missing: {0}")]
    Missing(&'static str),
    #[error("kind {0} is not one this build knows")]
    Kind(i32),
    #[error("a snippet's matches are not pairs of offsets in order")]
    Matches,
    #[error("the server sent a cursor it cannot have made")]
    Cursor,
    #[error("response {id} answers no request in flight")]
    Unsolicited { id: u64 },
    #[error("response {id} does not fit its request's method")]
    WrongKind { id: u64 },
    #[error("a message other than its `Mac` follows one that needs a `Mac`")]
    MacExpected,
    #[error("a `Mac` follows no message that needs one")]
    UnexpectedMac,
    #[error("a MAC is not {MAC_LEN} bytes")]
    MacLength,
    #[error("a MAC does not verify")]
    Mac,
}

impl From<Failure> for v1::Failure {
    fn from(failure: Failure) -> Self {
        let mut message = Self::default();
        let reason = match failure {
            Failure::Unspecified => failure::Reason::Unspecified,
            Failure::Denied => failure::Reason::Denied,
            Failure::Unavailable => failure::Reason::Unavailable,
            Failure::Unsupported => failure::Reason::Unsupported,
            Failure::Invalid(detail) => {
                message.detail = detail;
                failure::Reason::Invalid
            }
            Failure::NotIndexed => failure::Reason::NotIndexed,
            Failure::Stale(input) => {
                message.input = input.map(input_to_wire);
                failure::Reason::Stale
            }
            Failure::Ambiguous {
                input,
                candidates,
                more,
            } => {
                message.input = input.map(input_to_wire);
                message.candidates = candidates.into_iter().map(candidate_to_wire).collect();
                message.more = more;
                failure::Reason::Ambiguous
            }
            Failure::Deadline => failure::Reason::Deadline,
            Failure::Busy { retry_after_ms } => {
                message.retry_after_ms = retry_after_ms;
                failure::Reason::Busy
            }
        };
        message.reason = reason.into();
        message
    }
}

fn input_to_wire(input: Input) -> v1::Input {
    let (field, index) = match input {
        Input::After => (v1::input::Field::After, 0),
        Input::Session(index) => (v1::input::Field::Sessions, index),
        Input::ExcludedSession(index) => (v1::input::Field::ExcludeSessions, index),
    };
    v1::Input {
        field: field.into(),
        index: u32::try_from(index).unwrap_or(u32::MAX),
    }
}

fn input_from_wire(input: Option<v1::Input>) -> Option<Input> {
    let input = input?;
    let index = usize::try_from(input.index).unwrap_or(usize::MAX);
    match v1::input::Field::try_from(input.field) {
        Ok(v1::input::Field::After) => Some(Input::After),
        Ok(v1::input::Field::Sessions) => Some(Input::Session(index)),
        Ok(v1::input::Field::ExcludeSessions) => Some(Input::ExcludedSession(index)),
        Ok(v1::input::Field::Unspecified) | Err(_) => None,
    }
}

fn candidate_to_wire(candidate: Candidate) -> v1::Candidate {
    v1::Candidate {
        handle: candidate.handle.0,
        ts_ms: candidate.ts.map(|ts| ts.0),
        kind: candidate.kind.into_wire(),
        text: candidate.text,
        len: candidate.len,
    }
}

fn candidate_from_wire(candidate: v1::Candidate) -> Candidate {
    Candidate {
        handle: Printed(candidate.handle),
        ts: candidate.ts_ms.map(Timestamp),
        kind: Kind::from_wire(candidate.kind).unwrap_or(Kind::Other),
        text: candidate.text,
        len: candidate.len,
    }
}

impl From<v1::Failure> for Failure {
    fn from(failure: v1::Failure) -> Self {
        match failure::Reason::try_from(failure.reason) {
            Ok(failure::Reason::Denied) => Self::Denied,
            Ok(failure::Reason::Unavailable) => Self::Unavailable,
            Ok(failure::Reason::Unsupported) => Self::Unsupported,
            Ok(failure::Reason::Invalid) => Self::Invalid(failure.detail),
            Ok(failure::Reason::NotIndexed) => Self::NotIndexed,
            Ok(failure::Reason::Stale) => Self::Stale(input_from_wire(failure.input)),
            Ok(failure::Reason::Ambiguous) => Self::Ambiguous {
                input: input_from_wire(failure.input),
                candidates: failure
                    .candidates
                    .into_iter()
                    .map(candidate_from_wire)
                    .collect(),
                more: failure.more,
            },
            Ok(failure::Reason::Deadline) => Self::Deadline,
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
            Reason::Shutdown => (end::Reason::Shutdown, 0),
            Reason::Protocol => (end::Reason::Protocol, 0),
            Reason::Busy { retry_after_ms } => (end::Reason::Busy, retry_after_ms),
            Reason::Idle => (end::Reason::Idle, 0),
            Reason::Expired => (end::Reason::Expired, 0),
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
            Ok(end::Reason::Shutdown) => Self::Shutdown,
            Ok(end::Reason::Protocol) => Self::Protocol,
            Ok(end::Reason::Busy) => Self::Busy {
                retry_after_ms: end.retry_after_ms,
            },
            Ok(end::Reason::Idle) => Self::Idle,
            Ok(end::Reason::Expired) => Self::Expired,
            Ok(end::Reason::Unspecified) | Err(_) => Self::Unspecified,
        }
    }
}
