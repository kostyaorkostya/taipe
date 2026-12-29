//! The query protocol between a query CLI and the query front, above the
//! message layer.

mod client;
mod convert;
mod cursor;
mod forwarded;
mod server;

use taipe_core::log::TopicId;
use taipe_core::search::{Ambiguous, Candidate, Input, Query, TextPosition};
use taipe_proto::query::v1::{
    self, QueryClientMessage, end, failure, query_client_message, query_request,
};

use self::convert::Wire;
use crate::auth::{Listener, MAC_LEN};
use crate::message::MessageReader;
use crate::{message, noise};

pub use client::{Event, QueryClient, SendError};
pub use cursor::CursorKey;
pub use forwarded::{Answer, open_denied, open_list, open_search, open_show};
pub use server::{CloseReason, QueryServer, Reply, Request};
pub use taipe_core::search::{MAX_CURSOR, SealedCursor};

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

/// What a query CLI asks to search for.
#[derive(Clone, PartialEq, Debug)]
pub struct SearchArgs {
    pub query: Query,
}

/// What a query CLI asks to be shown: the entry an entry reference names,
/// with up to `before` and `after` entries around it, its text starting at
/// `from`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ShowArgs {
    /// The entry reference as the client sent it, which the worker reads.
    pub entry: String,
    pub before: u32,
    pub after: u32,
    pub from: Option<TextPosition>,
}

/// What a query CLI asks to be listed: the page of the topics its identity
/// may use after `after`, from the first if `None`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ListArgs {
    pub after: Option<TopicId>,
}

impl ListArgs {
    /// Reads `bytes` as one list request, as its client sent it, and returns
    /// its id, its hash, and what it asks or why it cannot be answered as
    /// asked: `None` unless `bytes` hold exactly one message, not empty, that
    /// is a list request.
    #[must_use]
    pub fn read(bytes: &[u8]) -> Option<(u64, [u8; noise::HASH_LEN], Result<Self, String>)> {
        let mut reader = MessageReader::new();
        reader.push(bytes);
        let message: QueryClientMessage = reader.next_message().ok()??;
        if reader.end().is_err() {
            return None;
        }
        let Some(query_client_message::Body::Request(request)) = message.body else {
            return None;
        };
        let Some(query_request::Body::List(list)) = &request.body else {
            return None;
        };
        let hash = *blake3::hash(bytes).as_bytes();
        Some((request.id, hash, Self::from_wire(list, &request.topic)))
    }

    /// Reads what the list `list` asks, sent with the topic field `topic`,
    /// or says why it cannot be answered as asked.
    pub(crate) fn from_wire(list: &v1::ListRequest, topic: &[u8]) -> Result<Self, String> {
        if !topic.is_empty() {
            return Err(format!(
                "a list names no topic, and this one's topic id is {} bytes",
                topic.len()
            ));
        }
        if list.after.is_empty() {
            return Ok(Self { after: None });
        }
        let after = TopicId::try_from(&list.after[..]).map_err(|_| {
            format!(
                "the list's after is {} bytes, not 16 or none",
                list.after.len()
            )
        })?;
        Ok(Self { after: Some(after) })
    }
}

/// Why a request was not answered as asked.
#[derive(Clone, PartialEq, Eq, Debug, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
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
    /// More than one session or entry starts with the prefix `input` names.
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

impl Failure {
    /// Returns the name of its reason: the proto's, in lower case without
    /// its prefix, such as `not_indexed`.
    #[must_use]
    pub fn name(&self) -> &'static str {
        self.into()
    }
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

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unspecified => f.write_str("for a reason this build does not know"),
            Self::Done => f.write_str("done"),
            Self::Shutdown => f.write_str("shutting down"),
            Self::Protocol => f.write_str("the protocol was broken"),
            Self::Busy { retry_after_ms } => {
                write!(f, "busy; retry after {retry_after_ms}ms")
            }
            Self::Idle => f.write_str("idle for too long"),
            Self::Expired => f.write_str("the connection lifetime ended"),
        }
    }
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
    #[error("a required field is missing: {0}")]
    Missing(&'static str),
    #[error("kind {0} is not one this build knows")]
    Kind(i32),
    #[error("a snippet's matches are not pairs of offsets in order")]
    Matches,
    #[error("the server sent a cursor it cannot have made")]
    Cursor,
    #[error("a listed topic's id is not 16 bytes")]
    TopicId,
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
                message.input = input.into_wire();
                failure::Reason::Stale
            }
            Failure::Ambiguous {
                input,
                candidates,
                more,
            } => {
                message.input = input.into_wire();
                message.candidates = candidates.into_iter().map(Wire::into_wire).collect();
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
