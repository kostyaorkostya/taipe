use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use taipe_core::log::{Append, Appended, Head};

use crate::{LineLimit, Waiting};

/// Where the collector's streams go: the ingest server, or in tests a log in
/// memory. Requests are answered in the order they were made.
pub trait Upload {
    /// What the destination announced when it was last reached.
    fn limits(&self) -> Limits;

    /// Asks for the head of `stream`, the path it goes by.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError`] if the request cannot be made.
    fn head(&mut self, stream: &Path) -> Result<(), UploadError>;

    /// Asks to append `append` to `stream`.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError`] if the request cannot be made.
    fn append(&mut self, stream: &Path, append: &Append) -> Result<(), UploadError>;

    /// Waits for the answer to the oldest request unanswered. Only to be
    /// awaited with a request in flight, and not to be dropped before it is
    /// ready: an answer read meanwhile would be lost.
    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>>;

    /// Reaches the destination again after an error other than a final
    /// one; what was in flight then has an unknown outcome.
    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>>;

    /// Ends the connection as the collector stops: the destination answers
    /// what it was sent, and those answers are dropped. Requests made after
    /// it fail until [`Upload::reconnect`].
    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>>;
}

/// What a destination admits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub line: LineLimit,
    /// Requests that may be in flight at once.
    pub in_flight: NonZeroUsize,
}

impl Limits {
    /// Returns the limits a destination announcing the line ceiling
    /// `ceiling` and `in_flight` requests in flight sets, or `None` if they
    /// leave no room for a line or a request.
    #[must_use]
    pub fn new(ceiling: u64, in_flight: usize) -> Option<Self> {
        Some(Self {
            line: LineLimit::new(ceiling)?,
            in_flight: NonZeroUsize::new(in_flight)?,
        })
    }
}

/// What a request got.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Answer {
    Head(Option<Head>),
    Appended(Appended),
    /// The append's lines do not match the chain it claims; the log is left
    /// alone.
    Corrupt,
    /// Refused for want of room: this request and those after it are to be
    /// sent again once `retry_after` has passed.
    Busy {
        retry_after: Duration,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// A newer connection of the same identity took over: another collector
    /// holds this one's identity.
    #[error("another connection of this identity took over")]
    Fenced,
    /// The identity may no longer write, or its topic is gone.
    #[error("the identity may not write")]
    Denied,
    #[error("the destination cannot store anything now")]
    Unavailable,
    /// The destination serves as many connections as it can; reaching it
    /// again may succeed after the wait.
    #[error("the destination is busy for {0:?}")]
    Busy(Duration),
    #[error("the connection ended: {0}")]
    Ended(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl UploadError {
    /// Returns whether reconnecting cannot help, as for a misconfiguration.
    #[must_use]
    pub fn is_final(&self) -> bool {
        matches!(self, Self::Fenced | Self::Denied)
    }
}
