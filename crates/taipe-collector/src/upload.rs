use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::{Duration, Instant};

use taipe_core::log::{Append, Appended, Head};

use crate::{LineLimit, Waiting};

pub trait Upload {
    fn limits(&self) -> Limits;

    /// Returns the time past which the collector starts no request on the
    /// connection.
    fn last_start(&self) -> Instant;

    fn head(&mut self, stream: &Path) -> Result<(), UploadError>;

    fn append(&mut self, stream: &Path, append: &Append) -> Result<(), UploadError>;

    /// Waits for the answer to the oldest request unanswered. Only to be
    /// awaited with a request in flight, and not to be dropped before it is
    /// ready: an answer read meanwhile would be lost.
    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>>;

    fn reconnect(&mut self) -> Waiting<'_, ()>;

    /// Ends the connection as the collector stops: the destination answers
    /// what it was sent, and those answers are dropped. Requests made after
    /// it fail until [`Upload::reconnect`].
    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>>;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub line: LineLimit,
    pub in_flight: NonZeroUsize,
}

impl Limits {
    #[must_use]
    pub fn new(ceiling: u64, in_flight: usize) -> Option<Self> {
        Some(Self {
            line: LineLimit::new(ceiling)?,
            in_flight: NonZeroUsize::new(in_flight)?,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Answer {
    Head(Option<Head>),
    Appended(Appended),
    Corrupt,
    Busy { retry_after: Duration },
}

#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// A connection of this identity whose hello was sent at `hello`, by its
    /// collector's clock, took over, as the server's worker says.
    #[error("another connection of this identity, whose hello was sent at {hello}, took over")]
    Fenced { hello: jiff::Timestamp },
    #[error("the identity may not write")]
    Denied,
    #[error("the destination cannot store anything now")]
    Unavailable,
    #[error("the destination is busy for {0:?}")]
    Busy(Duration),
    #[error("the connection ended: {0}")]
    Ended(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl UploadError {
    #[must_use]
    pub fn is_final(&self) -> bool {
        matches!(self, Self::Fenced { .. } | Self::Denied)
    }
}
