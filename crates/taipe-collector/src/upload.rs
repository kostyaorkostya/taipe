use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_core::log::{Append, Appended, Head};
use taipe_wire::noise::StartNonce;

use crate::{LineLimit, Waiting};

pub trait Upload {
    fn limits(&self) -> Limits;

    /// Returns the start nonce of the reply the connection was made with.
    fn start_nonce(&self) -> StartNonce;

    /// Returns the time past which the collector starts no request on the
    /// connection.
    fn last_start(&self) -> Instant;

    fn head(&mut self, stream: &[u8]) -> Result<(), UploadError>;

    fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError>;

    /// Waits for the answer to the oldest request unanswered. Only to be
    /// awaited with a request in flight, and not to be dropped before it is
    /// ready: an answer read meanwhile would be lost.
    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>>;

    /// Resolves once the server sent something while no request is in
    /// flight, for [`Upload::take_end`] to take; never without a connection.
    /// Dropping it loses nothing the server sent, but may lose an error the
    /// connection met, so it is polled before what it races; once it is
    /// ready, [`Upload::take_end`] comes before it is awaited again.
    fn spoken(&mut self) -> Waiting<'_, ()>;

    /// Takes what the server sent once [`Upload::spoken`] resolved, which
    /// ends the connection: the next request or [`Upload::finish`] fails
    /// with why. Not to be dropped before it is ready.
    fn take_end(&mut self) -> Waiting<'_, ()>;

    /// Connects again, after a wait, until it connects.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError::NotPermitted`] if the collector may not make or
    /// connect to its Unix socket.
    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>>;

    /// Ends the connection before the collector stops or reconnects: the
    /// destination answers what it was sent, and those answers are dropped.
    /// An `End` with `DONE`, read before any send failed, starts the reconnect
    /// backoff over. Requests made after it fail until [`Upload::reconnect`].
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
    /// The collector may not make or connect to the Unix socket at `path`
    /// (`EACCES` or `EPERM`): Landlock refuses a socket put at the path after
    /// the collector narrowed itself, and file permissions of what is at the
    /// path or on the way to it, another security module or a cgroup program
    /// can refuse any. Started again, the collector narrows itself to what
    /// is at the path then.
    #[error("the collector may not connect to {}: {source}", path.display())]
    NotPermitted { path: PathBuf, source: io::Error },
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl UploadError {
    #[must_use]
    pub fn is_final(&self) -> bool {
        matches!(self, Self::Fenced { .. } | Self::Denied)
    }
}
