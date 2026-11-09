use std::collections::VecDeque;
use std::io;
use std::path::Path;
use std::time::Duration;

use taipe_core::log::{
    Append, AppendError, Appended, Head, IdentityId, LogWrite, MemoryLog, StreamId, TopicId,
    Unredacted,
};

use crate::Waiting;

/// Where the collector's streams go: the ingest server, or in tests a log in
/// memory. Requests are answered in the order they were made.
pub trait Upload {
    /// What the destination announced when it was reached.
    fn limits(&self) -> Limits;

    /// Asks for the head of `stream`, the path it goes by.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError`] if the request cannot be made.
    fn head(&mut self, stream: &Path) -> Result<Ticket, UploadError>;

    /// Asks to append `append` to `stream`.
    ///
    /// # Errors
    ///
    /// Returns [`UploadError`] if the request cannot be made.
    fn append(&mut self, stream: &Path, append: &Append) -> Result<Ticket, UploadError>;

    /// Waits for the answer to the oldest request unanswered. Only to be
    /// awaited with a request in flight, and not to be dropped before it is
    /// ready: an answer read meanwhile would be lost.
    fn answer(&mut self) -> Waiting<'_, Result<(Ticket, Answer), UploadError>>;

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
    /// The line ceiling.
    pub ceiling: u64,
    /// Requests that may be in flight at once.
    pub in_flight: usize,
}

/// Names a request, as its answer repeats.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Ticket(pub u64);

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

/// An [`Upload`] into a log in memory, as one identity of a server's topic:
/// its heads and outcomes are the log's own. It answers at once, and can be
/// told to refuse or drop what comes next, as a server can.
pub struct MemoryUpload {
    log: MemoryLog,
    identity: IdentityId,
    limits: Limits,
    next: u64,
    /// The answers to come, in order; `None` where the connection ends.
    answers: VecDeque<Option<(Ticket, Answer)>>,
    faults: VecDeque<Fault>,
    /// Whether the connection ended, until [`Upload::reconnect`].
    ended: bool,
    /// Whether reconnecting never completes.
    vanished: bool,
}

/// Something a [`MemoryUpload`] does instead of carrying out a request.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Carries the request out as usual, so that a later one meets a fault.
    Pass,
    /// Answers the request [`Answer::Busy`].
    Busy(Duration),
    /// Carries the request out, then ends the connection before answering
    /// it, so that its outcome is unknown to the sender.
    Drop,
    /// As [`Fault::Drop`], and reconnecting never completes.
    Vanish,
}

impl MemoryUpload {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            log: MemoryLog::new(TopicId([7; 16])),
            identity: IdentityId([3; 16]),
            limits,
            next: 0,
            answers: VecDeque::new(),
            faults: VecDeque::new(),
            ended: false,
            vanished: false,
        }
    }

    /// Makes the next request meet `fault`, after those already planned.
    pub fn fault(&mut self, fault: Fault) {
        self.faults.push_back(fault);
    }

    #[must_use]
    pub fn log(&self) -> &MemoryLog {
        &self.log
    }

    /// Returns the head of `stream`, as the log holds it.
    #[must_use]
    pub fn stored_head(&self, stream: &Path) -> Option<Head> {
        self.log.head(&self.stream(stream)).ok().flatten()
    }

    fn stream(&self, path: &Path) -> StreamId {
        StreamId {
            identity: self.identity,
            path: path.to_owned(),
        }
    }

    /// Carries out a request, or meets the planned fault instead.
    fn request(
        &mut self,
        carry_out: impl FnOnce(&mut Self) -> Result<Answer, UploadError>,
    ) -> Result<Ticket, UploadError> {
        if self.ended {
            return Err(UploadError::Ended("dropped".into()));
        }
        let ticket = Ticket(self.next);
        self.next += 1;
        let answer = match self.faults.pop_front() {
            Some(Fault::Busy(retry_after)) => Some(Answer::Busy { retry_after }),
            Some(fault @ (Fault::Drop | Fault::Vanish)) => {
                carry_out(self)?;
                self.ended = true;
                self.vanished = matches!(fault, Fault::Vanish);
                None
            }
            Some(Fault::Pass) | None => Some(carry_out(self)?),
        };
        self.answers
            .push_back(answer.map(|answer| (ticket, answer)));
        Ok(ticket)
    }
}

impl Upload for MemoryUpload {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn head(&mut self, stream: &Path) -> Result<Ticket, UploadError> {
        let stream = self.stream(stream);
        self.request(|upload| {
            Ok(Answer::Head(
                upload
                    .log
                    .head(&stream)
                    .map_err(|_| UploadError::Unavailable)?,
            ))
        })
    }

    fn append(&mut self, stream: &Path, append: &Append) -> Result<Ticket, UploadError> {
        let stream = self.stream(stream);
        let append = append.clone();
        self.request(
            |upload| match upload.log.append(&stream, append, &Unredacted) {
                Ok(appended) => Ok(Answer::Appended(appended)),
                Err(AppendError::Corrupt(_)) => Ok(Answer::Corrupt),
                Err(_) => Err(UploadError::Unavailable),
            },
        )
    }

    fn answer(&mut self) -> Waiting<'_, Result<(Ticket, Answer), UploadError>> {
        let answer = match self.answers.pop_front() {
            Some(Some(answer)) => Ok(answer),
            Some(None) => {
                self.answers.clear();
                Err(UploadError::Ended("dropped".into()))
            }
            None => {
                return Box::pin(std::future::pending());
            }
        };
        Box::pin(async move { answer })
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        if self.vanished {
            return Box::pin(std::future::pending());
        }
        self.answers.clear();
        self.ended = false;
        Box::pin(async { Ok(()) })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        self.answers.clear();
        self.ended = true;
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use taipe_core::log::{Harness, Line};

    use super::*;

    const LIMITS: Limits = Limits {
        ceiling: 1 << 20,
        in_flight: 8,
    };

    fn append_at(head: Head, line: &'static str) -> Append {
        Append::continuing(
            head,
            Harness::from("claude-code"),
            vec![Line::Whole(Bytes::from_static(line.as_bytes()))],
        )
    }

    #[compio::test]
    async fn a_memory_upload_answers_as_its_log_does_in_order() {
        let mut upload = MemoryUpload::new(LIMITS);
        let stream = Path::new("claude/p/s.jsonl");
        let asked = upload.head(stream).unwrap();
        let appended = upload
            .append(stream, &append_at(Head::empty(0), "a\n"))
            .unwrap();
        let again = upload
            .append(stream, &append_at(Head::empty(0), "a\n"))
            .unwrap();
        assert_eq!(upload.answer().await.unwrap(), (asked, Answer::Head(None)));
        let (ticket, Answer::Appended(Appended::Committed(head))) = upload.answer().await.unwrap()
        else {
            panic!("not committed");
        };
        assert_eq!(ticket, appended);
        assert_eq!(upload.stored_head(stream), Some(head));
        assert_eq!(
            upload.answer().await.unwrap(),
            (again, Answer::Appended(Appended::Duplicate(head)))
        );
    }

    #[compio::test]
    async fn a_memory_upload_is_an_upload() {
        crate::conformance::run(&mut MemoryUpload::new(LIMITS)).await;
    }

    #[compio::test]
    async fn a_memory_upload_refuses_or_drops_as_told() {
        let mut upload = MemoryUpload::new(LIMITS);
        let stream = Path::new("claude/p/s.jsonl");
        upload.fault(Fault::Busy(Duration::from_secs(5)));
        upload.fault(Fault::Drop);
        upload.head(stream).unwrap();
        upload
            .append(stream, &append_at(Head::empty(0), "a\n"))
            .unwrap();
        assert!(upload.head(stream).is_err(), "nothing goes past a drop");
        assert!(matches!(
            upload.answer().await.unwrap().1,
            Answer::Busy { .. }
        ));
        assert!(matches!(upload.answer().await, Err(UploadError::Ended(_))));
        assert!(
            upload.stored_head(stream).is_some(),
            "carried out unanswered"
        );
        upload.reconnect().await.unwrap();
        upload.head(stream).unwrap();
        assert!(matches!(
            upload.answer().await.unwrap().1,
            Answer::Head(Some(_))
        ));
    }
}
