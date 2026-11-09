use std::collections::VecDeque;
use std::path::Path;
use std::time::Duration;

use taipe_core::log::{
    Append, AppendError, Head, IdentityId, LogWrite, MemoryLog, StreamId, TopicId, Unredacted,
};

use crate::{Answer, Limits, Upload, UploadError, Waiting};

/// An [`Upload`] into a log in memory, as one identity of a server's topic:
/// its heads and outcomes are the log's own. It answers at once, and can be
/// told to refuse or drop what comes next, as a server can.
pub struct MemoryUpload {
    log: MemoryLog,
    limits: Limits,
    /// The answers to come, in order.
    answers: VecDeque<Answer>,
    faults: VecDeque<Fault>,
    connection: Connection,
    /// The limits of the next connection, if they change.
    next_limits: Option<Limits>,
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
    /// Carries the request out, and answers neither it nor any after it.
    Hang,
}

/// How a [`MemoryUpload`]'s connection stands.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Connection {
    Up,
    /// Requests are carried out, and go unanswered.
    Hung,
    /// Ended, until [`Upload::reconnect`].
    Ended,
    /// Ended, and reconnecting never completes.
    Vanished,
}

impl MemoryUpload {
    const TOPIC: TopicId = TopicId([7; 16]);
    const IDENTITY: IdentityId = IdentityId([3; 16]);

    pub fn new(limits: Limits) -> Self {
        Self {
            log: MemoryLog::new(Self::TOPIC),
            limits,
            answers: VecDeque::new(),
            faults: VecDeque::new(),
            connection: Connection::Up,
            next_limits: None,
        }
    }

    /// Makes the next request meet `fault`, after those already planned.
    pub fn fault(&mut self, fault: Fault) {
        self.faults.push_back(fault);
    }

    /// Makes the next connection announce `limits`.
    pub fn reconnect_with(&mut self, limits: Limits) {
        self.next_limits = Some(limits);
    }

    pub fn log(&self) -> &MemoryLog {
        &self.log
    }

    /// Returns the head of `stream`, as the log holds it.
    pub fn stored_head(&self, stream: &Path) -> Option<Head> {
        self.log.head(&Self::stream(stream)).ok().flatten()
    }

    fn stream(path: &Path) -> StreamId {
        StreamId {
            identity: Self::IDENTITY,
            path: path.to_owned(),
        }
    }

    fn ended(&self) -> bool {
        matches!(self.connection, Connection::Ended | Connection::Vanished)
    }

    /// Carries out a request, or meets the planned fault instead.
    fn request(
        &mut self,
        carry_out: impl FnOnce(&mut MemoryLog) -> Result<Answer, UploadError>,
    ) -> Result<(), UploadError> {
        if self.ended() {
            return Err(UploadError::Ended("dropped".into()));
        }
        let fault = match self.connection {
            Connection::Hung => Fault::Hang,
            _ => self.faults.pop_front().unwrap_or(Fault::Pass),
        };
        let answer = match fault {
            Fault::Busy(retry_after) => Answer::Busy { retry_after },
            _ => carry_out(&mut self.log)?,
        };
        match fault {
            Fault::Pass | Fault::Busy(_) => self.answers.push_back(answer),
            Fault::Drop => self.connection = Connection::Ended,
            Fault::Vanish => self.connection = Connection::Vanished,
            Fault::Hang => self.connection = Connection::Hung,
        }
        Ok(())
    }
}

impl Upload for MemoryUpload {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn head(&mut self, stream: &Path) -> Result<(), UploadError> {
        let stream = Self::stream(stream);
        self.request(|log| {
            Ok(Answer::Head(
                log.head(&stream).map_err(|_| UploadError::Unavailable)?,
            ))
        })
    }

    fn append(&mut self, stream: &Path, append: &Append) -> Result<(), UploadError> {
        let stream = Self::stream(stream);
        let append = append.clone();
        self.request(|log| match log.append(&stream, append, &Unredacted) {
            Ok(appended) => Ok(Answer::Appended(appended)),
            Err(AppendError::Corrupt(_)) => Ok(Answer::Corrupt),
            Err(_) => Err(UploadError::Unavailable),
        })
    }

    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
        let answer = match self.answers.pop_front() {
            Some(answer) => Ok(answer),
            None if self.ended() => Err(UploadError::Ended("dropped".into())),
            None => return Box::pin(std::future::pending()),
        };
        Box::pin(async move { answer })
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        if self.connection == Connection::Vanished {
            return Box::pin(std::future::pending());
        }
        self.answers.clear();
        self.connection = Connection::Up;
        if let Some(limits) = self.next_limits.take() {
            self.limits = limits;
        }
        Box::pin(async { Ok(()) })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        self.answers.clear();
        self.connection = Connection::Ended;
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::append;

    fn limits() -> Limits {
        Limits::new(1 << 20, 8).unwrap()
    }

    #[compio::test]
    async fn a_memory_upload_is_an_upload() {
        crate::conformance::run(&mut MemoryUpload::new(limits())).await;
    }

    #[compio::test]
    async fn a_memory_upload_refuses_or_drops_as_told() {
        let mut upload = MemoryUpload::new(limits());
        let stream = Path::new("claude/p/s.jsonl");
        upload.fault(Fault::Busy(Duration::from_secs(5)));
        upload.fault(Fault::Drop);
        upload.head(stream).unwrap();
        upload
            .append(stream, &append(Head::empty(0), "a\n"))
            .unwrap();
        assert!(upload.head(stream).is_err(), "nothing goes past a drop");
        assert!(matches!(
            upload.answer().await.unwrap(),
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
            upload.answer().await.unwrap(),
            Answer::Head(Some(_))
        ));
    }
}
