use std::collections::VecDeque;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_core::index::Timestamp;

use bytes::Bytes;

use taipe_core::log::{
    Append, AppendError, Appended, Head, IdentityId, LogWrite, MemoryLog, StreamId, TopicId,
    Unredacted,
};
use taipe_wire::noise::StartNonce;

use crate::testing::Deadline;
use crate::{Answer, Limits, Upload, UploadError, Waiting};

pub struct MemoryUpload {
    /// Ends the test that made the upload if it spins or hangs, as one does
    /// whose ingestion polls an upload that answers at once forever.
    _deadline: Deadline,
    log: MemoryLog,
    /// Every append committed, in order, with the time it was stored at, so
    /// that a rollback can lose the newest of them.
    committed: Vec<(StreamId, Append, Timestamp)>,
    limits: Limits,
    /// How many times the destination restarted, which its start nonce
    /// tells.
    restarts: u64,
    /// The commits the destination loses as it restarts on the next
    /// reconnect, if it does.
    restart_on_reconnect: Option<usize>,
    answers: VecDeque<Answer>,
    faults: VecDeque<Fault>,
    connection: Connection,
    next_limits: Option<Limits>,
    created: Instant,
    /// Requests each connection takes before [`Upload::last_start`]
    /// passes, if any number does.
    requests_before_last_start: Option<usize>,
    /// The connection's [`Upload::last_start`], if set.
    last_start: Option<Instant>,
    /// Requests the connection took.
    requests: usize,
    pub finished: usize,
    /// Answers dropped by finishing.
    pub dropped: usize,
    /// Appends answered as duplicates.
    pub duplicates: usize,
    /// Head requests taken.
    pub heads: usize,
    /// Requests made past their connection's [`Upload::last_start`].
    pub past_last_start: usize,
    /// Whether finishing finds the connection fenced.
    pub fenced: bool,
    /// Whether finishing leaves the destination out of reach.
    pub vanish_on_finish: bool,
    /// Whether the destination, with nothing in flight, says something but
    /// never its end.
    pub speaks_without_ending: bool,
    /// What the next reconnect fails with, if anything.
    refused: Option<UploadError>,
}

#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Carries the request out as usual, so that a later one meets a fault.
    Pass,
    Busy(Duration),
    /// Answers the request `Corrupt`, carrying nothing out.
    Corrupt,
    /// Carries the request out, then ends the connection before answering
    /// it, so that its outcome is unknown to the sender.
    Drop,
    /// Ends the connection before the request reaches the destination, so
    /// that it is never carried out and its sender cannot tell.
    Cut,
    /// As [`Fault::Drop`], and reconnecting never completes.
    Vanish,
    /// Carries the request out, and answers neither it nor any after it.
    Hang,
    /// As [`MemoryUpload::crash`], losing as many commits as named, before
    /// the request is carried out.
    Restart(usize),
    /// Loses the newest commits, as many as named, before the request is
    /// carried out, and keeps the connection and the start nonce. A stream
    /// at rest is then as a revert of the host's memory and disk together
    /// leaves it.
    Revert(usize),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Connection {
    Up,
    Hung,
    Ended,
    Vanished,
}

impl MemoryUpload {
    const TOPIC: TopicId = TopicId([7; 16]);
    const IDENTITY: IdentityId = IdentityId([3; 16]);

    pub fn new(limits: Limits) -> Self {
        Self {
            _deadline: Deadline::start(),
            log: MemoryLog::new(Self::TOPIC),
            committed: Vec::new(),
            limits,
            restarts: 0,
            restart_on_reconnect: None,
            answers: VecDeque::new(),
            faults: VecDeque::new(),
            connection: Connection::Up,
            next_limits: None,
            created: SystemClock.now(),
            requests_before_last_start: None,
            last_start: None,
            requests: 0,
            finished: 0,
            dropped: 0,
            duplicates: 0,
            heads: 0,
            past_last_start: 0,
            fenced: false,
            vanish_on_finish: false,
            speaks_without_ending: false,
            refused: None,
        }
    }

    /// Has each connection's [`Upload::last_start`] pass once it took
    /// `requests`.
    pub fn last_start_after(&mut self, requests: usize) {
        self.requests_before_last_start = Some(requests);
    }

    /// Has the connection's [`Upload::last_start`] be `at`.
    pub fn last_start_at(&mut self, at: Instant) {
        self.last_start = Some(at);
    }

    pub fn fault(&mut self, fault: Fault) {
        self.faults.push_back(fault);
    }

    /// Has the destination restart between the connection's end and the
    /// next one, losing its newest `losing` commits.
    pub fn restart_on_reconnect(&mut self, losing: usize) {
        self.restart_on_reconnect = Some(losing);
    }

    /// Has the next reconnect fail as one to a Unix socket the collector
    /// may not connect to does.
    pub fn refuse_reconnect(&mut self) {
        self.refused = Some(UploadError::NotPermitted {
            path: "/run/taipe/ingest.sock".into(),
            source: std::io::ErrorKind::PermissionDenied.into(),
        });
    }

    pub fn reconnect_with(&mut self, limits: Limits) {
        self.next_limits = Some(limits);
    }

    pub fn log(&self) -> &MemoryLog {
        &self.log
    }

    pub fn stored_head(&self, stream: &[u8]) -> Option<Head> {
        self.log.head(&Self::stream(stream)).ok().flatten()
    }

    fn stream(path: &[u8]) -> StreamId {
        StreamId {
            identity: Self::IDENTITY,
            path: Bytes::copy_from_slice(path),
        }
    }

    /// Loses the newest `losing` commits, as a log rolled back to an earlier
    /// commit holds the ones before it.
    fn roll_back(&mut self, losing: usize) {
        self.committed
            .truncate(self.committed.len().saturating_sub(losing));
        self.log = MemoryLog::new(Self::TOPIC);
        for (stream, append, at) in &self.committed {
            self.log
                .append(stream, append.clone(), &Unredacted, *at)
                .expect("a commit is committed again in its order");
        }
    }

    fn restart(&mut self, losing: usize) {
        self.roll_back(losing);
        self.restarts += 1;
    }

    /// Restarts the destination now, as a power loss does: it loses its
    /// newest `losing` commits, the connection ends, and the next
    /// connection's reply carries another start nonce.
    pub fn crash(&mut self, losing: usize) {
        self.restart(losing);
        self.connection = Connection::Ended;
    }

    fn ended(&self) -> bool {
        matches!(self.connection, Connection::Ended | Connection::Vanished)
    }

    fn request(
        &mut self,
        carry_out: impl FnOnce(&mut MemoryLog) -> Result<Answer, UploadError>,
    ) -> Result<(), UploadError> {
        if self.ended() {
            return Err(UploadError::Ended("dropped".into()));
        }
        if SystemClock.now() >= self.last_start() {
            self.past_last_start += 1;
        }
        self.requests += 1;
        let fault = match self.connection {
            Connection::Hung => Fault::Hang,
            _ => self.faults.pop_front().unwrap_or(Fault::Pass),
        };
        match fault {
            Fault::Restart(losing) => {
                self.crash(losing);
                return Ok(());
            }
            Fault::Cut => {
                self.connection = Connection::Ended;
                return Ok(());
            }
            Fault::Revert(losing) => self.roll_back(losing),
            _ => {}
        }
        let answer = match fault {
            Fault::Busy(retry_after) => Answer::Busy { retry_after },
            Fault::Corrupt => Answer::Corrupt,
            _ => carry_out(&mut self.log)?,
        };
        if let Answer::Appended(Appended::Duplicate(_)) = answer {
            self.duplicates += 1;
        }
        match fault {
            Fault::Pass | Fault::Busy(_) | Fault::Corrupt | Fault::Revert(_) => {
                self.answers.push_back(answer);
            }
            Fault::Drop => self.connection = Connection::Ended,
            Fault::Vanish => self.connection = Connection::Vanished,
            Fault::Hang => self.connection = Connection::Hung,
            Fault::Restart(_) | Fault::Cut => unreachable!("carried nothing out"),
        }
        Ok(())
    }
}

impl Upload for MemoryUpload {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn start_nonce(&self) -> StartNonce {
        StartNonce(self.restarts.to_be_bytes())
    }

    fn last_start(&self) -> Instant {
        match self.requests_before_last_start {
            Some(requests) if self.requests >= requests => self.created,
            _ => self
                .last_start
                .unwrap_or(self.created + Duration::from_hours(24)),
        }
    }

    fn head(&mut self, stream: &[u8]) -> Result<(), UploadError> {
        let stream = Self::stream(stream);
        self.heads += 1;
        self.request(|log| {
            Ok(Answer::Head(
                log.head(&stream).map_err(|_| UploadError::Unavailable)?,
            ))
        })
    }

    fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError> {
        let stream = Self::stream(stream);
        let at = Timestamp(SystemClock.wall().as_millisecond());
        let mut committed = false;
        self.request(
            |log| match log.append(&stream, append.clone(), &Unredacted, at) {
                Ok((appended, _)) => {
                    committed = matches!(appended, Appended::Committed(_));
                    Ok(Answer::Appended(appended))
                }
                Err(AppendError::Corrupt(_)) => Ok(Answer::Corrupt),
                Err(_) => Err(UploadError::Unavailable),
            },
        )?;
        if committed {
            self.committed.push((stream, append.clone(), at));
        }
        Ok(())
    }

    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
        let answer = match self.answers.pop_front() {
            Some(answer) => Ok(answer),
            None if self.ended() => Err(UploadError::Ended("dropped".into())),
            None => return Box::pin(std::future::pending()),
        };
        Box::pin(async move { answer })
    }

    fn spoken(&mut self) -> Waiting<'_, ()> {
        if self.speaks_without_ending {
            Box::pin(async {})
        } else {
            Box::pin(std::future::pending())
        }
    }

    fn take_end(&mut self) -> Waiting<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        if self.connection == Connection::Vanished {
            return Box::pin(std::future::pending());
        }
        if let Some(refused) = self.refused.take() {
            return Box::pin(async { Err(refused) });
        }
        self.answers.clear();
        self.connection = Connection::Up;
        if let Some(losing) = self.restart_on_reconnect.take() {
            self.restart(losing);
        }
        self.requests = 0;
        self.last_start = None;
        if let Some(limits) = self.next_limits.take() {
            self.limits = limits;
        }
        Box::pin(async { Ok(()) })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        self.finished += 1;
        self.dropped += self.answers.len();
        self.answers.clear();
        self.connection = if self.vanish_on_finish {
            Connection::Vanished
        } else {
            Connection::Ended
        };
        let finished = if self.fenced {
            Err(UploadError::Fenced {
                hello: jiff::Timestamp::UNIX_EPOCH,
            })
        } else {
            Ok(())
        };
        Box::pin(async { finished })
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
    async fn a_memory_upload_counts_the_requests_made_past_the_last_start() {
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(1);
        let stream = b"claude/p/s.jsonl";
        upload.head(stream).unwrap();
        assert_eq!(upload.past_last_start, 0);
        upload.head(stream).unwrap();
        assert_eq!(upload.past_last_start, 1);
        upload.reconnect().await.unwrap();
        upload.head(stream).unwrap();
        assert_eq!(upload.past_last_start, 1);
    }

    #[compio::test]
    async fn a_memory_upload_refuses_or_drops_as_told() {
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/p/s.jsonl";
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

    #[compio::test]
    async fn a_memory_upload_cut_short_carries_nothing_out_and_keeps_its_nonce() {
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/p/s.jsonl";
        let before = upload.start_nonce();
        upload.fault(Fault::Cut);
        upload
            .append(stream, &append(Head::empty(0), "a\n"))
            .unwrap();
        assert!(upload.head(stream).is_err(), "nothing goes past a cut");
        assert!(matches!(upload.answer().await, Err(UploadError::Ended(_))));
        upload.reconnect().await.unwrap();
        assert_eq!(upload.stored_head(stream), None);
        assert_eq!(upload.start_nonce(), before);
    }

    #[compio::test]
    async fn a_memory_upload_crashing_loses_its_newest_commits_at_once_and_ends_the_connection() {
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/p/s.jsonl";
        let first = append(Head::empty(0), "a\n");
        upload.append(stream, &first).unwrap();
        let Answer::Appended(Appended::Committed(kept)) = upload.answer().await.unwrap() else {
            panic!("not committed");
        };
        upload.append(stream, &append(kept, "b\n")).unwrap();
        let before = upload.start_nonce();
        upload.crash(1);
        assert_eq!(upload.stored_head(stream), Some(kept));
        assert!(upload.head(stream).is_err(), "the connection ended");
        upload.reconnect().await.unwrap();
        assert_ne!(upload.start_nonce(), before);
    }

    #[compio::test]
    async fn a_memory_upload_reverted_loses_its_newest_commits_and_keeps_its_connection_and_nonce()
    {
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/p/s.jsonl";
        upload
            .append(stream, &append(Head::empty(0), "a\n"))
            .unwrap();
        let Answer::Appended(Appended::Committed(kept)) = upload.answer().await.unwrap() else {
            panic!("not committed");
        };
        upload.append(stream, &append(kept, "b\n")).unwrap();
        upload.answer().await.unwrap();
        let before = upload.start_nonce();
        upload.fault(Fault::Revert(1));
        upload.head(stream).unwrap();
        assert!(
            matches!(upload.answer().await.unwrap(), Answer::Head(Some(head)) if head == kept),
            "the revert came before the request was carried out, and the request was answered"
        );
        assert_eq!(upload.start_nonce(), before);
    }

    #[compio::test]
    async fn a_memory_upload_restarting_loses_its_newest_commits_and_draws_another_nonce() {
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/p/s.jsonl";
        let first = append(Head::empty(0), "a\n");
        upload.append(stream, &first).unwrap();
        let Answer::Appended(Appended::Committed(kept)) = upload.answer().await.unwrap() else {
            panic!("not committed");
        };
        upload.append(stream, &append(kept, "b\n")).unwrap();
        upload.append(stream, &first).unwrap();
        upload.answer().await.unwrap();
        upload.answer().await.unwrap();
        let before = upload.start_nonce();
        upload.fault(Fault::Restart(1));
        upload.head(stream).unwrap();
        assert!(matches!(upload.answer().await, Err(UploadError::Ended(_))));
        upload.reconnect().await.unwrap();
        assert_ne!(upload.start_nonce(), before);
        assert_eq!(upload.stored_head(stream), Some(kept));
    }
}
