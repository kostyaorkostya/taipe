use std::time::{Duration, Instant};

use taipe_core::log::{Lsn, TopicId};
use taipe_core::registry::OperationId;
use taipe_proto::backup::v1::Record;
use taipe_wire::admin::{self, Reason};
use taipe_wire::backup::{BackupAnswer, BackupRequest, BackupServer, Failure, Reply};
use taipe_wire::message;

use super::Backup;
use super::in_flight::{Answer, Channel, InFlight, RequestId};
use super::store::{Finishing, Storing};

/// One connection on the backup socket, without its I/O: the admin CLI's
/// bytes in, the request in progress, and the bytes to send back.
pub struct Connection {
    server: BackupServer,
    doing: Option<Doing>,
    heard: Instant,
    timeout: Duration,
    batch_bytes: u64,
    stopping: Option<Instant>,
}

enum Doing {
    Store(Box<Storing>, Reply),
    Finish(Finishing, Reply),
}

/// What the driver does next for a connection.
#[derive(Debug)]
pub enum Next {
    /// Runs the read, then answers it with [`Connection::answer_read`].
    Read(Read),
    /// Waits until the admin CLI sends more, if `cli`, an answer arrives on
    /// the channel, or `deadline` passes.
    Wait {
        cli: bool,
        deadline: Option<Instant>,
    },
    /// The connection is over once its output is written.
    Ended,
}

/// A read of a topic's entries for the operation in progress.
#[derive(Debug)]
pub struct Read {
    pub operation: OperationId,
    pub topic: TopicId,
    pub after: Lsn,
    pub upto: Lsn,
    pub reply: Reply,
}

impl Connection {
    /// Serves a connection opened at `now`, whose records are at most
    /// `max_record` bytes, cutting a store's batches at `batch_bytes` as
    /// [`Batching`](super::Batching) says, and ending a wait on the admin
    /// CLI or the ingest worker after `timeout`.
    #[must_use]
    pub fn new(max_record: u64, batch_bytes: u64, timeout: Duration, now: Instant) -> Self {
        Self {
            server: BackupServer::new(max_record),
            doing: None,
            heard: now,
            timeout,
            batch_bytes,
            stopping: None,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.server.push(bytes);
    }

    /// Reads the end of the admin CLI's stream.
    ///
    /// # Errors
    ///
    /// Returns [`admin::Error::Truncated`] if the admin CLI sent no `End`.
    pub fn eof(&mut self) -> Result<(), admin::Error> {
        self.server.eof()
    }

    /// Notes that the admin CLI had sent nothing more when asked.
    pub fn drained(&mut self) {
        if let Some(Doing::Store(storing, _)) = &mut self.doing {
            storing.drained();
        }
    }

    /// Takes the answer to a call that the request `id` made, if it is the
    /// one in progress.
    pub fn answered(&mut self, id: RequestId, answer: Answer, in_flight: &mut InFlight) {
        let ours = match &self.doing {
            Some(Doing::Store(storing, _)) => storing.id() == id,
            Some(Doing::Finish(finishing, _)) => finishing.id() == id,
            None => false,
        };
        if !ours {
            return;
        }
        match (&mut self.doing, answer) {
            (Some(Doing::Store(storing, _)), Answer::Store(answer)) => {
                storing.answered(answer, in_flight);
            }
            (Some(Doing::Finish(finishing, _)), Answer::Finish(answer)) => {
                finishing.answered(answer);
            }
            _ => unreachable!("a request is answered only for the calls it made"),
        }
    }

    /// Takes no further request, and ends the connection by `until`: a
    /// request that [`Storing::stops_at_once`] or
    /// [`Finishing::stops_at_once`] is answered as unavailable at once, and
    /// any other once it has its outcome, or as unavailable at `until`.
    pub fn stop(&mut self, in_flight: &mut InFlight, until: Instant) {
        self.stopping = Some(until);
        let at_once = match &self.doing {
            Some(Doing::Store(storing, _)) => storing.stops_at_once(in_flight),
            Some(Doing::Finish(finishing, _)) => finishing.stops_at_once(in_flight),
            None => false,
        };
        if at_once {
            self.give_up(in_flight);
        }
        self.server.close(Reason::Shutdown);
    }

    /// Answers the request in progress as unavailable and ends the
    /// connection with `SHUTDOWN`.
    pub fn abort(&mut self, in_flight: &mut InFlight) {
        self.give_up(in_flight);
        self.server.close(Reason::Shutdown);
    }

    fn give_up(&mut self, in_flight: &mut InFlight) {
        match self.doing.take() {
            Some(Doing::Store(mut storing, reply)) => {
                storing.abandon(in_flight);
                self.server.answer(reply, Err(Failure::Unavailable));
            }
            Some(Doing::Finish(finishing, reply)) => {
                finishing.abandon(in_flight);
                self.server.answer(reply, Err(Failure::Unavailable));
            }
            None => {}
        }
    }

    /// Serves the connection at `now` as far as it can without waiting.
    ///
    /// # Errors
    ///
    /// Returns the channel's error when a call cannot be handed over.
    pub fn step(
        &mut self,
        role: &mut Backup<'_>,
        in_flight: &mut InFlight,
        channel: &mut dyn Channel,
        now: Instant,
    ) -> Result<Next, taipe_ipc::Error> {
        loop {
            let next = match self.doing.take() {
                Some(Doing::Store(storing, reply)) => {
                    self.store(storing, reply, in_flight, channel, now)?
                }
                Some(Doing::Finish(finishing, reply)) => {
                    self.finish(finishing, reply, in_flight, now)
                }
                None => self.next_request(role, in_flight, channel, now)?,
            };
            if let Some(next) = next {
                return Ok(next);
            }
        }
    }

    fn store(
        &mut self,
        mut storing: Box<Storing>,
        reply: Reply,
        in_flight: &mut InFlight,
        channel: &mut dyn Channel,
        now: Instant,
    ) -> Result<Option<Next>, taipe_ipc::Error> {
        if storing.notice(in_flight, now) {
            self.heard = now;
        }
        while storing.wants_record(in_flight) && self.server.wants_input() {
            match self.server.next_record() {
                Ok(Some(record)) => {
                    self.heard = now;
                    storing.record(record, in_flight, now);
                    in_flight.send(channel)?;
                    storing.notice(in_flight, now);
                }
                Ok(None) => break,
                Err(_) => {
                    storing.abandon(in_flight);
                    return Ok(Some(Next::Ended));
                }
            }
        }
        if storing.notice(in_flight, now) {
            self.heard = now;
        }
        let taking = storing.wants_record(in_flight);
        let answer = if self.server.is_finished() {
            storing.abandon(in_flight);
            return Ok(Some(Next::Ended));
        } else if taking && !self.server.wants_input() {
            storing.abandon(in_flight);
            Some(Err(Failure::Unavailable))
        } else if taking && now >= self.heard + self.timeout {
            storing.abandon(in_flight);
            self.server.answer(reply, Err(Failure::Unavailable));
            self.server.close(Reason::Idle);
            return Ok(None);
        } else if let Some(answer) = storing.outcome(in_flight, now) {
            Some(answer)
        } else if storing.notice(in_flight, now) {
            self.heard = now;
            self.doing = Some(Doing::Store(storing, reply));
            return Ok(None);
        } else if self.stopping.is_some_and(|until| now >= until) {
            storing.abandon(in_flight);
            Some(Err(Failure::Unavailable))
        } else {
            None
        };
        if let Some(answer) = answer {
            self.answer(reply, answer, now);
            return Ok(None);
        }
        let cli = storing.wants_record(in_flight);
        let deadline = [
            storing.deadline(),
            cli.then_some(self.heard + self.timeout),
            self.stopping,
        ]
        .into_iter()
        .flatten()
        .min();
        self.doing = Some(Doing::Store(storing, reply));
        Ok(Some(Next::Wait { cli, deadline }))
    }

    fn finish(
        &mut self,
        mut finishing: Finishing,
        reply: Reply,
        in_flight: &mut InFlight,
        now: Instant,
    ) -> Option<Next> {
        let answer = finishing.outcome(in_flight, now).or_else(|| {
            self.stopping
                .is_some_and(|until| now >= until)
                .then_some(Err(Failure::Unavailable))
        });
        if let Some(answer) = answer {
            finishing.abandon(in_flight);
            self.answer(reply, answer, now);
            return None;
        }
        let deadline = [Some(finishing.deadline()), self.stopping]
            .into_iter()
            .flatten()
            .min();
        self.doing = Some(Doing::Finish(finishing, reply));
        Some(Next::Wait {
            cli: false,
            deadline,
        })
    }

    fn next_request(
        &mut self,
        role: &mut Backup<'_>,
        in_flight: &mut InFlight,
        channel: &mut dyn Channel,
        now: Instant,
    ) -> Result<Option<Next>, taipe_ipc::Error> {
        let request = match self.server.next_request() {
            Ok(Some(request)) => request,
            Ok(None) if self.server.is_finished() => return Ok(Some(Next::Ended)),
            Ok(None) if now >= self.heard + self.timeout => {
                self.server.close(Reason::Idle);
                return Ok(Some(Next::Ended));
            }
            Ok(None) => {
                return Ok(Some(Next::Wait {
                    cli: self.server.wants_input(),
                    deadline: Some(self.heard + self.timeout),
                }));
            }
            Err(_) => return Ok(Some(Next::Ended)),
        };
        let (operation, request, reply) = request;
        match request {
            BackupRequest::ReadEnd { topic } => {
                let answer = role.read_end(operation, topic);
                self.answer(reply, answer, now);
            }
            BackupRequest::ReadSection { topic, after, upto } => {
                return Ok(Some(Next::Read(Read {
                    operation,
                    topic,
                    after,
                    upto,
                    reply,
                })));
            }
            BackupRequest::StoreSection { section } => {
                self.heard = now;
                let admitted = role.admit_store(operation, section);
                let storing = Box::new(Storing::new(
                    in_flight.request_id(),
                    operation,
                    section,
                    admitted,
                    self.batch_bytes,
                    self.timeout,
                ));
                self.doing = Some(Doing::Store(storing, reply));
            }
            BackupRequest::FinishRestore => match role.admit_finish(operation) {
                Ok(()) => {
                    let id = in_flight.request_id();
                    let finishing = Finishing::new(id, operation, in_flight, now, self.timeout);
                    in_flight.send(channel)?;
                    self.doing = Some(Doing::Finish(finishing, reply));
                }
                Err(failure) => self.answer(reply, Err(failure), now),
            },
        }
        Ok(None)
    }

    fn answer(&mut self, reply: Reply, answer: Result<BackupAnswer, Failure>, now: Instant) {
        self.server.answer(reply, answer);
        self.heard = now;
    }

    /// Sends `record` as one the read in progress yields.
    ///
    /// # Errors
    ///
    /// Returns [`message::Error::TooLarge`] if `record` does not fit the
    /// messages that carry it, and sends nothing then.
    pub fn send_record(&mut self, record: &Record) -> Result<(), message::Error> {
        self.server.send_record(record)
    }

    /// Answers the read that [`Next::Read`] handed out, at `now`.
    pub fn answer_read(
        &mut self,
        reply: Reply,
        answer: Result<BackupAnswer, Failure>,
        now: Instant,
    ) {
        self.answer(reply, answer, now);
    }

    /// Moves what is to be sent to the admin CLI to the end of `out`.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        self.server.drain_output(out);
    }
}
