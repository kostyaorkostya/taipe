use std::collections::VecDeque;
use std::time::{Duration, Instant};

use taipe_proto::backup::v1::Record;
use taipe_wire::admin::{self, Reason};
use taipe_wire::backup::{BackupAnswer, BackupRequest, BackupServer, Failure, Reply};

use super::Backup;
use super::in_flight::{Answer, Channel, InFlight, RequestId};
use super::store::{Finishing, Storing};

/// One connection on the backup socket, without its I/O: the admin CLI's
/// bytes in, the request in progress, and the bytes to send back, which the
/// driver writes as the socket takes them.
pub struct Connection {
    server: BackupServer,
    doing: Option<Doing>,
    heard: Instant,
    timeout: Duration,
    batch_bytes: u64,
    stopping: Option<Instant>,
    out: Vec<u8>,
    written: usize,
    /// Where each record of the read in progress ends in `out`.
    ends: VecDeque<usize>,
    reading: Option<Reading>,
    /// When a write last made progress, while output is unwritten.
    progress_at: Option<Instant>,
}

/// A read whose records are being written, and its answer, which follows
/// them.
struct Reading {
    records: std::vec::IntoIter<Record>,
    answer: Result<BackupAnswer, Failure>,
    reply: Reply,
}

enum Doing {
    Store(Box<Storing>, Reply),
    Finish(Finishing, Reply),
}

/// What the driver does next for a connection.
#[derive(Debug)]
pub enum Next {
    /// Writes [`Connection::output`], if any, and waits until the admin CLI sends more, if `cli`, an answer arrives on
    /// the channel, or `deadline` passes.
    Wait {
        cli: bool,
        deadline: Option<Instant>,
    },
    /// The connection is over: the driver writes what the socket takes of
    /// [`Connection::output`] at once, and closes it.
    Ended,
}

impl Connection {
    /// Bytes of a read's records kept encoded and not yet written.
    const REFILL: usize = 64 << 10;

    /// How long before the end of a stop a read still being written is cut.
    const CUT: Duration = Duration::from_secs(1);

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
            out: Vec::new(),
            written: 0,
            ends: VecDeque::new(),
            reading: None,
            progress_at: None,
        }
    }

    /// Returns the bytes to write to the admin CLI next.
    #[must_use]
    pub fn output(&self) -> &[u8] {
        &self.out[self.written..]
    }

    /// Takes that a write at `now` put `written` bytes of
    /// [`output`](Self::output) in the socket.
    pub fn wrote(&mut self, written: usize, now: Instant) {
        self.written += written;
        if written > 0 {
            self.progress_at = Some(now);
        }
        self.fill();
        self.settle(now);
    }

    /// Encodes the read's records while less than [`Self::REFILL`] of them
    /// is unwritten, and its answer once all of them are written.
    fn fill(&mut self) {
        while self.out.len() - self.written < Self::REFILL {
            let Some(reading) = &mut self.reading else {
                return;
            };
            if let Some(record) = reading.records.next() {
                self.server
                    .send_record(&record)
                    .expect("a log's entry fits the messages of a record");
                self.server.drain_output(&mut self.out);
                self.ends.push_back(self.out.len());
            } else if self.written == self.out.len() {
                let Some(Reading { answer, reply, .. }) = self.reading.take() else {
                    return;
                };
                self.server.answer(reply, answer);
                self.server.drain_output(&mut self.out);
                self.ends.clear();
            } else {
                return;
            }
        }
    }

    /// Takes what the server queued into the output, and notes at `now`
    /// when output starts, or has all been written, which restarts the idle
    /// clock.
    fn settle(&mut self, now: Instant) {
        self.server.drain_output(&mut self.out);
        if self.written == self.out.len() {
            self.out.clear();
            self.written = 0;
            self.ends.clear();
            if self.progress_at.take().is_some() {
                self.heard = now;
            }
        } else {
            self.progress_at.get_or_insert(now);
            if self.written > self.out.len() / 2 {
                let written = self.written;
                self.out.drain(..written);
                self.ends.retain_mut(|end| {
                    *end = end.saturating_sub(written);
                    *end > 0
                });
                self.written = 0;
            }
        }
    }

    /// Drops the records not yet encoded and the output after the record
    /// being written, and answers the read as unavailable.
    fn cut(&mut self) {
        let Some(Reading { reply, .. }) = self.reading.take() else {
            return;
        };
        let keep = self
            .ends
            .iter()
            .copied()
            .find(|&end| end >= self.written)
            .unwrap_or(self.out.len());
        self.out.truncate(keep);
        self.ends.clear();
        self.server.answer(reply, Err(Failure::Unavailable));
    }

    fn drop_output(&mut self) {
        self.reading = None;
        self.out.clear();
        self.written = 0;
        self.ends.clear();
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

    /// Ends the connection as [`stop`](Self::stop) does, but answers a store
    /// or a finish in progress as unavailable at once, as the ingest worker
    /// is gone.
    pub fn lose_worker(&mut self, in_flight: &mut InFlight, until: Instant) {
        self.give_up(in_flight);
        self.stop(in_flight, until);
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
    /// Returns the channel's error when a call cannot be handed over; the
    /// request that made it stays in progress, to be given up.
    pub fn step(
        &mut self,
        role: &mut Backup<'_>,
        in_flight: &mut InFlight,
        channel: &mut dyn Channel,
        now: Instant,
    ) -> Result<Next, taipe_ipc::Error> {
        loop {
            self.settle(now);
            if self.reading.is_some() || !self.output().is_empty() {
                return Ok(self.writing(now));
            }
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
                self.settle(now);
                if matches!(next, Next::Ended) || self.output().is_empty() {
                    return Ok(next);
                }
            }
        }
    }

    /// Returns what the driver does while output is unwritten: no request is
    /// taken meanwhile.
    fn writing(&mut self, now: Instant) -> Next {
        if let Some(until) = self.stopping {
            if now >= until {
                return Next::Ended;
            }
            if self.reading.is_some() && now + Self::CUT >= until {
                self.cut();
                self.settle(now);
            }
        }
        if self.server.is_finished() && self.stopping.is_none() {
            return Next::Ended;
        }
        if self.progress_at.is_some_and(|at| now >= at + self.timeout) {
            self.drop_output();
            return Next::Ended;
        }
        let cut = self
            .stopping
            .filter(|_| self.reading.is_some())
            .and_then(|until| until.checked_sub(Self::CUT));
        let deadline = [
            self.progress_at.map(|at| at + self.timeout),
            cut,
            self.stopping,
        ]
        .into_iter()
        .flatten()
        .min();
        Next::Wait {
            cli: false,
            deadline,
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
                    if let Err(error) = in_flight.send(channel) {
                        self.doing = Some(Doing::Store(storing, reply));
                        return Err(error);
                    }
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
            self.answer(reply, answer);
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
            self.answer(reply, answer);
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
                self.answer(reply, answer);
            }
            BackupRequest::ReadSection { topic, after, upto } => {
                let mut records = Vec::new();
                let answer = role.read_section(operation, topic, after, upto, &mut |record| {
                    records.push(record);
                });
                if answer.is_err() {
                    self.answer(reply, answer);
                } else {
                    self.reading = Some(Reading {
                        records: records.into_iter(),
                        answer,
                        reply,
                    });
                    self.fill();
                }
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
                    self.doing = Some(Doing::Finish(finishing, reply));
                    in_flight.send(channel)?;
                }
                Err(failure) => self.answer(reply, Err(failure)),
            },
        }
        Ok(None)
    }

    fn answer(&mut self, reply: Reply, answer: Result<BackupAnswer, Failure>) {
        self.server.answer(reply, answer);
    }
}
