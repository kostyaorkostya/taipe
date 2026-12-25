//! The backup server as it runs: one connection at a time on the backup
//! socket, each read answered from the logs and the control database, and
//! each store and finish made of calls to the ingest worker on its channel.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::Instant;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::Beat as _;
use taipe_core::clock::Clock;
use taipe_core::log::Trained;
use taipe_ipc::{Pending, PollClient};
use taipe_roles::backup::{Answer, Backup, Batching, Channel, Connection, InFlight, Next};
use taipe_roles::heartbeat::{Beating, ProcessHeartbeat};
use taipe_roles::ingest::TrainError;
use taipe_roles::ingest::backup::{Backup as Protocol, BackupError, Request, Stored};
use taipe_sqlite::{SqliteReaders, SqliteRegistryReader};
use tracing::{debug, info, info_span};

use crate::admin::{TIMEOUT, timespec};

/// Bytes read from a connection at once.
const READ_CHUNK: usize = 64 << 10;
/// Bytes a record holds beside what an entry keeps: its path, harness,
/// digest and the rest, each within its cap.
const RECORD_OVERHEAD: u64 = 8 << 10;

/// Serves `listener` with the logs and the control database under `data`,
/// whose entries keep at most `line_ceiling` bytes, until `stop` turns
/// readable, reading the time from `clock`. Stores and finishes by calls
/// on `worker`, as `batching` says, and hangs it up at the end.
///
/// # Errors
///
/// Returns the error of the channel, of waiting on `listener` or `stop`, or
/// of accepting a connection other than one that passes.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the backup server"
)]
pub fn backup(
    data: &Path,
    listener: &UnixListener,
    worker: PollClient<Protocol>,
    line_ceiling: u64,
    batching: Batching,
    stop: impl AsFd,
    clock: &dyn Clock,
    heartbeat: &Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> io::Result<()> {
    let _span = info_span!("backup").entered();
    let mut readers =
        SqliteReaders::one_log_at_a_time(data, line_ceiling).beating(heartbeat.clone());
    let mut registry = SqliteRegistryReader::new(data).beating(heartbeat.clone());
    let limits = Limits {
        max_record: max_record(line_ceiling),
        batching,
        timeout: TIMEOUT,
        turn_bytes: Serving::TURN_BYTES,
    };
    Serving::new(
        Backup::new(&mut readers, &mut registry),
        worker,
        limits,
        clock,
        Beating::new(&**heartbeat, every),
    )
    .run(listener, stop.as_fd())
}

/// What bounds the backup server's connections and calls.
#[derive(Clone, Copy)]
struct Limits {
    max_record: u64,
    batching: Batching,
    /// How long a connection may idle, and a request wait on the ingest
    /// worker.
    timeout: Duration,
    /// Bytes one turn writes to the admin CLI at most, past which the
    /// channel is served before more is written.
    turn_bytes: usize,
}

/// Returns the bytes a record may take encoded, of an entry that keeps at
/// most `line_ceiling` bytes.
pub(crate) fn max_record(line_ceiling: u64) -> u64 {
    line_ceiling.saturating_add(RECORD_OVERHEAD)
}

/// The channel client, with each call's typed answer to come, in order.
struct PollChannel {
    client: PollClient<Protocol>,
    waiting: VecDeque<Waiting>,
}

enum Waiting {
    Store(Pending<Result<Stored, BackupError>>),
    Finish(Pending<Result<(), BackupError>>),
    Train(Pending<Result<Option<Trained>, TrainError>>),
}

impl Channel for PollChannel {
    fn call(&mut self, request: Request) -> Result<(), taipe_ipc::Error> {
        let waiting = match request {
            Request::Store(store) => Waiting::Store(self.client.call(store)?),
            Request::Finish(finish) => Waiting::Finish(self.client.call(finish)?),
            Request::Train(train) => Waiting::Train(self.client.call(train)?),
        };
        self.waiting.push_back(waiting);
        Ok(())
    }

    fn answer(&mut self, now: Instant) -> Option<Answer> {
        let (answer, waiting) = match self.waiting.pop_front()? {
            Waiting::Store(pending) => match pending.answer(now) {
                Ok(answer) => (Some(Answer::Store(answer)), None),
                Err(pending) => (None, Some(Waiting::Store(pending))),
            },
            Waiting::Finish(pending) => match pending.answer(now) {
                Ok(answer) => (Some(Answer::Finish(answer)), None),
                Err(pending) => (None, Some(Waiting::Finish(pending))),
            },
            Waiting::Train(pending) => match pending.answer(now) {
                Ok(answer) => (Some(Answer::Train(answer)), None),
                Err(pending) => (None, Some(Waiting::Train(pending))),
            },
        };
        if let Some(waiting) = waiting {
            self.waiting.push_front(waiting);
        }
        answer
    }
}

/// What the backup server holds as it serves.
struct Serving<'r, 'c> {
    channel: PollChannel,
    /// Whether the channel is still polled: not once it has ended or failed.
    channel_open: bool,
    in_flight: InFlight,
    role: Backup<'r>,
    connection: Option<Held>,
    limits: Limits,
    /// Whether the stop has been read.
    stopped: bool,
    /// How the ingest worker's channel ended before a stop.
    gone: Option<taipe_ipc::Error>,
    /// When the connection must have ended, once a stop has been read or the
    /// worker has gone.
    until: Option<Instant>,
    clock: &'c dyn Clock,
    beating: Beating<'c>,
    /// Whether the registry has been read, after which the server serves.
    read: bool,
}

/// The connection served, with what it waits for.
struct Held {
    stream: UnixStream,
    connection: Connection,
    cli: bool,
    deadline: Option<Instant>,
}

/// How writing a connection's output ended.
enum Written {
    /// There was output, and all of it was written.
    Emptied,
    /// There was nothing to write, or the socket took no more.
    Paused,
    /// The turn's bytes were all spent with output left.
    Capped,
}

impl<'r, 'c> Serving<'r, 'c> {
    /// Bytes one write to the admin CLI takes at most.
    const WRITE_MAX: usize = 32 << 10;

    /// The turn's bytes outside tests: the socket's default buffer and one
    /// write.
    const TURN_BYTES: usize = 212_992 + Self::WRITE_MAX;

    /// How long the backup server's connection has to end after a stop or
    /// the ingest worker's going, and its channel to the worker to end as it
    /// hangs up: less than the starter's stop margin, so that it ends on its
    /// own rather than be killed.
    const HANG_UP: Duration = Duration::from_secs(5);

    fn new(
        role: Backup<'r>,
        worker: PollClient<Protocol>,
        limits: Limits,
        clock: &'c dyn Clock,
        beating: Beating<'c>,
    ) -> Self {
        Self {
            channel: PollChannel {
                client: worker,
                waiting: VecDeque::new(),
            },
            channel_open: true,
            in_flight: InFlight::new(limits.batching),
            role,
            connection: None,
            limits,
            stopped: false,
            gone: None,
            until: None,
            clock,
            beating,
            read: false,
        }
    }

    /// Serves `listener` as [`backup`] does until `stop` turns readable,
    /// then hangs up the channel.
    fn run(mut self, listener: &UnixListener, stop: BorrowedFd<'_>) -> io::Result<()> {
        let served = self.serve(listener, stop);
        let until = self
            .until
            .unwrap_or_else(|| self.clock.now() + Self::HANG_UP);
        if let Err(error) = Self::hang_up(&mut self.channel.client, until, self.clock) {
            debug!(%error, "the ingest worker's channel failed as it closed");
        }
        served
    }

    /// Hangs up `worker` and reads what the ingest worker sent on it, its
    /// channel hello included, until the channel has ended or `deadline`
    /// passes. A Unix socket closed with bytes unread resets its peer, which
    /// the ingest worker would report as its channel failing.
    fn hang_up(
        worker: &mut PollClient<Protocol>,
        deadline: Instant,
        clock: &dyn Clock,
    ) -> Result<(), taipe_ipc::Error> {
        worker.hang_up();
        while let Some(interest) = worker.flush()? {
            let left = deadline.saturating_duration_since(clock.now());
            if left.is_zero() {
                break;
            }
            let wait = timespec(left)?;
            match poll(&mut [PollFd::new(worker, interest)], Some(&wait)) {
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(io::Error::from(error).into()),
            }
            worker.receive()?;
        }
        Ok(())
    }

    /// Ticks the heartbeat if a tick is due at `now` and, until it could,
    /// reads the registry, serving once it has. Returns how long the server
    /// may wait before the next tick.
    fn beat(&mut self, now: Instant) -> Option<Duration> {
        let beat = self.beating.due(now);
        self.beating.beat();
        if !self.read && self.role.read_registry() {
            self.read = true;
            self.beating.serve();
        }
        beat
    }

    /// Returns how long the server may wait at `now`: not at all if
    /// `capped`, else until the connection's deadline, the hang-up's or the
    /// next tick, `beat` from now, whichever comes first, if any.
    fn wait(
        &self,
        capped: bool,
        now: Instant,
        beat: Option<Duration>,
    ) -> io::Result<Option<Timespec>> {
        if capped {
            return Ok(Some(Timespec::default()));
        }
        [
            self.connection.as_ref().and_then(|held| held.deadline),
            self.until,
        ]
        .into_iter()
        .flatten()
        .map(|deadline| deadline.saturating_duration_since(now))
        .chain(beat)
        .min()
        .map(timespec)
        .transpose()
    }

    fn serve(&mut self, listener: &UnixListener, stop: BorrowedFd<'_>) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let mut capped = false;
        loop {
            let looked = self.clock.now();
            let beat = self.beat(looked);
            let interest = self.flush();
            if self.connection.is_none() && (self.stopped || self.gone.is_some()) {
                return self.end(stop);
            }
            let listen = self.connection.is_none() && !self.stopped && self.gone.is_none();
            let mut fds = Vec::new();
            let stop_at = (!self.stopped).then(|| Self::poll_for(&mut fds, &stop, PollFlags::IN));
            let listener_at = listen.then(|| Self::poll_for(&mut fds, listener, PollFlags::IN));
            if let Some(interest) = interest {
                Self::poll_for(&mut fds, &self.channel.client, interest);
            }
            let mut cli_at = None;
            if let Some(held) = &self.connection {
                if !held.connection.output().is_empty() {
                    Self::poll_for(&mut fds, &held.stream, PollFlags::OUT);
                } else if held.cli {
                    cli_at = Some(Self::poll_for(&mut fds, &held.stream, PollFlags::IN));
                }
            }
            let timeout = self.wait(capped, looked, beat)?;
            let polled = match poll(&mut fds, timeout.as_ref()) {
                Ok(_) => true,
                Err(rustix::io::Errno::INTR) => false,
                Err(error) => return Err(error.into()),
            };
            let ready = |at: Option<usize>| {
                at.filter(|_| polled)
                    .map(|at| !fds[at].revents().is_empty())
            };
            let stopped = ready(stop_at) == Some(true);
            let arrived = ready(listener_at) == Some(true);
            let readable = ready(cli_at);
            drop(fds);
            let now = self.clock.now();
            if self.channel_open
                && let Err(error) = self.channel.client.receive()
            {
                self.lose_channel(error, now);
            }
            let answers = self.in_flight.take(&mut self.channel, now);
            if let Some(held) = &mut self.connection {
                for (id, answer) in answers {
                    held.connection.answered(id, answer, &mut self.in_flight);
                }
            }
            self.send(now);
            match readable {
                Some(true) => self.read_cli(),
                Some(false) => {
                    if let Some(held) = &mut self.connection {
                        held.connection.drained();
                    }
                }
                None => {}
            }
            if stopped {
                self.stopped = true;
                let until = *self.until.get_or_insert(now + Self::HANG_UP);
                if let Some(held) = &mut self.connection {
                    held.connection.stop(&mut self.in_flight, until);
                }
                self.in_flight.hang_up();
                self.channel.client.hang_up();
            }
            if arrived && self.gone.is_none() && !self.stopped {
                self.accept(listener, now)?;
            }
            capped = match self.step(now) {
                Ok(capped) => capped,
                Err(error) => {
                    self.lose_channel(error, now);
                    false
                }
            };
            self.send(now);
        }
    }

    /// `events` is never empty: `ppoll` reports a hang-up on a descriptor
    /// whatever it was asked for, and the loop would spin on it.
    fn poll_for<'f>(fds: &mut Vec<PollFd<'f>>, fd: &'f impl AsFd, events: PollFlags) -> usize {
        debug_assert!(!events.is_empty());
        fds.push(PollFd::new(fd, events));
        fds.len() - 1
    }

    /// Writes what is queued for the ingest worker, and returns what to poll
    /// its channel for while it is open.
    fn flush(&mut self) -> Option<PollFlags> {
        if !self.channel_open {
            return None;
        }
        let now = self.clock.now();
        match self.channel.client.flush() {
            Ok(Some(interest)) => Some(interest),
            Ok(None) => {
                self.lose_channel(taipe_ipc::Error::Closed, now);
                None
            }
            Err(error) => {
                self.lose_channel(error, now);
                None
            }
        }
    }

    fn send(&mut self, now: Instant) {
        if let Err(error) = self.in_flight.send(&mut self.channel) {
            self.lose_channel(error, now);
        }
    }

    /// Takes the channel out of the `ppoll`. Before a stop that means the
    /// ingest worker has gone: the connection then ends as at a stop.
    fn lose_channel(&mut self, error: taipe_ipc::Error, now: Instant) {
        self.channel_open = false;
        if self.stopped {
            return;
        }
        let until = *self.until.get_or_insert(now + Self::HANG_UP);
        if let Some(held) = &mut self.connection {
            held.connection.lose_worker(&mut self.in_flight, until);
        }
        self.in_flight.hang_up();
        self.gone = Some(error);
    }

    /// Ends serving once no connection is held after a stop or the
    /// worker's going: a channel the ingest worker closed or reset leaves
    /// the backup server to wait for `stop`; any other error is returned.
    fn end(&mut self, stop: BorrowedFd<'_>) -> io::Result<()> {
        let Some(gone) = self.gone.take() else {
            return Ok(());
        };
        if !matches!(gone, taipe_ipc::Error::Closed) {
            return Err(io::Error::other(gone));
        }
        if self.stopped {
            return Ok(());
        }
        info!(peer = "ingest worker", "the peer closed its channel");
        loop {
            let wait = self
                .beating
                .due(self.clock.now())
                .map(timespec)
                .transpose()?;
            self.beating.beat();
            let mut polled = [PollFd::new(&stop, PollFlags::IN)];
            match poll(&mut polled, wait.as_ref()) {
                Ok(_) if !polled[0].revents().is_empty() => return Ok(()),
                Ok(_) | Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn accept(&mut self, listener: &UnixListener, now: Instant) -> io::Result<()> {
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::Interrupted
                        | io::ErrorKind::ConnectionAborted
                ) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        stream.set_nonblocking(true)?;
        let limits = self.limits;
        self.connection = Some(Held {
            stream,
            connection: Connection::new(
                limits.max_record,
                limits.batching.batch_bytes,
                limits.timeout,
                now,
            ),
            cli: false,
            deadline: None,
        });
        Ok(())
    }

    /// Reads what the admin CLI sent, which `poll` found readable.
    fn read_cli(&mut self) {
        let Some(held) = &mut self.connection else {
            return;
        };
        let mut chunk = vec![0; READ_CHUNK];
        match held.stream.read(&mut chunk) {
            Ok(0) => {
                if let Err(error) = held.connection.eof() {
                    debug!(%error, "backup connection failed");
                }
            }
            Ok(read) => held.connection.push(&chunk[..read]),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                ) => {}
            Err(error) => {
                debug!(%error, "backup connection failed");
                self.drop_connection();
            }
        }
    }

    /// Serves the connection held as far as it goes at `now`, writing its
    /// output as the socket takes it, and returns whether the turn's bytes
    /// ran out with output left.
    fn step(&mut self, now: Instant) -> Result<bool, taipe_ipc::Error> {
        let mut left = self.limits.turn_bytes;
        let mut now = now;
        // `ppoll` reports the stream writable only once most of its buffer is
        // free (`unix_writable` in net/unix/af_unix.c), so a CLI that reads
        // less than that would be judged stalled without a write tried.
        if let Some(held) = &mut self.connection
            && !held.connection.output().is_empty()
        {
            match Self::write(held, &mut left, self.clock) {
                Err(error) => {
                    debug!(%error, "backup connection failed");
                    self.drop_connection();
                    return Ok(false);
                }
                Ok(_) => now = self.clock.now(),
            }
        }
        loop {
            let Some(held) = &mut self.connection else {
                return Ok(false);
            };
            let next = held.connection.step(
                &mut self.role,
                &mut self.in_flight,
                &mut self.channel,
                now,
            )?;
            if let Next::Wait { cli, deadline } = next {
                held.cli = cli;
                held.deadline = deadline;
            }
            let written = Self::write(held, &mut left, self.clock);
            match (next, written) {
                (_, Err(error)) => {
                    debug!(%error, "backup connection failed");
                    self.drop_connection();
                    return Ok(false);
                }
                (Next::Ended, Ok(_)) => {
                    self.connection = None;
                    return Ok(false);
                }
                (_, Ok(Written::Emptied)) => now = self.clock.now(),
                (_, Ok(Written::Capped)) => return Ok(true),
                (_, Ok(Written::Paused)) => return Ok(false),
            }
        }
    }

    /// Writes `held`'s output while the socket takes it, in writes of at most
    /// [`Self::WRITE_MAX`], spending the turn's bytes `left`.
    fn write(held: &mut Held, left: &mut usize, clock: &dyn Clock) -> io::Result<Written> {
        let mut wrote = false;
        loop {
            let output = held.connection.output();
            if output.is_empty() {
                return Ok(if wrote {
                    Written::Emptied
                } else {
                    Written::Paused
                });
            }
            if *left == 0 {
                return Ok(Written::Capped);
            }
            let len = output.len().min(Self::WRITE_MAX);
            match held.stream.write(&output[..len]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => {
                    *left = left.saturating_sub(written);
                    held.connection.wrote(written, clock.now());
                    wrote = true;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(Written::Paused);
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Drops the connection held, giving up its request.
    fn drop_connection(&mut self) {
        if let Some(mut held) = self.connection.take() {
            held.connection.give_up(&mut self.in_flight);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_backup::Convert;
    use taipe_core::clock::SystemClock;
    use taipe_core::index::Timestamp;
    use taipe_core::log::conformance::{push, section_of, stream};
    use taipe_core::log::section::Section;
    use taipe_core::log::{LogWrite, MemoryLog, MemoryLogs, StorageError, TopicId};
    use taipe_core::registry::{
        Audited, Change, MemoryRegistry, Operation, OperationId, RegistryRead, RegistryWrite,
    };
    use taipe_core::search::MemoryReaders;
    use taipe_ipc::{IncarnationId, Server, Share};
    use taipe_proto::backup::v1::{Record, record};
    use taipe_roles::ingest::{BackupShare, Config, RestoreMarker, Worker};
    use taipe_wire::admin::Reason;
    use taipe_wire::backup::{BackupAnswer, BackupClient, BackupRequest, Event, Failure};
    use tempfile::TempDir;

    use super::*;

    /// Ticks no one times.
    fn unbeaten() -> Beating<'static> {
        Beating::new(&(), Duration::MAX)
    }

    const SHORT: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(60);
    const WITHIN: Duration = Duration::from_secs(5);
    const INCARNATION: IncarnationId = IncarnationId([5; 32]);
    const TOPIC: TopicId = TopicId([1; 16]);
    const OPERATION: OperationId = OperationId([9; 16]);
    const FRAME: usize = 1 << 24;

    /// Hangs up a client of a fresh pair on a thread, by `deadline`, once
    /// `peer` has had the other end, and returns how it ended and when.
    fn hung_up(
        peer: impl FnOnce(UnixStream) + Send + 'static,
        deadline: Duration,
    ) -> (Result<(), String>, Instant) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        peer(theirs);
        let (done, ended) = mpsc::channel();
        thread::spawn(move || {
            let mut worker = PollClient::<Protocol>::new(ours, None, INCARNATION, 1 << 10).unwrap();
            let hung = Serving::hang_up(&mut worker, SystemClock.now() + deadline, &SystemClock);
            done.send((hung.map_err(|error| error.to_string()), SystemClock.now()))
                .unwrap();
        });
        ended.recv_timeout(WITHIN).unwrap()
    }

    #[test]
    fn a_hang_up_ends_at_its_deadline_when_the_ingest_worker_never_greets() {
        let (keep, kept) = mpsc::channel();
        let began = SystemClock.now();
        let (hung, at) = hung_up(move |theirs| keep.send(theirs).unwrap(), SHORT);
        assert_eq!(hung, Ok(()));
        assert!(at >= began + SHORT, "{:?}", at - began);
        drop(kept);
    }

    #[test]
    fn a_hang_up_ends_at_once_when_the_ingest_worker_is_gone() {
        let began = SystemClock.now();
        let (hung, at) = hung_up(drop, LONG);
        assert!(at < began + LONG, "{hung:?} after {:?}", at - began);
    }

    /// The marker of a restore in progress.
    struct Marker;

    impl RestoreMarker for Marker {
        fn is_present(&self) -> Result<bool, StorageError> {
            Ok(true)
        }

        fn remove(&mut self) -> Result<(), StorageError> {
            Ok(())
        }
    }

    /// Returns a registry where a backup is in progress and readers whose
    /// log of `TOPIC` holds `count` entries of `len` bytes.
    fn backing_up(count: usize, len: usize) -> (MemoryRegistry, MemoryReaders) {
        let mut registry = MemoryRegistry::new();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        registry.begin(Operation::Backup { id: OPERATION }).unwrap();
        let mut log = MemoryLog::new(TOPIC);
        let lines: Vec<String> = (0..count)
            .map(|n| format!("{n:08} {}\n", "x".repeat(len - 10)))
            .collect();
        push(&mut log, &stream(1, "a"), "h", &lines);
        let mut readers = MemoryReaders::default();
        readers.insert(TOPIC, log, None);
        (registry, readers)
    }

    fn read(upto: u64) -> BackupRequest {
        BackupRequest::ReadSection {
            topic: TOPIC,
            after: taipe_core::log::Lsn(0),
            upto: taipe_core::log::Lsn(upto),
        }
    }

    /// Greets the backup server on `theirs`, answers nothing, and says on
    /// `ended` when the channel ends.
    fn watched_worker(mut theirs: UnixStream, ended: mpsc::Sender<()>) {
        thread::spawn(move || {
            let hello = hello();
            theirs.write_all(&hello).unwrap();
            let mut buffer = vec![0; 64 << 10];
            while let Ok(1..) = theirs.read(&mut buffer) {}
            let _ = ended.send(());
        });
    }

    /// Returns a registry where `TOPIC` is live and a restore whose replay
    /// ended is in progress.
    fn restoring() -> MemoryRegistry {
        let mut registry = MemoryRegistry::new();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        registry
            .begin(Operation::Restore { id: OPERATION })
            .unwrap();
        registry.end_replay().unwrap();
        registry
    }

    /// Serves `theirs` as the ingest worker of restore mode does, over
    /// `registry` and logs of its own.
    fn restoring_worker(registry: &MemoryRegistry, theirs: UnixStream) {
        gated_worker(registry.reader(), theirs, None);
    }

    /// Runs each request as [`restoring_worker`] does, once it has said so
    /// on the first of `gate` and been let go on the second.
    struct Gated<'w, 'a> {
        restoring: taipe_roles::ingest::Restoring<'w, 'a>,
        gate: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    }

    impl taipe_ipc::Handler<Protocol> for Gated<'_, '_> {
        fn handle<'r>(
            &mut self,
            request: Request,
            reply: taipe_ipc::Reply<'r, Protocol>,
        ) -> Result<taipe_ipc::Sent<'r>, taipe_ipc::Error> {
            if let Some((arrived, go)) = &self.gate {
                arrived.send(()).unwrap();
                go.recv_timeout(WITHIN).unwrap();
            }
            taipe_ipc::Handler::handle(&mut self.restoring, request, reply)
        }
    }

    impl taipe_ipc::Tick for Gated<'_, '_> {}

    fn gated_worker(
        mut reader: impl RegistryRead + Send + 'static,
        mut theirs: UnixStream,
        gate: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    ) {
        thread::spawn(move || {
            let mut logs = MemoryLogs::default();
            let config = Config {
                rules: Vec::new(),
                sync: Duration::from_secs(1),
                backup_share: BackupShare::default(),
            };
            let mut worker = Worker::new(&mut logs, &mut reader, config)
                .unwrap()
                .restoring();
            let mut server = Server::new(&SystemClock);
            server
                .channel::<Protocol>(&mut theirs, INCARNATION, Share::WHOLE, None, FRAME)
                .unwrap();
            let mut marker = Marker;
            let mut gated = Gated {
                restoring: worker.serving_restore(&mut marker, &SystemClock),
                gate,
            };
            let _ = server.serve(&mut gated);
        });
    }

    /// Greets the backup server on `theirs` and then reads what it sends,
    /// answering nothing, until it hangs up, or once a call arrived if
    /// `vanishing`. Says on `arrived`, if given, each time it reads past the
    /// backup server's hello.
    fn greeting_worker(mut theirs: UnixStream, vanishing: bool, arrived: Option<mpsc::Sender<()>>) {
        thread::spawn(move || {
            let mut buffer = vec![0; 64 << 10];
            let hello = hello();
            theirs.write_all(&hello).unwrap();
            let mut taken = 0;
            while let Ok(read @ 1..) = theirs.read(&mut buffer) {
                taken += read;
                if taken > hello.len() {
                    if let Some(arrived) = &arrived {
                        let _ = arrived.send(());
                    }
                    if vanishing {
                        return;
                    }
                }
            }
        });
    }

    /// Returns the ingest worker's channel hello.
    fn hello() -> Vec<u8> {
        let mut hello = Vec::new();
        taipe_ipc::frame::write_frame(&mut hello, FRAME, |out| {
            out.extend_from_slice(&INCARNATION.0);
            out.extend_from_slice(<Protocol as taipe_ipc::Protocol>::NAME.as_bytes());
            Ok(())
        })
        .unwrap();
        hello
    }

    fn silent_worker(theirs: UnixStream) {
        greeting_worker(theirs, false, None);
    }

    /// Greets the backup server on `theirs` and then sends a frame longer
    /// than any the channel takes.
    fn garbling_worker(mut theirs: UnixStream) {
        thread::spawn(move || {
            let mut hello = hello();
            hello.extend_from_slice(&u32::MAX.to_le_bytes());
            theirs.write_all(&hello).unwrap();
            let mut buffer = vec![0; 64 << 10];
            while let Ok(1..) = theirs.read(&mut buffer) {}
        });
    }

    struct Served {
        dir: TempDir,
        client: UnixStream,
        stopper: UnixStream,
        ended: mpsc::Receiver<io::Result<()>>,
        sent: BackupClient,
    }

    /// Serves the backup socket on a thread over `registry`, waiting
    /// `timeout` at most, with `worker` serving the other end of its
    /// channel, and connects to it.
    fn served(
        registry: &MemoryRegistry,
        timeout: Duration,
        worker: impl FnOnce(UnixStream),
    ) -> Served {
        served_with(registry, MemoryReaders::default(), timeout, worker)
    }

    /// Serves as [`served`] does, reading the logs of `readers`.
    fn served_with(
        registry: &MemoryRegistry,
        mut readers: MemoryReaders,
        timeout: Duration,
        worker: impl FnOnce(UnixStream),
    ) -> Served {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let client = UnixStream::connect(&path).unwrap();
        client.set_read_timeout(Some(WITHIN)).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        worker(theirs);
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (done, ended) = mpsc::channel();
        let mut reader = registry.reader();
        thread::spawn(move || {
            let client = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let limits = Limits {
                max_record: 1 << 20,
                batching: Batching::default(),
                timeout,
                turn_bytes: Serving::TURN_BYTES,
            };
            let role = Backup::new(&mut readers, &mut reader);
            let served = Serving::new(role, client, limits, &SystemClock, unbeaten())
                .run(&listener, stop.as_fd());
            let _ = done.send(served);
        });
        Served {
            dir,
            client,
            stopper,
            ended,
            sent: BackupClient::new(1 << 20),
        }
    }

    impl Served {
        fn send(&mut self, request: BackupRequest, records: &[Record]) {
            self.sent.send(OPERATION, request).unwrap();
            for record in records {
                self.sent.send_record(record).unwrap();
            }
            let mut out = Vec::new();
            self.sent.drain_output(&mut out);
            self.client.write_all(&out).unwrap();
        }

        /// Reads what the backup server sends until its next answer or its end.
        fn next(&mut self) -> Event {
            let mut chunk = [0; 4096];
            loop {
                if let Some(event) = self.sent.next_event().unwrap() {
                    return event;
                }
                let read = self.client.read(&mut chunk).unwrap();
                assert_ne!(read, 0, "the backup server hung up without an end");
                self.sent.push(&chunk[..read]);
            }
        }

        fn answer(&mut self) -> Result<BackupAnswer, Failure> {
            match self.next() {
                Event::Answer { answer, .. } => answer,
                event => panic!("{event:?}"),
            }
        }

        fn stop(&mut self) -> io::Result<()> {
            self.stopper.write_all(&[0]).unwrap();
            self.ended.recv_timeout(WITHIN).unwrap()
        }
    }

    /// Returns the records of a section of `TOPIC` with three entries, its
    /// end last, and the section.
    fn section() -> (Vec<Record>, Section) {
        let mut log = MemoryLog::new(TOPIC);
        push(
            &mut log,
            &stream(1, "a"),
            "h",
            &["one\n", "two\n", "three\n"],
        );
        let section = Section {
            topic: TOPIC,
            end: LogWrite::end(&log).unwrap(),
        };
        let mut records: Vec<Record> = section_of(&log)
            .into_iter()
            .map(|entry| Record {
                body: Some(record::Body::Entry(entry.into_record())),
            })
            .collect();
        records.push(Record {
            body: Some(record::Body::SectionEnd(section.into_record())),
        });
        (records, section)
    }

    #[test]
    fn a_restore_is_stored_and_finished_by_calls_to_the_ingest_worker() {
        let registry = restoring();
        let mut served = served(&registry, LONG, |theirs| {
            restoring_worker(&registry, theirs);
        });
        let (records, section) = section();
        served.send(BackupRequest::StoreSection { section }, &records);
        assert_eq!(served.answer(), Ok(BackupAnswer::Stored));
        served.send(BackupRequest::FinishRestore, &[]);
        assert_eq!(served.answer(), Ok(BackupAnswer::Finished));
        assert!(served.stop().is_ok());
        assert_eq!(served.next(), Event::End(Reason::Shutdown));
    }

    #[test]
    fn a_store_the_ingest_worker_does_not_answer_fails_as_unavailable_and_serves_on() {
        let registry = restoring();
        let mut served = served(&registry, SHORT, silent_worker);
        let (records, section) = section();
        let asked = SystemClock.now();
        served.send(BackupRequest::StoreSection { section }, &records);
        assert_eq!(served.answer(), Err(Failure::Unavailable));
        assert!((SystemClock.now() - asked) >= SHORT);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert_eq!(served.answer(), Err(Failure::NoSuchOperation));
    }

    #[test]
    fn a_restore_whose_replay_outlasts_the_idle_time_stores_its_sections() {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        drop(taipe_sqlite::SqliteRegistry::open(&data).unwrap());
        let heartbeat: Arc<dyn ProcessHeartbeat + Send + Sync> = Arc::new(());

        let admin_socket = dir.path().join("admin.sock");
        let admin_listener = UnixListener::bind(&admin_socket).unwrap();
        let (_admin_stopper, admin_stop) = UnixStream::pair().unwrap();
        let (at, beating) = (data.clone(), heartbeat.clone());
        thread::spawn(move || {
            crate::admin::admin(
                &at,
                &admin_listener,
                [9; 32],
                admin_stop,
                taipe_roles::Mode::Restore,
                &taipe_wire::OsRandom,
                &SystemClock,
                &beating,
                Duration::MAX,
            )
        });

        // The admin server must open the control database before any reader
        // in this process: SQLite's unix VFS shares one `-shm` mapping per
        // file in a process, read-only when a `readonly_shm` reader opened
        // it first, and the writer then fails with SQLITE_READONLY.
        crate::admin_cli::Connection::open(&admin_socket)
            .unwrap()
            .end();
        let backup_socket = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&backup_socket).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        gated_worker(SqliteRegistryReader::new(&data), theirs, None);
        let (_stopper, stop) = UnixStream::pair().unwrap();
        let at = data.clone();
        thread::spawn(move || {
            let client = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let limits = Limits {
                max_record: 1 << 20,
                batching: Batching::default(),
                timeout: SHORT,
                turn_bytes: Serving::TURN_BYTES,
            };
            let mut readers = MemoryReaders::default();
            let mut registry = SqliteRegistryReader::new(&at);
            let role = Backup::new(&mut readers, &mut registry);
            Serving::new(role, client, limits, &SystemClock, unbeaten())
                .run(&listener, stop.as_fd())
        });

        let mut writer = taipe_backup::Writer::new(taipe_backup::Kind::Backup).unwrap();
        let created = Audited {
            seq: 1,
            at: Timestamp(0),
            uid: None,
            change: Change::CreateTopic {
                id: TOPIC,
                name: "topic".into(),
            },
        };
        writer
            .push(&Record::from(record::Body::AuditRecord(
                created.into_record(),
            )))
            .unwrap();
        let mut header = Vec::new();
        writer.drain_output(&mut header);
        let (records, section) = section();
        writer
            .push(&Record::from(record::Body::SectionStart(
                section.into_record(),
            )))
            .unwrap();
        for record in &records {
            writer.push(record).unwrap();
        }
        writer.finish().unwrap();
        let mut rest = Vec::new();
        writer.drain_output(&mut rest);
        assert!(!header.is_empty() && !rest.is_empty());

        let fifo = dir.path().join("backup");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &fifo,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_raw_mode(0o600),
            0,
        )
        .unwrap();
        let writing = fifo.clone();
        thread::spawn(move || {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(writing)
                .unwrap();
            file.write_all(&header).unwrap();
            thread::sleep(3 * SHORT);
            file.write_all(&rest).unwrap();
        });

        let restored = crate::backup_cli::restore(
            &admin_socket,
            &backup_socket,
            &crate::backup_cli::Input::File(fifo),
        );
        assert!(restored.is_ok(), "{restored:?}");
    }

    #[test]
    fn the_backup_server_fails_a_store_the_ingest_worker_does_not_answer_at_30_s() {
        let data = TempDir::new().unwrap();
        let mut registry = taipe_sqlite::SqliteRegistry::open(data.path()).unwrap();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        registry
            .begin(Operation::Restore { id: OPERATION })
            .unwrap();
        registry.end_replay().unwrap();
        let path = data.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        let (arrived, called) = mpsc::channel();
        let (wake, woken) = mpsc::channel::<()>();
        thread::spawn(move || {
            let hello = hello();
            let mut buffer = vec![0; 64 << 10];
            let mut taken = 0;
            while taken <= hello.len() {
                taken += theirs.read(&mut buffer).unwrap();
            }
            arrived.send(()).unwrap();
            woken.recv().unwrap();
            theirs.write_all(&hello[..hello.len() / 2]).unwrap();
            while let Ok(1..) = theirs.read(&mut buffer) {}
        });
        let clock = std::sync::Arc::new(Ahead::default());
        let (_stopper, stop) = UnixStream::pair().unwrap();
        let at = data.path().to_owned();
        let serving = clock.clone();
        thread::spawn(move || {
            let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let batching = Batching::default();
            backup(
                &at,
                &listener,
                worker,
                1 << 20,
                batching,
                stop,
                &*serving,
                &(Arc::new(()) as Arc<dyn ProcessHeartbeat + Send + Sync>),
                Duration::MAX,
            )
        });
        let mut client = UnixStream::connect(&path).unwrap();
        let mut sent = BackupClient::new(1 << 20);
        let (records, section) = section();
        sent.send(OPERATION, BackupRequest::StoreSection { section })
            .unwrap();
        for record in &records {
            sent.send_record(record).unwrap();
        }
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        called.recv_timeout(WITHIN).unwrap();

        clock.advance(TIMEOUT.checked_sub(2 * SHORT).unwrap());
        wake.send(()).unwrap();
        client.set_read_timeout(Some(SHORT)).unwrap();
        let early = client.read(&mut [0; 1]).unwrap_err();
        assert_eq!(early.kind(), io::ErrorKind::WouldBlock, "{early}");

        client.set_read_timeout(Some(WITHIN)).unwrap();
        let mut chunk = [0; 4096];
        let answer = loop {
            if let Some(Event::Answer { answer, .. }) = sent.next_event().unwrap() {
                break answer;
            }
            let read = client.read(&mut chunk).unwrap();
            assert_ne!(read, 0);
            sent.push(&chunk[..read]);
        };
        assert_eq!(answer, Err(Failure::Unavailable));
    }

    #[test]
    fn a_store_whose_ingest_worker_goes_away_fails_as_unavailable_and_serving_waits_for_the_stop() {
        let registry = restoring();
        let mut served = served(&registry, LONG, |theirs| {
            greeting_worker(theirs, true, None);
        });
        let (records, section) = section();
        served.send(BackupRequest::StoreSection { section }, &records);
        assert_eq!(served.answer(), Err(Failure::Unavailable));
        assert_eq!(served.next(), Event::End(Reason::Shutdown));
        assert!(served.ended.try_recv().is_err(), "serving waits");
        assert!(served.stop().is_ok());
    }

    #[test]
    fn an_idle_connection_is_ended() {
        let registry = restoring();
        let mut served = served(&registry, SHORT, silent_worker);
        assert_eq!(served.next(), Event::End(Reason::Idle));
        assert!(served.stop().is_ok());
    }

    #[test]
    fn a_channel_that_fails_other_than_by_closing_ends_serving_with_its_error() {
        let registry = restoring();
        let served = served(&registry, LONG, garbling_worker);
        assert!(served.ended.recv_timeout(WITHIN).unwrap().is_err());
    }

    #[test]
    fn a_stop_while_a_store_waits_on_the_worker_relays_its_answer_then_ends() {
        let registry = restoring();
        let (arrived, arrivals) = mpsc::channel();
        let (go, gate) = mpsc::channel();
        let mut served = served(&registry, LONG, |theirs| {
            gated_worker(registry.reader(), theirs, Some((arrived, gate)));
        });
        let (records, section) = section();
        served.send(BackupRequest::StoreSection { section }, &records);
        arrivals.recv_timeout(WITHIN).unwrap();
        served.stopper.write_all(&[0]).unwrap();
        go.send(()).unwrap();
        assert_eq!(served.answer(), Ok(BackupAnswer::Stored));
        assert_eq!(served.next(), Event::End(Reason::Shutdown));
        assert!(served.ended.recv_timeout(WITHIN).unwrap().is_ok());
    }

    #[test]
    fn a_connection_arriving_with_the_stop_is_not_served() {
        let registry = restoring();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let client = UnixStream::connect(&path).unwrap();
        stopper.write_all(&[0]).unwrap();
        let mut reader = registry.reader();
        let mut readers = MemoryReaders::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::TURN_BYTES,
        };
        let role = Backup::new(&mut readers, &mut reader);
        let began = SystemClock.now();
        let served = Serving::new(role, worker, limits, &SystemClock, unbeaten())
            .run(&listener, stop.as_fd());
        assert!(served.is_ok());
        assert!(
            (SystemClock.now() - began) < WITHIN,
            "{:?}",
            (SystemClock.now() - began)
        );
        drop(listener);
        let mut client = client;
        client.set_read_timeout(Some(WITHIN)).unwrap();
        let mut sent = [0; 64];
        match client.read(&mut sent) {
            Ok(read) => assert_eq!(read, 0, "the connection was served"),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
        }
    }

    #[test]
    fn a_stop_while_the_admin_cli_reads_nothing_hangs_up_the_channel_and_ends_by_the_hang_up() {
        let (registry, readers) = backing_up(200, 20_000);
        let (ended, channel_ended) = mpsc::channel();
        let mut served = served_with(&registry, readers, LONG, |theirs| {
            watched_worker(theirs, ended);
        });
        served.send(read(200), &[]);
        let mut first = [0; 1];
        served.client.read_exact(&mut first).unwrap();
        let stopped = SystemClock.now();
        served.stopper.write_all(&[0]).unwrap();
        channel_ended.recv_timeout(WITHIN).unwrap();
        assert!(
            (SystemClock.now() - stopped) < Serving::HANG_UP,
            "{:?}",
            (SystemClock.now() - stopped)
        );
        assert!(
            served
                .ended
                .recv_timeout(Serving::HANG_UP + WITHIN)
                .unwrap()
                .is_ok()
        );
        assert!(
            (SystemClock.now() - stopped) < Serving::HANG_UP + Duration::from_secs(1),
            "{:?}",
            (SystemClock.now() - stopped)
        );
    }

    #[test]
    fn a_fast_admin_cli_gets_a_whole_read_past_a_turns_bytes() {
        let (registry, readers) = backing_up(300, 5000);
        let mut served = served_with(&registry, readers, LONG, silent_worker);
        served.send(read(300), &[]);
        let mut records = 0;
        loop {
            match served.next() {
                Event::Record { .. } => records += 1,
                Event::Answer { answer, .. } => {
                    assert_eq!(
                        answer,
                        Ok(BackupAnswer::Read {
                            stopped: taipe_core::log::Lsn(300)
                        })
                    );
                    break;
                }
                Event::End(reason) => panic!("{reason:?}"),
            }
        }
        assert_eq!(records, 300);
        const { assert!(300 * 5000 > Serving::TURN_BYTES) };
    }

    #[test]
    fn an_admin_cli_that_goes_away_mid_read_frees_the_socket_for_the_next() {
        let (registry, readers) = backing_up(200, 20_000);
        let mut served = served_with(&registry, readers, LONG, silent_worker);
        served.send(read(200), &[]);
        let mut first = [0; 1];
        served.client.read_exact(&mut first).unwrap();
        let path = served.dir.path().join("backup.sock");
        drop(std::mem::replace(
            &mut served.client,
            UnixStream::connect(&path).unwrap(),
        ));
        served.client.set_read_timeout(Some(WITHIN)).unwrap();
        served.sent = BackupClient::new(1 << 20);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert!(matches!(served.answer(), Ok(BackupAnswer::End(_))));
    }

    #[test]
    fn an_admin_cli_that_closes_with_its_answer_unread_frees_the_socket_for_the_next() {
        let (registry, readers) = backing_up(1, 100);
        let mut served = served_with(&registry, readers, LONG, silent_worker);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        let wait = Timespec::try_from(WITHIN).unwrap();
        let mut readable = [PollFd::new(&served.client, PollFlags::IN)];
        assert_eq!(
            poll(&mut readable, Some(&wait)).unwrap(),
            1,
            "the answer arrived"
        );
        let path = served.dir.path().join("backup.sock");
        drop(std::mem::replace(
            &mut served.client,
            UnixStream::connect(&path).unwrap(),
        ));
        served.client.set_read_timeout(Some(WITHIN)).unwrap();
        served.sent = BackupClient::new(1 << 20);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert!(matches!(served.answer(), Ok(BackupAnswer::End(_))));
    }

    #[test]
    fn a_second_connection_is_served_only_once_the_first_ends() {
        let (registry, readers) = backing_up(1, 100);
        let mut served = served_with(&registry, readers, LONG, silent_worker);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert!(matches!(served.answer(), Ok(BackupAnswer::End(_))));
        let path = served.dir.path().join("backup.sock");
        let mut second = UnixStream::connect(&path).unwrap();
        let mut sent = BackupClient::new(1 << 20);
        sent.send(OPERATION, BackupRequest::ReadEnd { topic: TOPIC })
            .unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        second.write_all(&out).unwrap();
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert!(
            matches!(served.answer(), Ok(BackupAnswer::End(_))),
            "the first is served on"
        );
        second.set_read_timeout(Some(SHORT)).unwrap();
        let waiting = second.read(&mut [0; 64]).unwrap_err();
        assert_eq!(
            waiting.kind(),
            io::ErrorKind::WouldBlock,
            "the second waits"
        );
        second.set_read_timeout(Some(WITHIN)).unwrap();
        drop(std::mem::replace(&mut served.client, second));
        served.sent = sent;
        assert!(matches!(served.answer(), Ok(BackupAnswer::End(_))));
    }

    /// The system's clock, counting how often it is read.
    #[derive(Default)]
    struct Counted(std::sync::atomic::AtomicUsize);

    impl Clock for Counted {
        fn wall(&self) -> jiff::Timestamp {
            taipe_core::clock::Clock::wall(&taipe_core::clock::SystemClock)
        }

        fn now(&self) -> Instant {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            SystemClock.now()
        }
    }

    impl Counted {
        fn reads(&self) -> usize {
            self.0.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[test]
    fn an_admin_cli_that_goes_away_while_a_finish_waits_leaves_the_driver_blocked() {
        let registry = restoring();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        let (arrived, arrivals) = mpsc::channel();
        greeting_worker(theirs, false, Some(arrived));
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let clock = std::sync::Arc::new(Counted::default());
        let counted = std::sync::Arc::clone(&clock);
        let mut reader = registry.reader();
        let (done, ended) = mpsc::channel();
        thread::spawn(move || {
            let mut readers = MemoryReaders::default();
            let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let limits = Limits {
                max_record: 1 << 20,
                batching: Batching::default(),
                timeout: Duration::from_secs(1),
                turn_bytes: Serving::TURN_BYTES,
            };
            let role = Backup::new(&mut readers, &mut reader);
            let served = Serving::new(role, worker, limits, &*counted, unbeaten())
                .run(&listener, stop.as_fd());
            let _ = done.send(served);
        });
        let mut client = UnixStream::connect(&path).unwrap();
        let mut sent = BackupClient::new(1 << 20);
        sent.send(OPERATION, BackupRequest::FinishRestore).unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        arrivals.recv_timeout(WITHIN).unwrap();
        drop(client);
        let before = clock.reads();
        thread::sleep(Duration::from_millis(200));
        let turns = clock.reads() - before;
        assert!(turns < 50, "{turns} reads of the clock in 200 ms");
        stopper.write_all(&[0]).unwrap();
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
    }

    #[test]
    fn a_channel_error_before_a_stop_ends_serving_with_it_and_a_close_does_not() {
        for (gone, failed) in [
            (taipe_ipc::Error::Truncated, true),
            (taipe_ipc::Error::Closed, false),
        ] {
            let registry = restoring();
            let (ours, _theirs) = UnixStream::pair().unwrap();
            let (_stopper, stop) = UnixStream::pair().unwrap();
            let mut reader = registry.reader();
            let mut readers = MemoryReaders::default();
            let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let limits = Limits {
                max_record: 1 << 20,
                batching: Batching::default(),
                timeout: LONG,
                turn_bytes: Serving::TURN_BYTES,
            };
            let role = Backup::new(&mut readers, &mut reader);
            let mut serving = Serving::new(role, worker, limits, &SystemClock, unbeaten());
            serving.lose_channel(gone, SystemClock.now());
            serving.stopped = true;
            assert_eq!(serving.end(stop.as_fd()).is_err(), failed);
        }
    }

    #[test]
    fn an_admin_cli_that_reads_a_little_within_every_timeout_is_served() {
        let (registry, readers) = backing_up(100, 5000);
        let mut served = served_with(&registry, readers, SHORT, silent_worker);
        served.send(read(100), &[]);
        let mut chunk = vec![0; 64 << 10];
        let began = SystemClock.now();
        loop {
            assert!((SystemClock.now() - began) < 4 * WITHIN, "served in time");
            thread::sleep(SHORT * 5 / 6);
            let read = served.client.read(&mut chunk).unwrap();
            assert_ne!(read, 0, "the backup server ended the connection");
            served.sent.push(&chunk[..read]);
            let events: Vec<Event> =
                std::iter::from_fn(|| served.sent.next_event().unwrap()).collect();
            match events
                .iter()
                .find(|event| !matches!(event, Event::Record { .. }))
            {
                Some(Event::Answer { answer, .. }) => {
                    assert!(
                        matches!(answer, Ok(BackupAnswer::Read { .. })),
                        "{answer:?}"
                    );
                    break;
                }
                Some(Event::End(reason)) => panic!("ended with {reason:?}"),
                _ => {}
            }
        }
    }

    /// The system's clock, moved ahead by what the test adds.
    #[derive(Default)]
    struct Ahead(std::sync::atomic::AtomicU64);

    impl Ahead {
        fn advance(&self, by: Duration) {
            let by = u64::try_from(by.as_nanos()).unwrap();
            self.0.fetch_add(by, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl Clock for Ahead {
        fn wall(&self) -> jiff::Timestamp {
            taipe_core::clock::Clock::wall(&taipe_core::clock::SystemClock)
        }

        fn now(&self) -> Instant {
            SystemClock.now()
                + Duration::from_nanos(self.0.load(std::sync::atomic::Ordering::Relaxed))
        }
    }

    /// Accepts the admin CLI's connection on `serving` and hands it `request`.
    fn connected(
        serving: &mut Serving<'_, '_>,
        listener: &UnixListener,
        path: &Path,
        request: BackupRequest,
        now: Instant,
    ) -> (UnixStream, BackupClient) {
        let mut client = UnixStream::connect(path).unwrap();
        serving.accept(listener, now).unwrap();
        let mut sent = BackupClient::new(1 << 20);
        sent.send(OPERATION, request).unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        serving.read_cli();
        client.set_nonblocking(true).unwrap();
        (client, sent)
    }

    /// Reads what `client` has received into `sent`, and returns how many
    /// bytes.
    fn drain(client: &mut UnixStream, sent: &mut BackupClient) -> usize {
        let mut chunk = vec![0; 64 << 10];
        let mut taken = 0;
        loop {
            match client.read(&mut chunk) {
                Ok(0) => return taken,
                Ok(read) => {
                    taken += read;
                    sent.push(&chunk[..read]);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return taken,
                Err(error) => panic!("{error}"),
            }
        }
    }

    #[test]
    fn a_stop_cuts_a_read_whose_every_turn_spends_its_bytes() {
        let (registry, mut readers) = backing_up(200, 20_000);
        let mut reader = registry.reader();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let clock = Ahead::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::WRITE_MAX,
        };
        let role = Backup::new(&mut readers, &mut reader);
        let mut serving = Serving::new(role, worker, limits, &clock, unbeaten());
        let now = clock.now();
        let (mut client, mut sent) = connected(&mut serving, &listener, &path, read(200), now);
        assert!(serving.step(now).unwrap(), "the turn's bytes are spent");
        let until = now + Serving::HANG_UP;
        serving.stopped = true;
        serving.until = Some(until);
        let held = serving.connection.as_mut().unwrap();
        held.connection.stop(&mut serving.in_flight, until);
        clock.advance(
            Serving::HANG_UP
                .checked_sub(Duration::from_millis(500))
                .unwrap(),
        );
        while serving.connection.is_some() {
            drain(&mut client, &mut sent);
            assert!(serving.step(clock.now()).unwrap() || serving.connection.is_none());
        }
        drain(&mut client, &mut sent);
        let events: Vec<Event> = std::iter::from_fn(|| sent.next_event().unwrap()).collect();
        let records = events
            .iter()
            .filter(|event| matches!(event, Event::Record { .. }))
            .count();
        assert!(records < 200, "{records} records: the read was not cut");
        assert!(
            matches!(
                &events[records..],
                [
                    Event::Answer {
                        answer: Err(Failure::Unavailable),
                        ..
                    },
                    Event::End(Reason::Shutdown)
                ]
            ),
            "{:?}",
            &events[records..]
        );
    }

    #[test]
    fn a_read_when_the_ingest_worker_goes_goes_on_and_is_cut_as_at_a_stop() {
        let (registry, mut readers) = backing_up(200, 20_000);
        let mut reader = registry.reader();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let clock = Ahead::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::WRITE_MAX,
        };
        let role = Backup::new(&mut readers, &mut reader);
        let mut serving = Serving::new(role, worker, limits, &clock, unbeaten());
        let now = clock.now();
        let (mut client, mut sent) = connected(&mut serving, &listener, &path, read(200), now);
        assert!(serving.step(now).unwrap(), "the turn's bytes are spent");
        serving.lose_channel(taipe_ipc::Error::Closed, now);
        drain(&mut client, &mut sent);
        assert!(serving.step(clock.now()).unwrap(), "the read goes on");
        clock.advance(
            Serving::HANG_UP
                .checked_sub(Duration::from_millis(500))
                .unwrap(),
        );
        while serving.connection.is_some() {
            drain(&mut client, &mut sent);
            assert!(serving.step(clock.now()).unwrap() || serving.connection.is_none());
        }
        drain(&mut client, &mut sent);
        let events: Vec<Event> = std::iter::from_fn(|| sent.next_event().unwrap()).collect();
        let records = events
            .iter()
            .filter(|event| matches!(event, Event::Record { .. }))
            .count();
        assert!(records < 200, "{records} records: the read was not cut");
        assert!(
            matches!(
                &events[records..],
                [
                    Event::Answer {
                        answer: Err(Failure::Unavailable),
                        ..
                    },
                    Event::End(Reason::Shutdown)
                ]
            ),
            "{:?}",
            &events[records..]
        );
    }

    #[test]
    fn a_turn_writes_until_its_bytes_are_spent_and_one_write_more_at_most() {
        let (registry, mut readers) = backing_up(200, 20_000);
        let mut reader = registry.reader();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let turn_bytes = 2 * Serving::WRITE_MAX + 100;
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes,
        };
        let role = Backup::new(&mut readers, &mut reader);
        let mut serving = Serving::new(role, worker, limits, &SystemClock, unbeaten());
        let now = SystemClock.now();
        let (mut client, mut sent) = connected(&mut serving, &listener, &path, read(200), now);
        assert!(
            serving.step(now).unwrap(),
            "the turn's bytes are spent with output left"
        );
        let taken = drain(&mut client, &mut sent);
        assert!(
            (turn_bytes..=turn_bytes + Serving::WRITE_MAX).contains(&taken),
            "{taken} bytes in a turn of {turn_bytes}"
        );
        let held = serving.connection.as_mut().unwrap();
        let mut left = 50_000;
        let written = Serving::write(held, &mut left, &SystemClock).unwrap();
        assert!(matches!(written, Written::Capped));
        let taken = drain(&mut client, &mut sent);
        assert!(
            (50_000..=50_000 + Serving::WRITE_MAX).contains(&taken),
            "{taken} bytes for 50000"
        );
    }

    #[test]
    fn the_backup_server_beats_while_it_waits_and_serves_once_it_read_the_registry() {
        use crate::testing::{Relay, Still, Told, take};
        let dir = TempDir::new().unwrap();
        let listener = UnixListener::bind(dir.path().join("backup.sock")).unwrap();
        let registry = MemoryRegistry::new();
        let mut reader = registry.reader();
        let mut unready = taipe_core::registry::conformance::Unready {
            registry: &mut reader,
            failing: 2,
        };
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let mut readers = MemoryReaders::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::TURN_BYTES,
        };
        let told = thread::scope(|scope| {
            let watching = scope.spawn(move || {
                let told = take(&telling, 7);
                stopper.write_all(&[0]).unwrap();
                told
            });
            let role = Backup::new(&mut readers, &mut unready);
            Serving::new(
                role,
                worker,
                limits,
                &Still,
                Beating::new(&heartbeat, Duration::ZERO),
            )
            .run(&listener, stop.as_fd())
            .unwrap();
            watching.join().unwrap()
        });
        assert_eq!(
            told,
            [
                Told::Beat,
                Told::Beat,
                Told::Beat,
                Told::Beat,
                Told::Beat,
                Told::Beat,
                Told::Serving
            ],
            "a tick's beat and a turn's at each of three turns, and serving once the third read"
        );
    }

    #[test]
    fn the_backup_server_beats_at_every_turn_of_its_loop() {
        use crate::testing::{Relay, Still, Told};
        let dir = TempDir::new().unwrap();
        let listener = UnixListener::bind(dir.path().join("backup.sock")).unwrap();
        let registry = MemoryRegistry::new();
        let mut reader = registry.reader();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let mut readers = MemoryReaders::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::TURN_BYTES,
        };
        stopper.write_all(&[0]).unwrap();
        let role = Backup::new(&mut readers, &mut reader);
        Serving::new(
            role,
            worker,
            limits,
            &Still,
            Beating::new(&heartbeat, Duration::MAX),
        )
        .run(&listener, stop.as_fd())
        .unwrap();
        let beats = telling
            .try_iter()
            .filter(|&told| told == Told::Beat)
            .count();
        assert!(beats >= 2, "{beats} beats");
    }

    #[test]
    fn the_backup_server_beats_at_every_turn_of_its_wait_for_the_stop_once_the_worker_went() {
        use crate::testing::{Relay, Still, Told, take};
        let dir = TempDir::new().unwrap();
        let listener = UnixListener::bind(dir.path().join("backup.sock")).unwrap();
        let registry = MemoryRegistry::new();
        let mut reader = registry.reader();
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(&hello()).unwrap();
        theirs.shutdown(std::net::Shutdown::Write).unwrap();
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let mut readers = MemoryReaders::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::TURN_BYTES,
        };
        let told = thread::scope(|scope| {
            let watching = scope.spawn(move || {
                let mut told = Vec::new();
                while told.iter().filter(|&&told| told == Told::Beat).count() < 5 {
                    told.extend(take(&telling, 1));
                }
                stopper.write_all(&[0]).unwrap();
                (told, telling)
            });
            let role = Backup::new(&mut readers, &mut reader);
            Serving::new(
                role,
                worker,
                limits,
                &Still,
                Beating::new(&heartbeat, Duration::MAX),
            )
            .run(&listener, stop.as_fd())
            .unwrap();
            let (mut told, telling) = watching.join().unwrap();
            told.extend(telling.try_iter());
            told
        });
        drop(theirs);
        assert_eq!(
            told,
            [
                Told::Beat,
                Told::Beat,
                Told::Serving,
                Told::Beat,
                Told::Beat,
                Told::Beat
            ],
            "the first tick's beat, one at each of three turns with serving after the first, \
             and one at the turn of the wait for the stop"
        );
    }

    #[test]
    fn the_backup_server_beats_after_each_wake_of_its_wait_for_the_stop() {
        use crate::testing::{Relay, Still, Told, take};
        const BEATS: usize = 20;
        let dir = TempDir::new().unwrap();
        let listener = UnixListener::bind(dir.path().join("backup.sock")).unwrap();
        let registry = MemoryRegistry::new();
        let mut reader = registry.reader();
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        theirs.write_all(&hello()).unwrap();
        theirs.shutdown(std::net::Shutdown::Write).unwrap();
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let mut readers = MemoryReaders::default();
        let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
        let limits = Limits {
            max_record: 1 << 20,
            batching: Batching::default(),
            timeout: LONG,
            turn_bytes: Serving::TURN_BYTES,
        };
        let told = thread::scope(|scope| {
            let watching = scope.spawn(move || {
                let mut told = Vec::new();
                while told.iter().filter(|&&told| told == Told::Beat).count() < BEATS {
                    told.extend(take(&telling, 1));
                }
                stopper.write_all(&[0]).unwrap();
                told
            });
            let role = Backup::new(&mut readers, &mut reader);
            Serving::new(
                role,
                worker,
                limits,
                &Still,
                Beating::new(&heartbeat, Duration::from_nanos(1)),
            )
            .run(&listener, stop.as_fd())
            .unwrap();
            watching.join().unwrap()
        });
        drop(theirs);
        assert_eq!(
            told.iter().filter(|&&told| told == Told::Serving).count(),
            1,
            "{told:?}"
        );
    }

    /// What [`Looks`] saw, in order.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Seen {
        Look,
        Beat,
    }

    /// A clock that stands still and a heartbeat, which note each time they
    /// are read or beaten, in order.
    #[derive(Default)]
    struct Looks(std::sync::Mutex<Vec<Seen>>);

    impl Looks {
        fn see(&self, seen: Seen) {
            self.0.lock().unwrap().push(seen);
        }

        /// Returns the most beats it saw with no look between them.
        fn longest_run_of_beats(&self) -> usize {
            self.0
                .lock()
                .unwrap()
                .split(|&seen| seen == Seen::Look)
                .map(<[Seen]>::len)
                .max()
                .unwrap_or(0)
        }
    }

    impl Clock for Looks {
        fn now(&self) -> Instant {
            self.see(Seen::Look);
            Instant::from_nanos(1 << 40)
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    impl taipe_core::Beat for Looks {
        fn beat(&self) {
            self.see(Seen::Beat);
        }
    }

    impl ProcessHeartbeat for Looks {
        fn serving(&self) {}
    }

    #[test]
    fn the_backup_servers_log_readers_beat_from_within_a_read() {
        const ENTRIES: u64 = 2000;
        let data = TempDir::new().unwrap();
        let mut registry = taipe_sqlite::SqliteRegistry::open(data.path()).unwrap();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        registry.begin(Operation::Backup { id: OPERATION }).unwrap();
        let mut logs = taipe_sqlite::SqliteLogs::new(data.path());
        let lines: Vec<String> = (0..ENTRIES).map(|n| format!("{n}\n")).collect();
        push(logs.create(TOPIC).unwrap(), &stream(1, "a"), "h", &lines);
        drop(logs);
        drop(registry);
        let path = data.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        silent_worker(theirs);
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let looks = Arc::new(Looks::default());
        let at = data.path().to_owned();
        let serving = Arc::clone(&looks);
        let served = thread::spawn(move || {
            let worker = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            backup(
                &at,
                &listener,
                worker,
                1 << 20,
                Batching::default(),
                stop,
                &*serving,
                &(serving.clone() as Arc<dyn ProcessHeartbeat + Send + Sync>),
                Duration::MAX,
            )
        });
        let mut client = UnixStream::connect(&path).unwrap();
        client.set_read_timeout(Some(WITHIN)).unwrap();
        let mut sent = BackupClient::new(1 << 20);
        sent.send(OPERATION, read(ENTRIES)).unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        let mut chunk = [0; 4096];
        let answer = loop {
            match sent.next_event().unwrap() {
                Some(Event::Answer { answer, .. }) => break answer,
                Some(_) => continue,
                None => {}
            }
            let read = client.read(&mut chunk).unwrap();
            assert_ne!(read, 0);
            sent.push(&chunk[..read]);
        };
        assert_eq!(
            answer,
            Ok(BackupAnswer::Read {
                stopped: taipe_core::log::Lsn(ENTRIES)
            })
        );
        stopper.write_all(&[0]).unwrap();
        served.join().unwrap().unwrap();
        let run = looks.longest_run_of_beats();
        assert!(run >= 10, "{run} beats in a row");
    }
}
