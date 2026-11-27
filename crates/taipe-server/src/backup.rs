//! The backup server as it runs: one connection at a time on the backup
//! socket, each read answered from the logs and the control database, and
//! each store and finish made of calls to the ingest worker on its channel.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::log::Trained;
use taipe_ipc::{Clock, Pending, PollClient};
use taipe_roles::backup::{
    Answer, Backup, Batching, Channel, Connection, InFlight, Next, Read as ReadSection,
};
use taipe_roles::ingest::TrainError;
use taipe_roles::ingest::backup::{Backup as Protocol, BackupError, Request, Stored};
use taipe_sqlite::{SqliteReaders, SqliteRegistryReader};
use tracing::{debug, info, info_span};

use crate::admin::TIMEOUT;

/// Bytes read from a connection at once.
const READ_CHUNK: usize = 64 << 10;
/// Bytes of a read's records the server gathers before it writes them.
const SEND_CHUNK: usize = 64 << 10;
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
pub fn backup(
    data: &Path,
    listener: &UnixListener,
    worker: PollClient<Protocol>,
    line_ceiling: u64,
    batching: Batching,
    stop: impl AsFd,
    clock: &dyn Clock,
) -> io::Result<()> {
    let _span = info_span!("backup").entered();
    let mut readers = SqliteReaders::one_log_at_a_time(data);
    let mut registry = SqliteRegistryReader::new(data);
    let limits = Limits {
        max_record: max_record(line_ceiling),
        batching,
        timeout: TIMEOUT,
    };
    Serving::new(
        Backup::new(&mut readers, &mut registry),
        worker,
        limits,
        clock,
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
}

/// How long the backup server waits for the ingest worker's channel to end
/// as it hangs up: less than the starter's stop margin, so that it ends on
/// its own rather than be killed.
const HANG_UP: Duration = Duration::from_secs(5);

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
        let wait =
            Timespec::try_from(left).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        match poll(&mut [PollFd::new(worker, interest)], Some(&wait)) {
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(io::Error::from(error).into()),
        }
        worker.receive()?;
    }
    Ok(())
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
    in_flight: InFlight,
    role: Backup<'r>,
    connection: Option<Held>,
    limits: Limits,
    /// When a stop that arrived must have ended the connection.
    until: Option<Instant>,
    clock: &'c dyn Clock,
}

/// The connection served, with what it waits for.
struct Held {
    stream: UnixStream,
    connection: Connection,
    cli: bool,
    deadline: Option<Instant>,
}

impl<'r, 'c> Serving<'r, 'c> {
    fn new(
        role: Backup<'r>,
        worker: PollClient<Protocol>,
        limits: Limits,
        clock: &'c dyn Clock,
    ) -> Self {
        Self {
            channel: PollChannel {
                client: worker,
                waiting: VecDeque::new(),
            },
            in_flight: InFlight::new(limits.batching),
            role,
            connection: None,
            limits,
            until: None,
            clock,
        }
    }

    /// Serves `listener` as [`backup`] does until `stop` turns readable,
    /// then hangs up the channel.
    fn run(mut self, listener: &UnixListener, stop: BorrowedFd<'_>) -> io::Result<()> {
        let served = self.serve(listener, stop);
        let until = self.until.unwrap_or_else(|| self.clock.now() + HANG_UP);
        if let Err(error) = hang_up(&mut self.channel.client, until, self.clock) {
            debug!(%error, "the ingest worker's channel failed as it closed");
        }
        served
    }

    fn serve(&mut self, listener: &UnixListener, stop: BorrowedFd<'_>) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        loop {
            let interest = match self.channel.client.flush() {
                Ok(Some(interest)) => interest,
                Ok(None) => return self.worker_gone(taipe_ipc::Error::Closed, stop),
                Err(error) => return self.worker_gone(error, stop),
            };
            let stopping = self.until.is_some();
            let (cli, deadline) = self
                .connection
                .as_ref()
                .map_or((false, None), |held| (held.cli, held.deadline));
            let deadline = [deadline, self.until].into_iter().flatten().min();
            let listen = self.connection.is_none() && !stopping;
            let mut fds = vec![
                PollFd::new(&self.channel.client, interest),
                PollFd::new(
                    &stop,
                    if stopping {
                        PollFlags::empty()
                    } else {
                        PollFlags::IN
                    },
                ),
                PollFd::new(
                    listener,
                    if listen {
                        PollFlags::IN
                    } else {
                        PollFlags::empty()
                    },
                ),
            ];
            if let Some(held) = self.connection.as_ref().filter(|_| cli) {
                fds.push(PollFd::new(&held.stream, PollFlags::IN));
            }
            let timeout = deadline
                .map(|deadline| {
                    let left = deadline.saturating_duration_since(self.clock.now());
                    Timespec::try_from(left)
                        .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
                })
                .transpose()?;
            let polled = match poll(&mut fds, timeout.as_ref()) {
                Ok(_) => true,
                Err(rustix::io::Errno::INTR) => false,
                Err(error) => return Err(error.into()),
            };
            let stopped = polled && !stopping && !fds[1].revents().is_empty();
            let arrived = polled && !stopped && !fds[2].revents().is_empty();
            let readable = fds
                .get(3)
                .filter(|_| polled)
                .map(|fd| !fd.revents().is_empty());
            drop(fds);
            if let Err(error) = self.channel.client.receive() {
                return self.worker_gone(error, stop);
            }
            let now = self.clock.now();
            let answers = self.in_flight.take(&mut self.channel, now);
            if let Some(held) = &mut self.connection {
                for (id, answer) in answers {
                    held.connection.answered(id, answer, &mut self.in_flight);
                }
            }
            if let Err(error) = self.in_flight.send(&mut self.channel) {
                return self.worker_gone(error, stop);
            }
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
                let until = now + HANG_UP;
                self.until = Some(until);
                if let Some(held) = &mut self.connection {
                    held.connection.stop(&mut self.in_flight, until);
                }
                self.in_flight.hang_up();
                self.channel.client.hang_up();
            }
            if arrived {
                self.accept(listener, now)?;
            }
            if let Err(error) = self
                .step(now)
                .and_then(|()| self.in_flight.send(&mut self.channel))
            {
                return self.worker_gone(error, stop);
            }
            if self.until.is_some() && self.connection.is_none() {
                return Ok(());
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
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(self.limits.timeout))?;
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
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => {
                debug!(%error, "backup connection failed");
                held.connection.abort(&mut self.in_flight);
                self.connection = None;
            }
        }
    }

    /// Serves the connection held as far as it goes at `now`, and writes
    /// what it has to send.
    fn step(&mut self, now: Instant) -> Result<(), taipe_ipc::Error> {
        let Some(held) = &mut self.connection else {
            return Ok(());
        };
        let ended = loop {
            match held.connection.step(
                &mut self.role,
                &mut self.in_flight,
                &mut self.channel,
                now,
            )? {
                Next::Read(read) => {
                    if let Err(error) = Self::read_section(&mut self.role, held, read, self.clock) {
                        debug!(%error, "backup connection failed");
                        break true;
                    }
                }
                Next::Wait { cli, deadline } => {
                    held.cli = cli;
                    held.deadline = deadline;
                    break false;
                }
                Next::Ended => break true,
            }
        };
        let mut out = Vec::new();
        held.connection.drain_output(&mut out);
        let written = held.stream.write_all(&out);
        if let Err(error) = &written {
            debug!(%error, "backup connection failed");
        }
        if (ended || written.is_err())
            && let Some(mut held) = self.connection.take()
        {
            held.connection.abort(&mut self.in_flight);
        }
        Ok(())
    }

    /// Reads a topic's entries for `read`, writing the records as they
    /// come, [`SEND_CHUNK`] bytes at a time, so that a read is held once.
    fn read_section(
        role: &mut Backup<'_>,
        held: &mut Held,
        read: ReadSection,
        clock: &dyn Clock,
    ) -> io::Result<()> {
        let mut unsent = None;
        let mut out = Vec::new();
        let (connection, stream) = (&mut held.connection, &mut held.stream);
        let answer = role.read_section(
            read.operation,
            read.topic,
            read.after,
            read.upto,
            &mut |record| {
                if unsent.is_some() {
                    return;
                }
                if let Err(error) = connection.send_record(&record) {
                    unsent = Some(io::Error::other(error));
                    return;
                }
                connection.drain_output(&mut out);
                if out.len() >= SEND_CHUNK {
                    if let Err(error) = stream.write_all(&out) {
                        unsent = Some(error);
                    }
                    out.clear();
                }
            },
        );
        if let Some(error) = unsent {
            return Err(error);
        }
        stream.write_all(&out)?;
        connection.answer_read(read.reply, answer, clock.now());
        Ok(())
    }

    /// Answers the request in progress as unavailable and ends the
    /// connection, as the ingest worker's channel ended with `error`. A
    /// channel the ingest worker closed or reset leaves the backup server to
    /// wait for `stop`; any other error is returned.
    fn worker_gone(&mut self, error: taipe_ipc::Error, stop: BorrowedFd<'_>) -> io::Result<()> {
        if let Some(mut held) = self.connection.take() {
            held.connection.abort(&mut self.in_flight);
            let mut out = Vec::new();
            held.connection.drain_output(&mut out);
            if let Err(error) = held.stream.write_all(&out) {
                debug!(%error, "backup connection failed");
            }
        }
        if self.until.is_some() {
            return Ok(());
        }
        if !matches!(error, taipe_ipc::Error::Closed) {
            return Err(io::Error::other(error));
        }
        info!(peer = "ingest worker", "the peer closed its channel");
        loop {
            match poll(&mut [PollFd::new(&stop, PollFlags::IN)], None) {
                Ok(_) => return Ok(()),
                Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_backup::Convert;
    use taipe_core::index::Timestamp;
    use taipe_core::log::conformance::{push, section_of, stream};
    use taipe_core::log::section::Section;
    use taipe_core::log::{LogWrite, MemoryLog, MemoryLogs, StorageError, TopicId};
    use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
    use taipe_core::search::MemoryReaders;
    use taipe_ipc::{IncarnationId, Server, Share, SystemClock};
    use taipe_proto::backup::v1::{Record, record};
    use taipe_roles::handover::MemoryHandover;
    use taipe_roles::ingest::{BackupShare, Config, RestoreMarker, Worker};
    use taipe_wire::admin::Reason;
    use taipe_wire::backup::{BackupAnswer, BackupClient, BackupRequest, Event, Failure};
    use tempfile::TempDir;

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(60);
    const WITHIN: Duration = Duration::from_secs(5);
    const INCARNATION: IncarnationId = IncarnationId([5; 32]);
    const TOPIC: TopicId = TopicId([1; 16]);
    const RESTORE: OperationId = OperationId([9; 16]);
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
            let hung = hang_up(&mut worker, Instant::now() + deadline, &SystemClock);
            done.send((hung.map_err(|error| error.to_string()), Instant::now()))
                .unwrap();
        });
        ended.recv_timeout(WITHIN).unwrap()
    }

    #[test]
    fn a_hang_up_ends_at_its_deadline_when_the_ingest_worker_never_greets() {
        let (keep, kept) = mpsc::channel();
        let began = Instant::now();
        let (hung, at) = hung_up(move |theirs| keep.send(theirs).unwrap(), SHORT);
        assert_eq!(hung, Ok(()));
        assert!(at >= began + SHORT, "{:?}", at - began);
        drop(kept);
    }

    #[test]
    fn a_hang_up_ends_at_once_when_the_ingest_worker_is_gone() {
        let began = Instant::now();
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

    /// Returns a registry where `TOPIC` is live and a restore whose replay
    /// ended is in progress.
    fn restoring() -> MemoryRegistry {
        let mut registry = MemoryRegistry::new();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        registry.begin(Operation::Restore { id: RESTORE }).unwrap();
        registry.end_replay().unwrap();
        registry
    }

    /// Serves `theirs` as the ingest worker of restore mode does, over
    /// `registry` and logs of its own.
    fn restoring_worker(registry: &MemoryRegistry, theirs: UnixStream) {
        gated_worker(registry, theirs, None);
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
        registry: &MemoryRegistry,
        mut theirs: UnixStream,
        gate: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    ) {
        let mut reader = registry.reader();
        thread::spawn(move || {
            let mut logs = MemoryLogs::default();
            let mut handover = MemoryHandover::default();
            let config = Config {
                rules: Vec::new(),
                sync: Duration::from_secs(1),
                backup_share: BackupShare::default(),
            };
            let mut worker = Worker::new(&mut logs, &mut reader, &mut handover, config)
                .unwrap()
                .restoring();
            let mut server = Server::new(&SystemClock);
            server
                .channel::<Protocol>(&mut theirs, INCARNATION, Share::WHOLE, None, FRAME)
                .unwrap();
            let mut marker = Marker;
            let mut gated = Gated {
                restoring: worker.serving_restore(&mut marker),
                gate,
            };
            let _ = server.serve(&mut gated);
        });
    }

    /// Greets the backup server on `theirs` and then reads what it sends,
    /// answering nothing, until it hangs up, or once a call arrived if
    /// `vanishing`.
    fn greeting_worker(mut theirs: UnixStream, vanishing: bool) {
        thread::spawn(move || {
            let mut buffer = vec![0; 64 << 10];
            let mut hello = Vec::new();
            taipe_ipc::frame::write_frame(&mut hello, FRAME, |out| {
                out.extend_from_slice(&INCARNATION.0);
                out.extend_from_slice(<Protocol as taipe_ipc::Protocol>::NAME.as_bytes());
                Ok(())
            })
            .unwrap();
            theirs.write_all(&hello).unwrap();
            let mut taken = 0;
            while let Ok(read @ 1..) = theirs.read(&mut buffer) {
                taken += read;
                if vanishing && taken > hello.len() {
                    return;
                }
            }
        });
    }

    fn silent_worker(theirs: UnixStream) {
        greeting_worker(theirs, false);
    }

    /// Greets the backup server on `theirs` and then sends a frame longer
    /// than any the channel takes.
    fn garbling_worker(mut theirs: UnixStream) {
        thread::spawn(move || {
            let mut hello = Vec::new();
            taipe_ipc::frame::write_frame(&mut hello, FRAME, |out| {
                out.extend_from_slice(&INCARNATION.0);
                out.extend_from_slice(<Protocol as taipe_ipc::Protocol>::NAME.as_bytes());
                Ok(())
            })
            .unwrap();
            hello.extend_from_slice(&u32::MAX.to_le_bytes());
            theirs.write_all(&hello).unwrap();
            let mut buffer = vec![0; 64 << 10];
            while let Ok(1..) = theirs.read(&mut buffer) {}
        });
    }

    struct Served {
        _dir: TempDir,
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
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("backup.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (ours, theirs) = UnixStream::pair().unwrap();
        worker(theirs);
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (done, ended) = mpsc::channel();
        let mut reader = registry.reader();
        thread::spawn(move || {
            let mut readers = MemoryReaders::default();
            let client = PollClient::<Protocol>::new(ours, None, INCARNATION, FRAME).unwrap();
            let limits = Limits {
                max_record: 1 << 20,
                batching: Batching::default(),
                timeout,
            };
            let role = Backup::new(&mut readers, &mut reader);
            let served =
                Serving::new(role, client, limits, &SystemClock).run(&listener, stop.as_fd());
            let _ = done.send(served);
        });
        let client = UnixStream::connect(&path).unwrap();
        client.set_read_timeout(Some(WITHIN)).unwrap();
        Served {
            _dir: dir,
            client,
            stopper,
            ended,
            sent: BackupClient::new(1 << 20),
        }
    }

    impl Served {
        fn send(&mut self, request: BackupRequest, records: &[Record]) {
            self.sent.send(RESTORE, request).unwrap();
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
        let asked = Instant::now();
        served.send(BackupRequest::StoreSection { section }, &records);
        assert_eq!(served.answer(), Err(Failure::Unavailable));
        assert!(asked.elapsed() >= SHORT);
        served.send(BackupRequest::ReadEnd { topic: TOPIC }, &[]);
        assert_eq!(served.answer(), Err(Failure::NoSuchOperation));
    }

    #[test]
    fn a_store_whose_ingest_worker_goes_away_fails_as_unavailable_and_serving_waits_for_the_stop() {
        let registry = restoring();
        let mut served = served(&registry, LONG, |theirs| greeting_worker(theirs, true));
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
            gated_worker(&registry, theirs, Some((arrived, gate)));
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
        };
        let role = Backup::new(&mut readers, &mut reader);
        let began = Instant::now();
        let served = Serving::new(role, worker, limits, &SystemClock).run(&listener, stop.as_fd());
        assert!(served.is_ok());
        assert!(began.elapsed() < WITHIN, "{:?}", began.elapsed());
        drop(listener);
        let mut client = client;
        client.set_read_timeout(Some(WITHIN)).unwrap();
        let mut sent = [0; 64];
        if let Ok(read) = client.read(&mut sent) {
            assert_eq!(read, 0, "the connection was served");
        }
    }
}
