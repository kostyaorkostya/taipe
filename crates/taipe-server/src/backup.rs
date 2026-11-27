//! The backup server as it runs: one connection at a time on the backup
//! socket, each read answered from the logs and the control database, and
//! each store handed to the ingest worker.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::log::section::Section;
use taipe_core::log::{Lsn, TopicId};
use taipe_core::registry::{OperationId, RegistryRead};
use taipe_core::search::Readers;
use taipe_ipc::PollClient;
use taipe_proto::backup::v1::record;
use taipe_roles::backup::{Backup, Batching, Handing};
use taipe_roles::handover::Handover;
use taipe_roles::ingest::backup::Backup as Channel;
use taipe_sqlite::{SqliteReaders, SqliteRegistryReader};
use taipe_wire::admin::Reason;
use taipe_wire::backup::{BackupAnswer, BackupRequest, BackupServer, Failure};
use tracing::{debug, info_span, warn};

use crate::admin::{TIMEOUT, Wait, accept_each};
use crate::handover::DirectoryHandover;

/// Bytes read from a connection at once.
const READ_CHUNK: usize = 64 << 10;
/// Bytes of a read's records the server gathers before it writes them.
const SEND_CHUNK: usize = 64 << 10;
/// Bytes a record holds beside what an entry keeps: its path, harness,
/// digest and the rest, each within its cap.
const RECORD_OVERHEAD: u64 = 8 << 10;

/// Serves `listener` with the logs and the control database under `data`,
/// whose entries keep at most `line_ceiling` bytes, until `stop` turns
/// readable. Hands what a store holds to the ingest worker as `batching`
/// says, after emptying what an earlier run left. Sends its channel hello
/// on `worker` and holds it while it serves, as the ingest worker's serving
/// ends when it closes; then hangs it up.
///
/// # Errors
///
/// Returns the error of sending the channel hello, of waiting on `listener`
/// or `stop`, or of accepting a connection other than one that passes.
pub fn backup(
    data: &Path,
    listener: &UnixListener,
    mut worker: PollClient<Channel>,
    line_ceiling: u64,
    batching: Batching,
    stop: impl AsFd,
) -> io::Result<()> {
    let _span = info_span!("backup").entered();
    worker.flush().map_err(io::Error::other)?;
    let mut readers = SqliteReaders::one_log_at_a_time(data);
    let mut registry = SqliteRegistryReader::new(data);
    let mut handover = DirectoryHandover::new(data);
    if let Err(error) = handover.clear() {
        warn!(%error, "cannot empty what waits for the ingest worker");
    }
    let serving = Serving {
        max_record: max_record(line_ceiling),
        stop: stop.as_fd(),
        timeout: TIMEOUT,
        batching,
    };
    let served = accept_each(listener, &stop, |stream| {
        if let Err(error) = serving.serve(stream, &mut readers, &mut registry, &mut handover) {
            debug!(%error, "backup connection failed");
        }
    });
    if let Err(error) = hang_up(&mut worker, Instant::now() + HANG_UP) {
        debug!(%error, "the ingest worker's channel failed as it closed");
    }
    served
}

/// How long the backup server waits for the ingest worker's channel to end
/// as it hangs up: less than the starter's stop margin, so that it ends on
/// its own rather than be killed.
const HANG_UP: Duration = Duration::from_secs(5);

/// Hangs up `worker` and reads what the ingest worker sent on it, its
/// channel hello included, until the channel has ended or `deadline`
/// passes. A Unix socket closed with bytes unread resets its peer, which
/// the ingest worker would report as its channel failing.
fn hang_up(worker: &mut PollClient<Channel>, deadline: Instant) -> Result<(), taipe_ipc::Error> {
    worker.hang_up();
    while let Some(interest) = worker.flush()? {
        let left = deadline.saturating_duration_since(Instant::now());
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

/// What serving one connection takes besides it and the stores.
struct Serving<'a> {
    max_record: u64,
    stop: BorrowedFd<'a>,
    timeout: Duration,
    batching: Batching,
}

/// How a wait on the ingest worker ended.
enum Waited {
    On,
    Stop,
    /// The worker stored nothing more for as long as a peer may idle.
    TooLong,
}

/// When a store last went on, and how far the ingest worker had got.
struct Progress {
    at: Instant,
    stored: Option<u64>,
}

/// How a store ended.
enum Stored {
    Answer(Result<BackupAnswer, Failure>),
    /// The server ends the connection for `Reason` before it answers.
    Ended(Reason),
}

/// What serving one connection holds.
struct Connection<'s, 'r> {
    stream: UnixStream,
    server: BackupServer,
    role: Backup<'r>,
    out: Vec<u8>,
    chunk: Vec<u8>,
    serving: &'s Serving<'s>,
}

impl Serving<'_> {
    /// Answers the requests on `stream` until either side ends it, `stop`
    /// turns readable, or the peer takes longer than `timeout` to complete
    /// its next request or to send the next record of a store.
    fn serve(
        &self,
        stream: UnixStream,
        readers: &mut dyn Readers,
        registry: &mut dyn RegistryRead,
        handover: &mut dyn Handover,
    ) -> io::Result<()> {
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(self.timeout))?;
        let mut connection = Connection {
            stream,
            server: BackupServer::new(self.max_record),
            role: Backup::new(readers, registry, handover, self.batching),
            out: Vec::new(),
            chunk: vec![0; READ_CHUNK],
            serving: self,
        };
        connection.serve()
    }
}

impl Connection<'_, '_> {
    fn serve(&mut self) -> io::Result<()> {
        let mut answered = Instant::now();
        loop {
            match self.server.next_request() {
                Ok(Some((operation, request, reply))) => {
                    let stored = match request {
                        BackupRequest::StoreSection { section } => {
                            self.store(operation, section)?
                        }
                        BackupRequest::FinishRestore => self.finish(operation)?,
                        BackupRequest::ReadEnd { topic } => {
                            Stored::Answer(self.role.read_end(operation, topic))
                        }
                        BackupRequest::ReadSection { topic, after, upto } => {
                            Stored::Answer(self.read_section(operation, topic, after, upto)?)
                        }
                    };
                    let answer = match stored {
                        Stored::Answer(answer) => answer,
                        Stored::Ended(reason) => {
                            self.server.answer(reply, Err(Failure::Unavailable));
                            return self.end(reason);
                        }
                    };
                    self.server.answer(reply, answer);
                    self.send()?;
                    answered = Instant::now();
                    continue;
                }
                Ok(None) => self.send()?,
                Err(error) => {
                    self.send()?;
                    return Err(io::Error::other(error));
                }
            }
            if self.server.is_finished() {
                return Ok(());
            }
            if let Some(reason) = self.read(answered + self.serving.timeout)? {
                return self.end(reason);
            }
        }
    }

    /// Reads `topic`'s entries after `after` up to `upto`, sending the
    /// records as they come, [`SEND_CHUNK`] bytes at a time, so that a read
    /// is held once.
    fn read_section(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        after: Lsn,
        upto: Lsn,
    ) -> io::Result<Result<BackupAnswer, Failure>> {
        let mut unsent = None;
        let (server, stream, out) = (&mut self.server, &mut self.stream, &mut self.out);
        out.clear();
        let answer = self
            .role
            .read_section(operation, topic, after, upto, &mut |record| {
                if unsent.is_some() {
                    return;
                }
                if let Err(error) = server.send_record(&record) {
                    unsent = Some(io::Error::other(error));
                    return;
                }
                server.drain_output(out);
                if out.len() >= SEND_CHUNK {
                    if let Err(error) = stream.write_all(out) {
                        unsent = Some(error);
                    }
                    out.clear();
                }
            });
        if let Some(error) = unsent {
            return Err(error);
        }
        self.stream.write_all(&self.out)?;
        self.out.clear();
        Ok(answer)
    }

    /// Stores `section` for `operation` from the records that follow,
    /// handing each batch over once there is room for it, and answers once
    /// the ingest worker stored the last. After a failure, the records left
    /// are read and dropped, so that the answer follows the section's end.
    /// A worker that stores nothing more for the timeout fails the store as
    /// unavailable, and the peer's idle time counts only while the store
    /// waits for it.
    fn store(&mut self, operation: OperationId, section: Section) -> io::Result<Stored> {
        let mut failed = self.role.begin_store(operation, section).err();
        let mut ended = false;
        let mut heard = Instant::now();
        let mut progress = Progress {
            at: heard,
            stored: None,
        };
        loop {
            if failed.is_none() {
                match self.role.poll() {
                    Ok(Handing::Open) => {}
                    Ok(Handing::Waiting { stored }) => {
                        match self.wait_on_worker(&mut progress, stored)? {
                            Waited::On => {}
                            Waited::Stop => return Ok(self.abandon(Reason::Shutdown)),
                            Waited::TooLong => failed = Some(Failure::Unavailable),
                        }
                        heard = Instant::now();
                        continue;
                    }
                    Ok(Handing::Stored) => return Ok(Stored::Answer(Ok(BackupAnswer::Stored))),
                    Err(failure) => failed = Some(failure),
                }
            }
            if let Some(failure) = failed.take_if(|_| ended) {
                self.role.abandon();
                return Ok(Stored::Answer(Err(failure)));
            }
            match self.server.next_record() {
                Ok(Some(record)) => {
                    heard = Instant::now();
                    progress.at = heard;
                    ended = matches!(record.body, Some(record::Body::SectionEnd(_)));
                    if failed.is_none()
                        && let Err(failure) = self.role.store(record)
                    {
                        failed = Some(failure);
                    }
                    continue;
                }
                Ok(None) => {}
                Err(error) => {
                    self.role.abandon();
                    self.send()?;
                    return Err(io::Error::other(error));
                }
            }
            if !self.server.wants_input() {
                self.role.abandon();
                return Ok(Stored::Answer(Err(Failure::Unavailable)));
            }
            if let Some(reason) = self.read(heard + self.serving.timeout)? {
                return Ok(self.abandon(reason));
            }
        }
    }

    /// Asks the ingest worker to finish the restore `operation`, and answers
    /// with its outcome, or as unavailable if it records none within the
    /// timeout.
    fn finish(&mut self, operation: OperationId) -> io::Result<Stored> {
        if let Err(failure) = self.role.begin_finish(operation) {
            return Ok(Stored::Answer(Err(failure)));
        }
        let asked = Instant::now();
        loop {
            match self.role.finished(operation) {
                Ok(Some(answer)) => return Ok(Stored::Answer(Ok(answer))),
                Ok(None) => {}
                Err(failure) => return Ok(Stored::Answer(Err(failure))),
            }
            if self.pause()? {
                return Ok(Stored::Ended(Reason::Shutdown));
            }
            if asked.elapsed() >= self.serving.timeout {
                warn!("the ingest worker did not finish the restore in time");
                return Ok(Stored::Answer(Err(Failure::Unavailable)));
            }
        }
    }

    /// Waits a while for the ingest worker, which stored the section's
    /// batches up to `stored`, and finds it too long once the worker has
    /// stored nothing more for the timeout.
    fn wait_on_worker(&self, progress: &mut Progress, stored: Option<u64>) -> io::Result<Waited> {
        if self.pause()? {
            return Ok(Waited::Stop);
        }
        if stored != progress.stored {
            *progress = Progress {
                at: Instant::now(),
                stored,
            };
        } else if progress.at.elapsed() >= self.serving.timeout {
            warn!("the ingest worker stored nothing of a section for too long");
            return Ok(Waited::TooLong);
        }
        Ok(Waited::On)
    }

    fn abandon(&mut self, reason: Reason) -> Stored {
        self.role.abandon();
        Stored::Ended(reason)
    }

    /// Waits [`Backup::HANDOVER_POLL`] for the ingest worker, and returns
    /// whether the stop turned readable meanwhile.
    fn pause(&self) -> io::Result<bool> {
        let left = Timespec::try_from(Backup::HANDOVER_POLL).map_err(io::Error::other)?;
        let mut polled = [PollFd::new(&self.serving.stop, PollFlags::IN)];
        match poll(&mut polled, Some(&left)) {
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(!polled[0].revents().is_empty())
    }

    /// Reads what the peer sent, waiting until `deadline` at most. Returns
    /// why the connection is to end, if the stop turned readable or the
    /// deadline passed.
    ///
    /// # Errors
    ///
    /// Returns the error of reading, or of a peer that hung up without its
    /// end.
    fn read(&mut self, deadline: Instant) -> io::Result<Option<Reason>> {
        match Wait::on(&self.stream, self.serving.stop, None, Some(deadline))? {
            Wait::Readable | Wait::Arrived => {}
            Wait::Stop => return Ok(Some(Reason::Shutdown)),
            Wait::Late => return Ok(Some(Reason::Idle)),
        }
        let read = match self.stream.read(&mut self.chunk) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Ok(None),
            Err(error) => return Err(error),
        };
        if read == 0 {
            let cut = self.server.eof();
            self.send()?;
            return cut.map(|()| None).map_err(io::Error::other);
        }
        self.server.push(&self.chunk[..read]);
        Ok(None)
    }

    fn end(&mut self, reason: Reason) -> io::Result<()> {
        self.server.close(reason);
        self.send()
    }

    /// Writes what the server has to send.
    fn send(&mut self) -> io::Result<()> {
        self.out.clear();
        self.server.drain_output(&mut self.out);
        self.stream.write_all(&self.out)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_backup::Convert;
    use taipe_core::index::Timestamp;
    use taipe_core::log::conformance::{push, section_of, stream};
    use taipe_core::log::{LogWrite, MemoryLog, MemoryLogs, TopicId};
    use taipe_core::registry::{Change, MemoryRegistry, Operation, OperationId, RegistryWrite};
    use taipe_core::search::MemoryReaders;
    use taipe_ipc::IncarnationId;
    use taipe_proto::backup::v1::{Record, backup_client_message};
    use taipe_roles::handover::{Batches, MemoryHandover};
    use taipe_wire::backup::{BackupClient, BackupRequest, Event};

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(60);
    const WITHIN: Duration = Duration::from_secs(5);

    /// Serves one end of a fresh pair on a thread, with `timeout` for a
    /// request, and returns the other end, the stop channel's writing end,
    /// and how serving ended once it does.
    fn served(timeout: Duration) -> (UnixStream, UnixStream, mpsc::Receiver<io::Result<()>>) {
        served_with(
            timeout,
            &MemoryRegistry::new(),
            &MemoryHandover::default(),
            Batching::default(),
        )
    }

    /// Serves as [`served`] does, over `registry` and `handover`, cutting
    /// batches as `batching` says.
    fn served_with(
        timeout: Duration,
        registry: &MemoryRegistry,
        handover: &MemoryHandover,
        batching: Batching,
    ) -> (UnixStream, UnixStream, mpsc::Receiver<io::Result<()>>) {
        let (client, server) = UnixStream::pair().unwrap();
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (done, ended) = mpsc::channel();
        let mut registry = registry.reader();
        let mut handover = handover.clone();
        thread::spawn(move || {
            let mut readers = MemoryReaders::default();
            let serving = Serving {
                max_record: 1 << 20,
                stop: stop.as_fd(),
                timeout,
                batching,
            };
            let _ = done.send(serving.serve(server, &mut readers, &mut registry, &mut handover));
        });
        (client, stopper, ended)
    }

    /// Reads what the server sent on `client` until it ends, and returns
    /// why it did, with the answers before.
    fn end_of(mut client: UnixStream, sent: &mut BackupClient) -> (Vec<Event>, Reason) {
        let mut events = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            match sent.next_event().unwrap() {
                Some(Event::End(reason)) => return (events, reason),
                Some(event) => events.push(event),
                None => {
                    let read = client.read(&mut chunk).unwrap();
                    assert_ne!(read, 0, "the server hung up without an end");
                    sent.push(&chunk[..read]);
                }
            }
        }
    }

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
            let mut worker =
                PollClient::<Channel>::new(ours, None, IncarnationId([5; 32]), 1 << 10).unwrap();
            let hung = hang_up(&mut worker, Instant::now() + deadline);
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

    #[test]
    fn a_request_is_answered_and_a_stop_ends_the_connection() {
        let (mut client, mut stopper, ended) = served(LONG);
        let mut sent = BackupClient::new(1 << 20);
        sent.send(OperationId([1; 16]), BackupRequest::FinishRestore)
            .unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        thread::sleep(SHORT);
        stopper.write_all(&[0]).unwrap();
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
        let (answers, reason) = end_of(client, &mut sent);
        assert_eq!(answers.len(), 1);
        assert_eq!(reason, Reason::Shutdown);
    }

    #[test]
    fn an_idle_connection_is_ended() {
        let (client, _stopper, ended) = served(SHORT);
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
        assert_eq!(
            end_of(client, &mut BackupClient::new(1 << 20)).1,
            Reason::Idle
        );
    }

    #[test]
    fn a_connection_cut_short_ends_serving_it() {
        let (client, _stopper, ended) = served(LONG);
        drop(client);
        assert!(ended.recv_timeout(WITHIN).unwrap().is_err());
    }

    const TOPIC: TopicId = TopicId([1; 16]);
    const UNARCHIVING: OperationId = OperationId([8; 16]);

    /// Returns a log of `TOPIC` with three entries, as records of a section,
    /// and the registry of an unarchiving of the topic archived at its end.
    fn unarchiving() -> (Vec<Record>, Section, MemoryRegistry) {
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
        let mut records: Vec<_> = section_of(&log)
            .into_iter()
            .map(|entry| Record {
                body: Some(record::Body::Entry(entry.into_record())),
            })
            .collect();
        records.push(Record {
            body: Some(record::Body::SectionEnd(section.into_record())),
        });
        let mut registry = MemoryRegistry::new();
        let created = Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        };
        registry.apply(created, Timestamp(0)).unwrap();
        let archived = Change::ArchiveTopic {
            id: TOPIC,
            end: section.end,
        };
        registry.apply(archived, Timestamp(1)).unwrap();
        registry
            .begin(Operation::Unarchiving {
                id: UNARCHIVING,
                topic: TOPIC,
                end: section.end,
            })
            .unwrap();
        (records, section, registry)
    }

    /// Sends a store of `section` with `records` on `client`.
    fn send_store(
        client: &mut UnixStream,
        sent: &mut BackupClient,
        section: Section,
        records: &[Record],
    ) {
        sent.send(UNARCHIVING, BackupRequest::StoreSection { section })
            .unwrap();
        for record in records {
            sent.send_record(record).unwrap();
        }
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
    }

    /// Reads what the server sent on `client` until it answers.
    fn answer_of(
        client: &mut UnixStream,
        sent: &mut BackupClient,
    ) -> Result<BackupAnswer, Failure> {
        let mut chunk = [0; 4096];
        loop {
            match sent.next_event().unwrap() {
                Some(Event::Answer { answer, .. }) => return answer,
                Some(event) => panic!("{event:?}"),
                None => {
                    let read = client.read(&mut chunk).unwrap();
                    assert_ne!(read, 0, "the server hung up without an answer");
                    sent.push(&chunk[..read]);
                }
            }
        }
    }

    /// Takes what is handed over every `tick`, as the ingest worker does,
    /// until `stop` is sent, and returns the logs.
    fn working(
        registry: &MemoryRegistry,
        handover: &MemoryHandover,
        tick: Duration,
    ) -> (mpsc::Sender<()>, thread::JoinHandle<MemoryLogs>) {
        let (stop, stopped) = mpsc::channel();
        let mut reader = registry.reader();
        let mut handover = handover.clone();
        let worker = thread::spawn(move || {
            let mut logs = MemoryLogs::default();
            let config = taipe_roles::ingest::Config {
                rules: Vec::new(),
                sync: Duration::from_secs(1),
                backup_share: taipe_roles::ingest::BackupShare::default(),
            };
            let mut worker =
                taipe_roles::ingest::Worker::new(&mut logs, &mut reader, &mut handover, config)
                    .unwrap()
                    .restoring();
            while stopped.recv_timeout(tick).is_err() {
                worker.take();
            }
            drop(worker);
            logs
        });
        (stop, worker)
    }

    #[test]
    fn a_store_waits_for_room_and_for_the_ingest_worker_to_store_it() {
        let (records, section, registry) = unarchiving();
        let handover = MemoryHandover::default();
        let narrow = Batching {
            batch_bytes: 1,
            incoming_bytes: 1,
        };
        let (mut client, _stopper, _ended) = served_with(LONG, &registry, &handover, narrow);
        let (stop, worker) = working(&registry, &handover, Duration::from_millis(5));
        let mut sent = BackupClient::new(1 << 20);
        send_store(&mut client, &mut sent, section, &records);
        assert_eq!(answer_of(&mut client, &mut sent), Ok(BackupAnswer::Stored));
        stop.send(()).unwrap();
        let logs = worker.join().unwrap();
        assert_eq!(
            LogWrite::end(logs.get(TOPIC).unwrap()).unwrap(),
            section.end
        );
    }

    #[test]
    fn a_store_that_fails_reads_its_section_to_the_end_and_serves_on() {
        let (mut records, section, registry) = unarchiving();
        let Some(record::Body::Entry(entry)) = &mut records[1].body else {
            panic!("{:?}", records[1]);
        };
        entry.generation = 5;
        let handover = MemoryHandover::default();
        let (mut client, _stopper, _ended) =
            served_with(LONG, &registry, &handover, Batching::default());
        let mut sent = BackupClient::new(1 << 20);
        send_store(&mut client, &mut sent, section, &records);
        assert!(matches!(
            answer_of(&mut client, &mut sent),
            Err(Failure::Invalid(_))
        ));
        let read = BackupRequest::ReadEnd { topic: TOPIC };
        sent.send(UNARCHIVING, read).unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        assert_eq!(
            answer_of(&mut client, &mut sent),
            Err(Failure::NoSuchOperation)
        );
        assert_eq!(Batches::list(&handover).unwrap(), []);
    }

    #[test]
    fn a_stop_while_a_store_waits_answers_it_unavailable_and_ends_the_connection() {
        let (records, section, registry) = unarchiving();
        for incoming_bytes in [1, 1 << 20] {
            let handover = MemoryHandover::default();
            let batching = Batching {
                batch_bytes: 1,
                incoming_bytes,
            };
            let (mut client, mut stopper, ended) =
                served_with(LONG, &registry, &handover, batching);
            let mut sent = BackupClient::new(1 << 20);
            send_store(&mut client, &mut sent, section, &records);
            let waiting = Instant::now() + WITHIN;
            while Batches::list(&handover).unwrap().is_empty() {
                assert!(Instant::now() < waiting, "nothing handed over");
                thread::sleep(Duration::from_millis(5));
            }
            stopper.write_all(&[0]).unwrap();
            assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
            let (events, reason) = end_of(client, &mut sent);
            assert_eq!(reason, Reason::Shutdown);
            assert!(
                matches!(
                    events.as_slice(),
                    [Event::Answer {
                        answer: Err(Failure::Unavailable),
                        ..
                    }]
                ),
                "{events:?}"
            );
            assert_eq!(Batches::list(&handover).unwrap(), [], "{incoming_bytes}");
        }
    }

    #[test]
    fn a_store_cut_short_by_idling_ending_or_breaking_the_protocol_is_abandoned() {
        let (records, section, registry) = unarchiving();
        for cut in ["idle", "end", "broken"] {
            let handover = MemoryHandover::default();
            let batching = Batching {
                batch_bytes: 1,
                incoming_bytes: 1 << 20,
            };
            let (mut client, _stopper, ended) = served_with(SHORT, &registry, &handover, batching);
            let mut sent = BackupClient::new(1 << 20);
            send_store(&mut client, &mut sent, section, &records[..2]);
            match cut {
                "end" => {
                    sent.finish();
                    let mut out = Vec::new();
                    sent.drain_output(&mut out);
                    client.write_all(&out).unwrap();
                }
                "broken" => {
                    let mut out = Vec::new();
                    taipe_wire::message::write_message(
                        &mut out,
                        &taipe_proto::backup::v1::BackupClientMessage {
                            body: Some(backup_client_message::Body::Data(
                                taipe_proto::backup::v1::RecordData {
                                    data: vec![1].into(),
                                },
                            )),
                        },
                    )
                    .unwrap();
                    client.write_all(&out).unwrap();
                }
                _ => {}
            }
            let served = ended.recv_timeout(WITHIN).unwrap();
            assert_eq!(served.is_err(), cut == "broken", "{cut}: {served:?}");
            let (events, reason) = end_of(client, &mut sent);
            let expected = match cut {
                "idle" => Reason::Idle,
                "end" => Reason::Done,
                _ => reason,
            };
            assert_eq!(reason, expected, "{cut}: {events:?}");
            assert_eq!(Batches::list(&handover).unwrap(), [], "{cut}");
        }
    }

    #[test]
    fn a_store_the_ingest_worker_stops_storing_fails_as_unavailable_and_serves_on() {
        let (records, section, registry) = unarchiving();
        for incoming_bytes in [1, 1 << 20] {
            let handover = MemoryHandover::default();
            let batching = Batching {
                batch_bytes: 1,
                incoming_bytes,
            };
            let (mut client, _stopper, _ended) = served_with(SHORT, &registry, &handover, batching);
            let mut sent = BackupClient::new(1 << 20);
            send_store(&mut client, &mut sent, section, &records);
            assert_eq!(
                answer_of(&mut client, &mut sent),
                Err(Failure::Unavailable),
                "{incoming_bytes}"
            );
            assert_eq!(Batches::list(&handover).unwrap(), [], "{incoming_bytes}");
            sent.send(UNARCHIVING, BackupRequest::ReadEnd { topic: TOPIC })
                .unwrap();
            let mut out = Vec::new();
            sent.drain_output(&mut out);
            client.write_all(&out).unwrap();
            assert_eq!(
                answer_of(&mut client, &mut sent),
                Err(Failure::NoSuchOperation)
            );
        }
    }

    #[test]
    fn a_store_the_ingest_worker_keeps_storing_waits_past_the_timeout() {
        let (records, section, registry) = unarchiving();
        let handover = MemoryHandover::default();
        let narrow = Batching {
            batch_bytes: 1,
            incoming_bytes: 1,
        };
        let (mut client, _stopper, _ended) = served_with(SHORT, &registry, &handover, narrow);
        let (stop, worker) = working(&registry, &handover, SHORT / 2);
        let mut sent = BackupClient::new(1 << 20);
        let started = Instant::now();
        send_store(&mut client, &mut sent, section, &records);
        assert_eq!(answer_of(&mut client, &mut sent), Ok(BackupAnswer::Stored));
        assert!(started.elapsed() > SHORT, "{:?}", started.elapsed());
        stop.send(()).unwrap();
        worker.join().unwrap();
    }

    #[test]
    fn a_store_counts_the_peer_idle_only_while_it_waits_for_the_peer() {
        let (records, section, registry) = unarchiving();
        let handover = MemoryHandover::default();
        let narrow = Batching {
            batch_bytes: 1,
            incoming_bytes: 1,
        };
        let timeout = Duration::from_secs(1);
        let (mut client, _stopper, _ended) = served_with(timeout, &registry, &handover, narrow);
        let (stop, worker) = working(&registry, &handover, timeout * 4 / 5);
        let mut sent = BackupClient::new(1 << 20);
        send_store(&mut client, &mut sent, section, &records[..2]);
        thread::sleep(timeout * 13 / 10);
        for record in &records[2..] {
            sent.send_record(record).unwrap();
        }
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
        assert_eq!(answer_of(&mut client, &mut sent), Ok(BackupAnswer::Stored));
        stop.send(()).unwrap();
        worker.join().unwrap();
    }

    /// Sends `request` for `operation` on `client`.
    fn send(
        client: &mut UnixStream,
        sent: &mut BackupClient,
        operation: OperationId,
        request: BackupRequest,
    ) {
        sent.send(operation, request).unwrap();
        let mut out = Vec::new();
        sent.drain_output(&mut out);
        client.write_all(&out).unwrap();
    }

    #[test]
    fn finishing_a_restore_is_answered_once_the_ingest_worker_finishes_it() {
        let restore = OperationId([9; 16]);
        let mut registry = MemoryRegistry::new();
        registry.begin(Operation::Restore { id: restore }).unwrap();
        registry.end_replay().unwrap();
        let handover = MemoryHandover::default();
        let (mut client, mut stopper, ended) =
            served_with(SHORT, &registry, &handover, Batching::default());
        let mut sent = BackupClient::new(1 << 20);

        send(
            &mut client,
            &mut sent,
            UNARCHIVING,
            BackupRequest::FinishRestore,
        );
        assert_eq!(
            answer_of(&mut client, &mut sent),
            Err(Failure::NoSuchOperation)
        );
        send(
            &mut client,
            &mut sent,
            restore,
            BackupRequest::FinishRestore,
        );
        assert_eq!(answer_of(&mut client, &mut sent), Err(Failure::Unavailable));

        let (stop, worker) = working(&registry, &handover, Duration::from_millis(5));
        send(
            &mut client,
            &mut sent,
            restore,
            BackupRequest::FinishRestore,
        );
        assert_eq!(
            answer_of(&mut client, &mut sent),
            Ok(BackupAnswer::Finished)
        );
        stop.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(Batches::list(&handover).unwrap(), []);

        let mut other = MemoryRegistry::new();
        other.begin(Operation::Restore { id: restore }).unwrap();
        let (mut client, mut stopper2, ended2) = served_with(
            LONG,
            &other,
            &MemoryHandover::default(),
            Batching::default(),
        );
        let mut sent = BackupClient::new(1 << 20);
        send(
            &mut client,
            &mut sent,
            restore,
            BackupRequest::FinishRestore,
        );
        thread::sleep(Duration::from_millis(50));
        stopper2.write_all(&[0]).unwrap();
        assert!(ended2.recv_timeout(WITHIN).unwrap().is_ok());
        let (events, reason) = end_of(client, &mut sent);
        assert_eq!(reason, Reason::Shutdown);
        assert!(
            matches!(
                events.as_slice(),
                [Event::Answer {
                    answer: Err(Failure::Unavailable),
                    ..
                }]
            ),
            "{events:?}"
        );
        stopper.write_all(&[0]).unwrap();
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
    }
}
