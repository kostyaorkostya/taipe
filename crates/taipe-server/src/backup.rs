//! The backup server as it runs: one connection at a time on the backup
//! socket, each request answered from the logs and the control database.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, poll};
use taipe_core::registry::RegistryRead;
use taipe_core::search::Readers;
use taipe_roles::backup::Backup;
use taipe_sqlite::{SqliteReaders, SqliteRegistryReader};
use taipe_wire::admin::Reason;
use taipe_wire::backup::BackupServer;
use tracing::{debug, info_span};

use crate::admin::Wait;

/// How long a connection may take to complete its next request, or to take
/// what the server sends, before the server ends it.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes read from a connection at once.
const READ_CHUNK: usize = 64 << 10;
/// Bytes a record holds beside what an entry keeps: its path, harness,
/// digest and the rest, each within its cap.
const RECORD_OVERHEAD: u64 = 8 << 10;

/// Serves `listener` with the logs and the control database under `data`,
/// whose entries keep at most `line_ceiling` bytes, until `stop` turns
/// readable.
///
/// # Errors
///
/// Returns the error of waiting on `listener` or `stop`, or of accepting a
/// connection other than one that passes.
pub fn backup(
    data: &Path,
    listener: &UnixListener,
    line_ceiling: u64,
    stop: impl AsFd,
) -> io::Result<()> {
    let _span = info_span!("backup").entered();
    let mut readers = SqliteReaders::one_log_at_a_time(data);
    let mut registry = SqliteRegistryReader::new(data);
    listener.set_nonblocking(true)?;
    let serving = Serving {
        max_record: line_ceiling.saturating_add(RECORD_OVERHEAD),
        stop: stop.as_fd(),
        timeout: TIMEOUT,
    };
    loop {
        let mut polled = [
            PollFd::new(listener, PollFlags::IN),
            PollFd::new(&stop, PollFlags::IN),
        ];
        match poll(&mut polled, None) {
            Ok(_) => {}
            Err(rustix::io::Errno::INTR) => continue,
            Err(error) => return Err(error.into()),
        }
        if !polled[1].revents().is_empty() {
            return Ok(());
        }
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
                continue;
            }
            Err(error) => return Err(error),
        };
        if let Err(error) = serving.serve(stream, &mut readers, &mut registry) {
            debug!(%error, "backup connection failed");
        }
    }
}

/// What serving one connection takes besides it and the stores.
struct Serving<'a> {
    max_record: u64,
    stop: BorrowedFd<'a>,
    timeout: Duration,
}

impl Serving<'_> {
    /// Answers the requests on `stream` until either side ends it, `stop`
    /// turns readable, or the peer takes longer than `timeout` to complete
    /// its next request.
    fn serve(
        &self,
        mut stream: UnixStream,
        readers: &mut dyn Readers,
        registry: &mut dyn RegistryRead,
    ) -> io::Result<()> {
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(self.timeout))?;
        let mut role = Backup::new(readers, registry);
        let mut server = BackupServer::new(self.max_record);
        let mut out = Vec::new();
        let mut chunk = vec![0; READ_CHUNK];
        let mut answered = Instant::now();
        loop {
            match server.next_request() {
                Ok(Some((operation, request, reply))) => {
                    let mut unsent = None;
                    let answer = role.answer(operation, &request, &mut |record| {
                        if let Err(error) = server.send_record(&record) {
                            unsent.get_or_insert(error);
                        }
                    });
                    if let Some(error) = unsent {
                        return Err(io::Error::other(error));
                    }
                    server.answer(reply, answer);
                    Self::send(&mut stream, &mut server, &mut out)?;
                    answered = Instant::now();
                    continue;
                }
                Ok(None) => Self::send(&mut stream, &mut server, &mut out)?,
                Err(error) => {
                    Self::send(&mut stream, &mut server, &mut out)?;
                    return Err(io::Error::other(error));
                }
            }
            if server.is_finished() {
                return Ok(());
            }
            let deadline = Some(answered + self.timeout);
            match Wait::on(&stream, self.stop, None, deadline)? {
                Wait::Readable | Wait::Arrived => {}
                Wait::Stop => {
                    server.close(Reason::Shutdown);
                    return Self::send(&mut stream, &mut server, &mut out);
                }
                Wait::Late => {
                    server.close(Reason::Idle);
                    return Self::send(&mut stream, &mut server, &mut out);
                }
            }
            let read = match stream.read(&mut chunk) {
                Ok(read) => read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            if read == 0 {
                let cut = server.eof();
                Self::send(&mut stream, &mut server, &mut out)?;
                return cut.map_err(io::Error::other);
            }
            server.push(&chunk[..read]);
        }
    }

    /// Writes what the server has to send.
    fn send(
        stream: &mut UnixStream,
        server: &mut BackupServer,
        out: &mut Vec<u8>,
    ) -> io::Result<()> {
        out.clear();
        server.drain_output(out);
        stream.write_all(out)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_core::registry::{MemoryRegistry, OperationId};
    use taipe_core::search::MemoryReaders;
    use taipe_wire::backup::{BackupClient, BackupRequest, Event};

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(60);
    const WITHIN: Duration = Duration::from_secs(5);

    /// Serves one end of a fresh pair on a thread, with `timeout` for a
    /// request, and returns the other end, the stop channel's writing end,
    /// and how serving ended once it does.
    fn served(timeout: Duration) -> (UnixStream, UnixStream, mpsc::Receiver<io::Result<()>>) {
        let (client, server) = UnixStream::pair().unwrap();
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (done, ended) = mpsc::channel();
        thread::spawn(move || {
            let mut readers = MemoryReaders::default();
            let mut registry = MemoryRegistry::new().reader();
            let serving = Serving {
                max_record: 1 << 20,
                stop: stop.as_fd(),
                timeout,
            };
            let _ = done.send(serving.serve(server, &mut readers, &mut registry));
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
}
