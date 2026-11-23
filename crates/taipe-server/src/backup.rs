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
