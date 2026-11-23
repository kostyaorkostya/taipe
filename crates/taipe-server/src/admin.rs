//! The admin server as it runs: one connection at a time on the admin
//! socket, each request carried out on the control database.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::net::sockopt::socket_peercred;
use taipe_core::index::Timestamp;
use taipe_roles::admin::{Admin, Stamp};
use taipe_sqlite::SqliteRegistry;
use taipe_wire::admin::{AdminServer, Reason};
use tracing::{debug, info_span};

/// How long a connection may take to complete its next request, or to take
/// what the server sends, before the server ends it.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes read from a connection at once.
const READ_CHUNK: usize = 16 << 10;

/// Serves `listener` with the control database under `data`, issuing
/// credentials that pin `server_key`, until `stop` turns readable, as the
/// starter's control channel does when it says to stop or goes away.
///
/// # Errors
///
/// Returns the error of opening the control database, of waiting on
/// `listener` or `stop`, or of accepting a connection other than one that
/// passes, such as a client that gave up: running out of descriptors would
/// fail every accept at once, so the starter restarts the process instead.
pub fn admin(
    data: &Path,
    listener: &UnixListener,
    server_key: [u8; 32],
    stop: impl AsFd,
) -> io::Result<()> {
    let _span = info_span!("admin").entered();
    let mut registry = SqliteRegistry::open(data).map_err(io::Error::other)?;
    listener.set_nonblocking(true)?;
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
        if let Err(error) = serve(stream, &mut registry, server_key, stop.as_fd(), TIMEOUT) {
            debug!(%error, "admin connection failed");
        }
    }
}

/// Answers the requests on `stream` until either side ends it, `stop`
/// turns readable, or the peer takes longer than `timeout` to complete its
/// next request, however it trickles the bytes in.
fn serve(
    stream: UnixStream,
    registry: &mut SqliteRegistry,
    server_key: [u8; 32],
    stop: BorrowedFd<'_>,
    timeout: Duration,
) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_write_timeout(Some(timeout))?;
    let uid = socket_peercred(&stream).ok().map(|peer| peer.uid.as_raw());
    let mut admin = Admin::new(registry, server_key, false);
    let mut connection = Connection {
        stream,
        server: AdminServer::new(),
        out: Vec::new(),
    };
    let mut chunk = vec![0; READ_CHUNK];
    let mut deadline = Instant::now() + timeout;
    loop {
        match connection.server.next_request() {
            Ok(Some((request, reply))) => {
                let at = Timestamp(jiff::Timestamp::now().as_millisecond());
                let answer = admin.answer(request, Stamp { uid, at });
                connection.server.answer(reply, answer);
                connection.send()?;
                deadline = Instant::now() + timeout;
                continue;
            }
            Ok(None) => connection.send()?,
            Err(error) => {
                connection.send()?;
                return Err(io::Error::other(error));
            }
        }
        if connection.server.is_finished() {
            return Ok(());
        }
        match connection.wait(stop, deadline)? {
            Wait::Readable => {}
            Wait::Stop => return connection.end(Reason::Shutdown),
            Wait::Late => return connection.end(Reason::Idle),
        }
        let read = match connection.stream.read(&mut chunk) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if read == 0 {
            let cut = connection.server.eof();
            connection.send()?;
            return cut.map_err(io::Error::other);
        }
        connection.server.push(&chunk[..read]);
    }
}

/// An admin connection being served.
struct Connection {
    stream: UnixStream,
    server: AdminServer,
    out: Vec<u8>,
}

/// What a connection's peer did while the server waited on it.
enum Wait {
    Readable,
    Stop,
    Late,
}

impl Connection {
    /// Writes what the server has to send.
    fn send(&mut self) -> io::Result<()> {
        self.out.clear();
        self.server.drain_output(&mut self.out);
        self.stream.write_all(&self.out)
    }

    fn end(&mut self, reason: Reason) -> io::Result<()> {
        self.server.close(reason);
        self.send()
    }

    /// Waits until the stream has something to read, `stop` turns
    /// readable, or `deadline` passes.
    fn wait(&self, stop: BorrowedFd<'_>, deadline: Instant) -> io::Result<Wait> {
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(Wait::Late);
            }
            let mut polled = [
                PollFd::new(&self.stream, PollFlags::IN),
                PollFd::new(&stop, PollFlags::IN),
            ];
            let left = Timespec::try_from(left).map_err(|_| io::ErrorKind::InvalidInput)?;
            match poll(&mut polled, Some(&left)) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
            if !polled[1].revents().is_empty() {
                return Ok(Wait::Stop);
            }
            if !polled[0].revents().is_empty() {
                return Ok(Wait::Readable);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_wire::admin::{AdminClient, AdminRequest, Event};

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);
    /// Longer than any test waits, so that only what the test does ends it.
    const LONG: Duration = Duration::from_secs(60);
    /// How long a test waits for what it expects; reaching it fails.
    const WITHIN: Duration = Duration::from_secs(5);

    /// Serves one end of a fresh pair on a thread, with `timeout` for a
    /// request, and returns, once serving begins, the other end, the stop
    /// channel's writing end, and how serving ended once it does.
    fn served(timeout: Duration) -> (UnixStream, UnixStream, mpsc::Receiver<io::Result<()>>) {
        let (client, server) = UnixStream::pair().unwrap();
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (began, beginning) = mpsc::channel();
        let (done, ended) = mpsc::channel();
        thread::spawn(move || {
            let data = tempfile::TempDir::new().unwrap();
            let mut registry = SqliteRegistry::open(data.path()).unwrap();
            began.send(()).unwrap();
            let _ = done.send(serve(server, &mut registry, [9; 32], stop.as_fd(), timeout));
        });
        beginning.recv().unwrap();
        (client, stopper, ended)
    }

    /// Returns the bytes of a request, as a client sends them.
    fn request() -> Vec<u8> {
        let mut client = AdminClient::new();
        client
            .send(AdminRequest::CreateTopic {
                name: "work".into(),
            })
            .unwrap();
        let mut out = Vec::new();
        client.drain_output(&mut out);
        out
    }

    /// Reads what the server sent on `client` until it ends, and returns
    /// why it did.
    fn end_of(mut client: UnixStream) -> Reason {
        let mut admin = AdminClient::new();
        let mut chunk = [0; 4096];
        loop {
            if let Some(Event::End(reason)) = admin.next_event().unwrap() {
                return reason;
            }
            let read = client.read(&mut chunk).unwrap();
            assert_ne!(read, 0, "the server hung up without an end");
            admin.push(&chunk[..read]);
        }
    }

    #[test]
    fn a_request_trickled_in_is_cut_off_when_its_time_is_up() {
        let (client, _stopper, ended) = served(SHORT);
        let began = Instant::now();
        let request = request();
        assert!(request.len() > 8, "trickled for longer than `SHORT` thrice");
        let mut writer = client.try_clone().unwrap();
        thread::spawn(move || {
            for byte in &request[..request.len() - 1] {
                thread::sleep(SHORT / 3);
                if writer.write_all(std::slice::from_ref(byte)).is_err() {
                    return;
                }
            }
        });
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
        assert!(began.elapsed() < SHORT * 3, "{:?}", began.elapsed());
        assert_eq!(end_of(client), Reason::Idle);
    }

    #[test]
    fn an_accept_that_keeps_failing_ends_the_server() {
        let data = tempfile::TempDir::new().unwrap();
        let (not_listening, mut peer) = UnixStream::pair().unwrap();
        peer.write_all(&[0]).unwrap();
        let listener = UnixListener::from(std::os::fd::OwnedFd::from(not_listening));
        let (_stopper, stop) = UnixStream::pair().unwrap();
        let (done, ended) = mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(admin(data.path(), &listener, [9; 32], &stop));
        });
        assert!(ended.recv_timeout(WITHIN).unwrap().is_err());
    }

    #[test]
    fn a_stop_ends_a_connection_in_progress() {
        let (client, mut stopper, ended) = served(LONG);
        stopper.write_all(&[0]).unwrap();
        assert!(ended.recv_timeout(WITHIN).unwrap().is_ok());
        assert_eq!(end_of(client), Reason::Shutdown);
    }
}
