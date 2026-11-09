//! The admin server as it runs: one connection at a time on the admin
//! socket, each request carried out on the control database.

use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, poll};
use rustix::net::sockopt::socket_peercred;
use taipe_core::index::Timestamp;
use taipe_roles::admin::{Admin, Stamp};
use taipe_sqlite::SqliteRegistry;
use taipe_wire::admin::{AdminServer, Reason};
use tracing::{debug, info_span, warn};

/// How long a connection may go without sending, or without taking what the
/// server sends, before the server ends it.
const TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes read from a connection at once.
const READ_CHUNK: usize = 16 << 10;

/// Serves `listener` with the control database under `data`, issuing
/// credentials that pin `server_key`, until `stop` turns readable, as the
/// starter's control channel does when it says to stop or goes away.
///
/// # Errors
///
/// Returns the error of opening the control database, or of waiting on
/// `listener` or `stop`.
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
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
            Err(error) => {
                warn!(%error, "cannot accept an admin connection");
                continue;
            }
        };
        if let Err(error) = serve(stream, &mut registry, server_key) {
            debug!(%error, "admin connection failed");
        }
    }
}

/// Answers the requests on `stream` until either side ends it.
fn serve(
    mut stream: UnixStream,
    registry: &mut SqliteRegistry,
    server_key: [u8; 32],
) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    let uid = socket_peercred(&stream).ok().map(|peer| peer.uid.as_raw());
    let mut admin = Admin::new(registry, server_key);
    let mut server = AdminServer::new();
    let mut chunk = vec![0; READ_CHUNK];
    let mut out = Vec::new();
    loop {
        let answered = match server.next_request() {
            Ok(Some((request, reply))) => {
                let at = Timestamp(jiff::Timestamp::now().as_millisecond());
                server.answer(reply, admin.answer(request, Stamp { uid, at }));
                true
            }
            Ok(None) => false,
            Err(error) => {
                server.drain_output(&mut out);
                stream.write_all(&out)?;
                return Err(io::Error::other(error));
            }
        };
        server.drain_output(&mut out);
        stream.write_all(&out)?;
        out.clear();
        if answered {
            continue;
        }
        if server.is_finished() {
            return Ok(());
        }
        let read = match stream.read(&mut chunk) {
            Ok(read) => read,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                server.close(Reason::Idle);
                server.drain_output(&mut out);
                stream.write_all(&out)?;
                return Ok(());
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if read == 0 {
            let cut = server.eof();
            server.drain_output(&mut out);
            stream.write_all(&out)?;
            return cut.map_err(io::Error::other);
        }
        server.push(&chunk[..read]);
    }
}
