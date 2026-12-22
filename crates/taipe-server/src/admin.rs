//! The admin server as it runs: one connection at a time on the admin
//! socket, each request carried out on the control database.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::Instant;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::net::sockopt::socket_peercred;
use taipe_core::Beat as _;
use taipe_core::index::Timestamp;
use taipe_core::registry::RegistryWrite;
use taipe_roles::Mode;
use taipe_roles::admin::{Admin, Stamp};
use taipe_roles::heartbeat::{Beating, ProcessHeartbeat};

use taipe_core::clock::Clock;
use taipe_sqlite::SqliteRegistry;
use taipe_wire::Random;
use taipe_wire::admin::{AdminServer, Reason};
use tracing::{debug, info_span};

/// How long a connection may take to complete its next request, or to take
/// what the server sends, before the server ends it.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes read from a connection at once.
const READ_CHUNK: usize = 16 << 10;

/// Serves `listener` with the control database under `data`, issuing
/// credentials that pin `server_key` and drawing ids and keys from
/// `random`, until `stop` turns readable, as the starter's control channel
/// does when it says to stop or goes away. The server runs in `mode`. An operation recorded when
/// it starts is ended, since no connection holds it.
///
/// # Errors
///
/// Returns the error of opening the control database, of waiting on
/// `listener` or `stop`, or of accepting a connection other than one that
/// passes, such as a client that gave up: running out of descriptors would
/// fail every accept at once, so the starter restarts the process instead.
#[allow(
    clippy::too_many_arguments,
    reason = "each is a part its process hands the admin server"
)]
pub fn admin(
    data: &Path,
    listener: &UnixListener,
    server_key: [u8; 32],
    stop: impl AsFd,
    mode: Mode,
    random: &dyn Random,
    clock: &dyn Clock,
    heartbeat: &Arc<dyn ProcessHeartbeat + Send + Sync>,
    every: Duration,
) -> io::Result<()> {
    let _span = info_span!("admin").entered();
    let mut registry = SqliteRegistry::open(data)
        .and_then(|registry| registry.beating(heartbeat.clone()))
        .map_err(io::Error::other)?;
    registry.end_operation().map_err(io::Error::other)?;
    let mut beating = Beating::serving(&**heartbeat, every);
    accept_each(listener, &stop, &mut beating, clock, |stream, beating| {
        let serving = Serving {
            server_key,
            mode,
            listener,
            stop: stop.as_fd(),
            timeout: TIMEOUT,
            random,
            clock,
        };
        if let Err(error) = serving.serve(stream, &mut registry, beating) {
            debug!(%error, "admin connection failed");
        }
    })
}

/// Accepts each connection on `listener` and hands it to `serve`, until
/// `stop` turns readable, ticking `beating` while it waits and handing it
/// to `serve` too.
///
/// # Errors
///
/// Returns the error of waiting on `listener` or `stop`, or of accepting a
/// connection other than one that passes, such as a client that gave up:
/// running out of descriptors would fail every accept at once, so the
/// starter restarts the process instead.
pub(crate) fn accept_each<'b>(
    listener: &UnixListener,
    stop: &impl AsFd,
    beating: &mut Beating<'b>,
    clock: &dyn Clock,
    mut serve: impl FnMut(UnixStream, &mut Beating<'b>),
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    loop {
        let wait = beating.due(clock.now()).map(timespec).transpose()?;
        beating.beat();
        let mut polled = [
            PollFd::new(listener, PollFlags::IN),
            PollFd::new(&stop, PollFlags::IN),
        ];
        match poll(&mut polled, wait.as_ref()) {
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
        serve(stream, beating);
    }
}

/// Returns `wait` as `ppoll` takes it.
pub(crate) fn timespec(wait: Duration) -> io::Result<Timespec> {
    Timespec::try_from(wait).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

/// What serving one connection takes besides it and the control database.
struct Serving<'a> {
    server_key: [u8; 32],
    mode: Mode,
    /// The admin socket, whose other connections are ended as busy.
    listener: &'a UnixListener,
    stop: BorrowedFd<'a>,
    timeout: Duration,
    random: &'a dyn Random,
    clock: &'a dyn Clock,
}

impl Serving<'_> {
    /// Answers the requests on `stream` until either side ends it, `stop`
    /// turns readable, or the peer takes longer than `timeout` to complete
    /// its next request, however it trickles the bytes in, unless it holds
    /// an operation. Every other connection that arrives meanwhile is ended
    /// as busy. The operation the connection holds ends with it.
    fn serve(
        &self,
        stream: UnixStream,
        registry: &mut SqliteRegistry,
        beating: &mut Beating<'_>,
    ) -> io::Result<()> {
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(self.timeout))?;
        let uid = socket_peercred(&stream).ok().map(|peer| peer.uid.as_raw());
        let mut admin = Admin::new(registry, self.server_key, self.mode, self.random);
        let mut connection = Connection {
            stream,
            server: AdminServer::new(),
            out: Vec::new(),
        };
        let mut chunk = vec![0; READ_CHUNK];
        let mut answered = self.clock.now();
        loop {
            match connection.server.next_request() {
                Ok(Some((request, reply))) => {
                    let at = Timestamp(self.clock.wall().as_millisecond());
                    let answer = admin.answer(request, Stamp { uid, at });
                    connection.server.answer(reply, answer);
                    connection.send()?;
                    answered = self.clock.now();
                    beating.beat();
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
            let deadline = (!admin.holds_operation()).then(|| answered + self.timeout);
            match Wait::on(
                &connection.stream,
                self.stop,
                Some(self.listener),
                deadline,
                self.clock,
                beating,
            )? {
                Wait::Readable => {}
                Wait::Arrived => {
                    self.end_as_busy();
                    continue;
                }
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

    /// Accepts the connection waiting on the listener and ends it as busy,
    /// without waiting for it to read the end.
    fn end_as_busy(&self) {
        let Ok((mut stream, _)) = self.listener.accept() else {
            return;
        };
        let mut server = AdminServer::new();
        server.close(Reason::Busy);
        let mut out = Vec::new();
        server.drain_output(&mut out);
        if stream.set_nonblocking(true).is_ok() {
            let _ = stream.write_all(&out);
        }
        debug!("ended an admin connection as busy");
    }
}

/// An admin connection being served.
struct Connection {
    stream: UnixStream,
    server: AdminServer,
    out: Vec<u8>,
}

/// What happened while the server waited on a connection.
pub(crate) enum Wait {
    Readable,
    /// Another connection arrived on the listener.
    Arrived,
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
}

impl Wait {
    /// Waits until `stream` has something to read, `stop` turns readable,
    /// another connection arrives on `listener` if one is given, or
    /// `deadline` passes, if there is one, ticking `beating` meanwhile.
    pub(crate) fn on(
        stream: &UnixStream,
        stop: BorrowedFd<'_>,
        listener: Option<&UnixListener>,
        deadline: Option<Instant>,
        clock: &dyn Clock,
        beating: &mut Beating<'_>,
    ) -> io::Result<Self> {
        loop {
            let now = clock.now();
            let late = match deadline {
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(now);
                    if left.is_zero() {
                        return Ok(Self::Late);
                    }
                    Some(left)
                }
                None => None,
            };
            let left = [late, beating.due(now)]
                .into_iter()
                .flatten()
                .min()
                .map(timespec)
                .transpose()?;
            beating.beat();
            let arrivals = listener.map_or(stop, AsFd::as_fd);
            let mut all = [
                PollFd::new(stream, PollFlags::IN),
                PollFd::new(&stop, PollFlags::IN),
                PollFd::new(&arrivals, PollFlags::IN),
            ];
            let polled = &mut all[..if listener.is_some() { 3 } else { 2 }];
            match poll(polled, left.as_ref()) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
            if !polled[1].revents().is_empty() {
                return Ok(Self::Stop);
            }
            if !polled[0].revents().is_empty() {
                return Ok(Self::Readable);
            }
            if polled
                .get(2)
                .is_some_and(|arrived| !arrived.revents().is_empty())
            {
                return Ok(Self::Arrived);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_core::clock::SystemClock;
    use taipe_wire::OsRandom;
    use taipe_wire::admin::{AdminClient, AdminRequest, Event};

    use super::*;

    /// A heartbeat no one times.
    fn unbeaten() -> Arc<dyn ProcessHeartbeat + Send + Sync> {
        Arc::new(())
    }

    const SHORT: Duration = Duration::from_millis(300);
    /// Longer than any test waits, so that only what the test does ends it.
    const LONG: Duration = Duration::from_secs(60);
    /// How long a test waits for what it expects; reaching it fails.
    const WITHIN: Duration = Duration::from_secs(5);

    /// A connection served on a thread, with what the test drives it by.
    struct Served {
        client: UnixStream,
        stopper: UnixStream,
        ended: mpsc::Receiver<io::Result<()>>,
        /// The admin socket's path, where other connections arrive.
        socket: std::path::PathBuf,
        data: tempfile::TempDir,
    }

    /// Serves one end of a fresh pair on a thread, with `timeout` for a
    /// request, and returns it once serving begins.
    fn served(timeout: Duration) -> Served {
        let data = tempfile::TempDir::new().unwrap();
        let socket = data.path().join("admin.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (client, server) = UnixStream::pair().unwrap();
        let (stopper, stop) = UnixStream::pair().unwrap();
        let (began, beginning) = mpsc::channel();
        let (done, ended) = mpsc::channel();
        let path = data.path().to_owned();
        thread::spawn(move || {
            let mut registry = SqliteRegistry::open(&path).unwrap();
            began.send(()).unwrap();
            let serving = Serving {
                server_key: [9; 32],
                mode: Mode::Serving,
                listener: &listener,
                stop: stop.as_fd(),
                timeout,
                random: &OsRandom,
                clock: &taipe_core::clock::SystemClock,
            };
            let _ = done.send(serving.serve(
                server,
                &mut registry,
                &mut Beating::new(&(), Duration::MAX),
            ));
        });
        beginning.recv().unwrap();
        Served {
            client,
            stopper,
            ended,
            socket,
            data,
        }
    }

    /// Returns the bytes of `requests`, as a client sends them.
    fn requests_of(requests: &[AdminRequest]) -> Vec<u8> {
        let mut client = AdminClient::new();
        for request in requests {
            client.send(request.clone()).unwrap();
        }
        let mut out = Vec::new();
        client.drain_output(&mut out);
        out
    }

    /// Reads what the server sent on `client` until it answered `answers`
    /// requests.
    fn answers(client: &mut UnixStream, answers: usize) -> Vec<Event> {
        let mut admin = AdminClient::new();
        for _ in 0..answers {
            admin.send(AdminRequest::BeginBackup).unwrap();
        }
        let mut events = Vec::new();
        let mut chunk = [0; 4096];
        while events.len() < answers {
            if let Some(event) = admin.next_event().unwrap() {
                events.push(event);
                continue;
            }
            let read = client.read(&mut chunk).unwrap();
            assert_ne!(read, 0, "the server hung up");
            admin.push(&chunk[..read]);
        }
        events
    }

    fn operation(data: &Path) -> Option<taipe_core::registry::Operation> {
        SqliteRegistry::open(data)
            .unwrap()
            .registry()
            .unwrap()
            .operation()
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
        let Served {
            client,
            stopper: _stopper,
            ended,
            ..
        } = served(SHORT);
        let began = SystemClock.now();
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
        assert!(
            (SystemClock.now() - began) < SHORT * 3,
            "{:?}",
            (SystemClock.now() - began)
        );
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
            let _ = done.send(admin(
                data.path(),
                &listener,
                [9; 32],
                &stop,
                Mode::Serving,
                &taipe_wire::OsRandom,
                &taipe_core::clock::SystemClock,
                &unbeaten(),
                Duration::MAX,
            ));
        });
        assert!(ended.recv_timeout(WITHIN).unwrap().is_err());
    }

    #[test]
    fn a_stop_ends_a_connection_in_progress_and_its_operation() {
        let mut served = served(LONG);
        served
            .client
            .write_all(&requests_of(&[AdminRequest::BeginBackup]))
            .unwrap();
        answers(&mut served.client, 1);
        assert!(operation(served.data.path()).is_some());
        served.stopper.write_all(&[0]).unwrap();
        assert!(served.ended.recv_timeout(WITHIN).unwrap().is_ok());
        assert_eq!(end_of(served.client), Reason::Shutdown);
        assert_eq!(operation(served.data.path()), None);
    }

    #[test]
    fn an_operation_ends_with_its_connection_however_it_ends() {
        for cut in [false, true] {
            let mut served = served(LONG);
            served
                .client
                .write_all(&requests_of(&[AdminRequest::BeginBackup]))
                .unwrap();
            answers(&mut served.client, 1);
            assert!(operation(served.data.path()).is_some());
            if cut {
                drop(served.client);
                assert!(served.ended.recv_timeout(WITHIN).unwrap().is_err());
            } else {
                let mut admin = AdminClient::new();
                admin.finish();
                let mut out = Vec::new();
                admin.drain_output(&mut out);
                served.client.write_all(&out).unwrap();
                assert!(served.ended.recv_timeout(WITHIN).unwrap().is_ok());
            }
            assert_eq!(operation(served.data.path()), None, "cut: {cut}");
        }
    }

    #[test]
    fn an_operation_outlives_the_idle_timeout() {
        let mut served = served(SHORT);
        let mut admin = AdminClient::new();
        let mut converse = |admin: &mut AdminClient| {
            admin.send(AdminRequest::BeginBackup).unwrap();
            let mut out = Vec::new();
            admin.drain_output(&mut out);
            served.client.write_all(&out).unwrap();
            let mut chunk = [0; 4096];
            loop {
                if let Some(event) = admin.next_event().unwrap() {
                    return event;
                }
                let read = served.client.read(&mut chunk).unwrap();
                assert_ne!(read, 0, "the server hung up");
                admin.push(&chunk[..read]);
            }
        };
        assert!(matches!(
            converse(&mut admin),
            Event::Answer { answer: Ok(_), .. }
        ));
        thread::sleep(SHORT * 3);
        assert!(matches!(
            converse(&mut admin),
            Event::Answer { answer: Err(_), .. }
        ));
        assert!(served.ended.try_recv().is_err());
    }

    #[test]
    fn another_connection_is_ended_as_busy_while_one_is_served() {
        let served = served(LONG);
        let other = UnixStream::connect(&served.socket).unwrap();
        assert_eq!(end_of(other), Reason::Busy);
        assert!(served.ended.try_recv().is_err());
    }

    #[test]
    fn an_operation_recorded_when_the_server_starts_is_ended() {
        let data = tempfile::TempDir::new().unwrap();
        SqliteRegistry::open(data.path())
            .unwrap()
            .begin(taipe_core::registry::Operation::Backup {
                id: taipe_core::registry::OperationId([1; 16]),
            })
            .unwrap();
        let listener = UnixListener::bind(data.path().join("admin.sock")).unwrap();
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        stopper.write_all(&[0]).unwrap();
        admin(
            data.path(),
            &listener,
            [9; 32],
            &stop,
            Mode::Serving,
            &taipe_wire::OsRandom,
            &taipe_core::clock::SystemClock,
            &unbeaten(),
            Duration::MAX,
        )
        .unwrap();
        assert_eq!(operation(data.path()), None);
    }

    #[test]
    fn the_admin_server_serves_from_its_first_turn_and_beats_while_it_waits() {
        use crate::testing::{Relay, Sevens, Still, Told, take};
        let data = tempfile::TempDir::new().unwrap();
        let listener = UnixListener::bind(data.path().join("admin.sock")).unwrap();
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let served = thread::spawn(move || {
            admin(
                data.path(),
                &listener,
                [9; 32],
                &stop,
                Mode::Serving,
                &Sevens,
                &Still,
                &(Arc::new(heartbeat) as Arc<dyn ProcessHeartbeat + Send + Sync>),
                Duration::ZERO,
            )
        });
        assert_eq!(take(&telling, 3), [Told::Beat, Told::Serving, Told::Beat]);
        stopper.write_all(&[0]).unwrap();
        served.join().unwrap().unwrap();
        assert!(!telling.try_iter().any(|told| told == Told::Serving));
    }

    #[test]
    fn the_admin_server_beats_at_every_turn_of_its_loops() {
        use crate::testing::{Relay, Sevens, Still, Told};
        let data = tempfile::TempDir::new().unwrap();
        let socket = data.path().join("admin.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (mut stopper, stop) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let path = data.path().to_owned();
        let served = thread::spawn(move || {
            admin(
                &path,
                &listener,
                [9; 32],
                &stop,
                Mode::Serving,
                &Sevens,
                &Still,
                &(Arc::new(heartbeat) as Arc<dyn ProcessHeartbeat + Send + Sync>),
                Duration::MAX,
            )
        });
        let client = UnixStream::connect(&socket).unwrap();
        drop(client);
        let again = UnixStream::connect(&socket).unwrap();
        drop(again);
        stopper.write_all(&[0]).unwrap();
        served.join().unwrap().unwrap();
        let beats = telling
            .try_iter()
            .filter(|&told| told == Told::Beat)
            .count();
        assert!(beats >= 2, "{beats} beats");
    }

    /// Serves a connection whose client sent `requests` and its end, on a
    /// still clock with no idle tick, and returns how many beats it made.
    fn beats_serving(requests: &[AdminRequest]) -> usize {
        use crate::testing::{Relay, Sevens, Still, Told};
        let data = tempfile::TempDir::new().unwrap();
        let listener = UnixListener::bind(data.path().join("admin.sock")).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (mut client, server) = UnixStream::pair().unwrap();
        let mut admin = AdminClient::new();
        for request in requests {
            admin.send(request.clone()).unwrap();
        }
        admin.finish();
        let mut sent = Vec::new();
        admin.drain_output(&mut sent);
        client.write_all(&sent).unwrap();
        let (_stopper, stop) = UnixStream::pair().unwrap();
        let mut registry = SqliteRegistry::open(data.path()).unwrap();
        let (heartbeat, telling) = Relay::new();
        let serving = Serving {
            server_key: [9; 32],
            mode: Mode::Serving,
            listener: &listener,
            stop: stop.as_fd(),
            timeout: LONG,
            random: &Sevens,
            clock: &Still,
        };
        serving
            .serve(
                server,
                &mut registry,
                &mut Beating::new(&heartbeat, Duration::MAX),
            )
            .unwrap();
        telling
            .try_iter()
            .filter(|&told| told == Told::Beat)
            .count()
    }

    #[test]
    fn the_admin_server_beats_at_each_turn_of_its_wait_on_a_connection() {
        assert_eq!(
            beats_serving(&[]),
            2,
            "the first tick's beat and the turn's, before the client's end is read"
        );
    }

    #[test]
    fn the_admin_server_beats_after_each_request_it_answers() {
        let requests: Vec<AdminRequest> = (0..10)
            .map(|n| AdminRequest::CreateTopic {
                name: format!("topic-{n}"),
            })
            .collect();
        assert_eq!(
            beats_serving(&requests),
            10 + 2,
            "a beat for each request, and the first tick's and the turn's"
        );
    }
}
