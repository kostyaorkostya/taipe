//! The metrics server as it runs: each scrape on the metrics socket answered
//! from the pages it maps.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::clock::{Clock, Instant};
use taipe_metrics::table::TABLE;
use taipe_metrics::{BuildInfo, MetricsRead, Scrape};
use tracing::info_span;

/// What a scrape is answered with: every page the metrics server maps, each
/// named by the process it was made for, and the build.
pub struct Served<'a> {
    pub pages: Vec<(&'a str, &'a dyn MetricsRead)>,
    pub build: BuildInfo<'a>,
}

impl Served<'_> {
    fn render(&self, out: &mut Vec<u8>) {
        self.build.render(out);
        TABLE.render(&self.pages, out);
    }
}

/// How many connections the metrics server serves at once, and how long
/// after accepting one it closes it, answered or not.
#[derive(Clone, Copy)]
struct Limits {
    connections: usize,
    timeout: Duration,
}

impl Limits {
    const SERVED: Self = Self {
        connections: 4,
        timeout: Duration::from_secs(10),
    };

    /// Whether another connection is accepted while `open` are.
    fn accepts(self, open: usize) -> bool {
        open < self.connections
    }
}

/// Answers each scrape on `listener` with `served`, until `stop` turns
/// readable, as the starter's control channel does when it says to stop or
/// goes away.
///
/// # Errors
///
/// Returns the error of waiting on `listener` or `stop`, or of an accept
/// that fails other than with `WouldBlock`, `Interrupted` or
/// `ConnectionAborted`.
pub fn serve_metrics(
    listener: &UnixListener,
    served: &Served<'_>,
    stop: impl AsFd,
    clock: &dyn Clock,
) -> io::Result<()> {
    let _span = info_span!("metrics").entered();
    serve(listener, served, stop.as_fd(), clock, Limits::SERVED)
}

fn serve(
    listener: &UnixListener,
    served: &Served<'_>,
    stop: BorrowedFd<'_>,
    clock: &dyn Clock,
    limits: Limits,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let mut connections: Vec<Connection> = Vec::with_capacity(limits.connections);
    loop {
        let now = clock.now();
        connections.retain(|connection| connection.closes_at > now);
        let timeout = connections
            .iter()
            .map(|connection| connection.closes_at)
            .min()
            .and_then(|at| Timespec::try_from(at.saturating_duration_since(now)).ok());
        let accepting = limits.accepts(connections.len());
        let (stopped, accepted, ready) = {
            let mut polled = vec![PollFd::new(&stop, PollFlags::IN)];
            if accepting {
                polled.push(PollFd::new(listener, PollFlags::IN));
            }
            polled.extend(
                connections
                    .iter()
                    .map(|connection| PollFd::new(&connection.stream, connection.waits_for())),
            );
            match poll(&mut polled, timeout.as_ref()) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
            let first = 1 + usize::from(accepting);
            (
                !polled[0].revents().is_empty(),
                accepting && !polled[1].revents().is_empty(),
                polled[first..]
                    .iter()
                    .map(|fd| !fd.revents().is_empty())
                    .collect::<Vec<bool>>(),
            )
        };
        if stopped {
            return Ok(());
        }
        let mut ready = ready.into_iter();
        connections.retain_mut(|connection| {
            !ready.next().unwrap_or(false) || connection.advance(served) == Turn::Open
        });
        if accepted {
            match listener.accept() {
                Ok((stream, _)) => {
                    if stream.set_nonblocking(true).is_ok() {
                        connections.push(Connection::new(stream, clock.now() + limits.timeout));
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock
                            | io::ErrorKind::Interrupted
                            | io::ErrorKind::ConnectionAborted
                    ) => {}
                Err(error) => return Err(error),
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Turn {
    Open,
    Closed,
}

/// One scrape's connection: its request read as it arrives, then its answer
/// written as the peer takes it.
struct Connection {
    stream: UnixStream,
    scrape: Scrape,
    /// The answer and how much of it is written, once the request is read.
    answer: Option<(Vec<u8>, usize)>,
    closes_at: Instant,
}

impl Connection {
    fn new(stream: UnixStream, closes_at: Instant) -> Self {
        Self {
            stream,
            scrape: Scrape::default(),
            answer: None,
            closes_at,
        }
    }

    fn waits_for(&self) -> PollFlags {
        if self.answer.is_none() {
            PollFlags::IN
        } else {
            PollFlags::OUT
        }
    }

    /// Reads what the peer sent, answering once the request is read, or
    /// writes what the peer takes of the answer.
    fn advance(&mut self, served: &Served<'_>) -> Turn {
        if self.answer.is_none() {
            let mut bytes = [0; Scrape::MAX_HEAD];
            let read = match (&self.stream).read(&mut bytes) {
                Ok(0) => return Turn::Closed,
                Ok(read) => read,
                Err(error) if Self::passes(&error) => return Turn::Open,
                Err(_) => return Turn::Closed,
            };
            let Some(asked) = self.scrape.push(&bytes[..read]) else {
                return Turn::Open;
            };
            self.answer = Some((asked.response(|out| served.render(out)), 0));
        }
        let Some((answer, written)) = &mut self.answer else {
            return Turn::Open;
        };
        while *written < answer.len() {
            match (&self.stream).write(&answer[*written..]) {
                Ok(wrote) => *written += wrote,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Turn::Open,
                Err(_) => return Turn::Closed,
            }
        }
        Turn::Closed
    }

    fn passes(error: &io::Error) -> bool {
        matches!(
            error.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use taipe_core::clock::SystemClock;
    use taipe_metrics::table::{self, STARTS};
    use taipe_metrics::{MemoryMetrics, MetricsWrite};
    use tempfile::TempDir;

    use super::*;

    const GET: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";

    /// A metrics server on a socket in a directory of its own, serving
    /// `copies` of a starter's page that counts 3 starts of the indexer, with
    /// `limits`.
    struct Running {
        dir: TempDir,
        stop: UnixStream,
        served: mpsc::Receiver<io::Result<()>>,
    }

    impl Running {
        fn start(limits: Limits, copies: usize) -> Self {
            let dir = TempDir::new().unwrap();
            let listener = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
            let (stop, stopped) = UnixStream::pair().unwrap();
            let (ended, served) = mpsc::channel();
            thread::spawn(move || {
                let starter = MemoryMetrics::new();
                starter.add(STARTS.at(table::Process::Indexer), 3);
                let served = Served {
                    pages: vec![("starter", &starter as &dyn MetricsRead); copies],
                    build: BuildInfo {
                        sha256: [0xab; 32],
                        label: "r1",
                    },
                };
                let _ = ended.send(serve(
                    &listener,
                    &served,
                    stopped.as_fd(),
                    &SystemClock,
                    limits,
                ));
            });
            Self { dir, stop, served }
        }

        /// Connects to the server, with reads on the connection that fail
        /// past [`WITHIN`].
        fn connect(&self) -> UnixStream {
            let stream = UnixStream::connect(self.dir.path().join("metrics.sock")).unwrap();
            stream.set_read_timeout(Some(WITHIN)).unwrap();
            stream
        }

        fn stop(mut self) {
            self.stop.write_all(b"s").unwrap();
            self.served.recv_timeout(WITHIN).unwrap().unwrap();
        }
    }

    /// How long a test waits on the server before it fails.
    const WITHIN: Duration = Duration::from_secs(10);

    /// The most a test reads of an answer, far past any the server makes.
    const MOST: usize = 16 << 20;

    /// Sends `request` on a new connection and returns all it is answered
    /// before the connection ends.
    fn asked(running: &Running, request: &[u8]) -> String {
        let mut stream = running.connect();
        stream.write_all(request).unwrap();
        read_to_end(&mut stream)
    }

    /// Reads what `stream` is sent until the server ends the connection,
    /// failing past [`MOST`] bytes.
    fn read_to_end(stream: &mut UnixStream) -> String {
        let mut answer = String::new();
        (&*stream)
            .take(u64::try_from(MOST).unwrap() + 1)
            .read_to_string(&mut answer)
            .unwrap();
        assert!(answer.len() <= MOST, "{}", answer.len());
        answer
    }

    /// Holds the server to one connection at a time for as long as the test
    /// runs, past which nothing in a test waits.
    const LONG: Limits = Limits {
        connections: 2,
        timeout: Duration::from_secs(60),
    };

    /// Pages of the starter served as one, so that an answer is far longer
    /// than a socket's send buffer.
    const COPIES: usize = 100;

    fn header(answer: &str, name: &str) -> usize {
        answer
            .split_once("\r\n\r\n")
            .unwrap()
            .0
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Whether `stream` is still open with nothing yet to read.
    fn waits(stream: &mut UnixStream) -> bool {
        stream.set_nonblocking(true).unwrap();
        let mut byte = [0];
        let waits = match stream.read(&mut byte) {
            Err(error) => error.kind() == io::ErrorKind::WouldBlock,
            Ok(_) => false,
        };
        stream.set_nonblocking(false).unwrap();
        waits
    }

    #[test]
    fn a_scrape_is_answered_with_the_build_and_every_pages_metrics() {
        let running = Running::start(LONG, 1);
        let answer = asked(&running, GET);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        let body = answer.split_once("\r\n\r\n").unwrap().1;
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(
            lines[0],
            "# HELP taipe_build_info Which build of the server runs: the SHA-256 of its executable and the label its configuration gives it."
        );
        assert_eq!(
            lines[2],
            format!(
                "taipe_build_info{{sha256=\"{}\",label=\"r1\"}} 1",
                "ab".repeat(32)
            )
        );
        assert!(
            lines.contains(&"taipe_starter_process_starts_total{process=\"indexer\"} 3"),
            "{body}"
        );
        running.stop();
    }

    #[test]
    fn another_path_is_not_found_and_the_connection_ends() {
        let running = Running::start(LONG, 1);
        let answer = asked(&running, b"GET / HTTP/1.1\r\n\r\n");
        assert!(answer.starts_with("HTTP/1.1 404 Not Found\r\n"), "{answer}");
        assert!(answer.ends_with("\r\n\r\n"), "{answer}");
        running.stop();
    }

    #[test]
    fn a_stalled_connection_does_not_hold_up_the_next() {
        let running = Running::start(LONG, 1);
        let mut stalled = running.connect();
        stalled.write_all(b"GET /metr").unwrap();
        let answer = asked(&running, GET);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(waits(&mut stalled));
        running.stop();
    }

    #[test]
    fn a_connection_is_closed_unanswered_once_its_time_is_up() {
        let running = Running::start(
            Limits {
                connections: 2,
                timeout: Duration::from_millis(300),
            },
            1,
        );
        let mut stalled = running.connect();
        stalled.write_all(b"GET /metr").unwrap();
        assert_eq!(read_to_end(&mut stalled), "");
        running.stop();
    }

    #[test]
    fn the_served_limits_take_four_connections_at_once() {
        assert!(Limits::SERVED.accepts(3));
        assert!(!Limits::SERVED.accepts(4));
        assert_eq!(Limits::SERVED.timeout, Duration::from_secs(10));
    }

    #[test]
    fn a_connection_past_the_cap_is_served_once_one_ends() {
        let running = Running::start(
            Limits {
                connections: 4,
                timeout: Duration::from_secs(60),
            },
            COPIES,
        );
        let mut held: Vec<UnixStream> = (0..4).map(|_| running.connect()).collect();
        for stream in &mut held {
            stream.write_all(GET).unwrap();
            let mut first = [0];
            stream.read_exact(&mut first).unwrap();
        }
        let mut waiting = running.connect();
        waiting.write_all(GET).unwrap();
        assert!(waits(&mut waiting));
        drop(held.remove(0));
        let answer = read_to_end(&mut waiting);
        assert!(
            answer.starts_with("HTTP/1.1 200 OK\r\n"),
            "{}",
            &answer[..64]
        );
        running.stop();
    }

    #[test]
    fn an_answer_past_the_send_buffer_is_written_whole_as_the_peer_takes_it() {
        let running = Running::start(LONG, COPIES);
        let mut unread = running.connect();
        unread.write_all(GET).unwrap();
        let other = asked(&running, GET);
        let answer = read_to_end(&mut unread);
        assert!(answer.len() > 1 << 20, "{}", answer.len());
        assert_eq!(answer, other);
        let body = answer.split_once("\r\n\r\n").unwrap().1;
        assert_eq!(body.len(), header(&answer, "Content-Length: "));
        running.stop();
    }
}
