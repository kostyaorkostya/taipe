//! The metrics server as it runs: each scrape on the metrics socket answered
//! from the pages it maps.

use std::io::{self, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use taipe_core::Beat as _;
use taipe_core::clock::{Clock, Instant};
use taipe_metrics::table::TABLE;
use taipe_metrics::topic::TOPIC_TABLE;
use taipe_metrics::{
    BuildInfo, MetricsPages, MetricsRead, Scrape, ScrapeServer, TopicManifest, TopicMetricsRead,
    TopicPages,
};
use taipe_roles::heartbeat::{Beating, ProcessHeartbeat};

/// Per-topic metrics served alongside the aggregate table when
/// `starter.metrics_max_topics > 0`.
pub struct ServedTopics<'a> {
    pub manifest: &'a TopicManifest,
    pub pages: Vec<(&'a str, &'a dyn TopicMetricsRead)>,
}

/// What a scrape is answered with: every page the metrics server maps, each
/// named by the process it was made for, and the build.
pub struct Served<'a> {
    pub pages: Vec<(&'a str, &'a dyn MetricsRead)>,
    pub topics: Option<ServedTopics<'a>>,
    pub build: BuildInfo<'a>,
}

impl Served<'_> {
    pub(crate) const MAX_CONNECTIONS: usize = 4;

    pub(crate) fn as_pages(&self) -> MetricsPages<'_> {
        MetricsPages {
            build: &self.build,
            table: &TABLE,
            pages: &self.pages,
            topics: self.topics.as_ref().map(|topics| TopicPages {
                table: &TOPIC_TABLE,
                manifest: topics.manifest,
                pages: &topics.pages,
            }),
        }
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
        connections: Served::MAX_CONNECTIONS,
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
    heartbeat: &dyn ProcessHeartbeat,
    every: Duration,
) -> io::Result<()> {
    serve(
        listener,
        served,
        stop.as_fd(),
        clock,
        Limits::SERVED,
        &mut Beating::serving(heartbeat, every),
    )
}

fn serve(
    listener: &UnixListener,
    served: &Served<'_>,
    stop: BorrowedFd<'_>,
    clock: &dyn Clock,
    limits: Limits,
    beating: &mut Beating<'_>,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let mut connections: Vec<Connection> = Vec::with_capacity(limits.connections);
    loop {
        let now = clock.now();
        connections.retain(|connection| connection.closes_at > now);
        let timeout = connections
            .iter()
            .map(|connection| connection.closes_at.saturating_duration_since(now))
            .chain(beating.due(now))
            .min()
            .and_then(|wait| Timespec::try_from(wait).ok());
        beating.beat();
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
/// streamed as the peer takes it.
struct Connection {
    stream: UnixStream,
    server: ScrapeServer,
    closes_at: Instant,
}

impl Connection {
    fn new(stream: UnixStream, closes_at: Instant) -> Self {
        Self {
            stream,
            server: ScrapeServer::new(),
            closes_at,
        }
    }

    fn waits_for(&self) -> PollFlags {
        if self.server.wants_input() {
            PollFlags::IN
        } else {
            PollFlags::OUT
        }
    }

    /// Reads what the peer sent, or streams the answer as the peer takes it.
    fn advance(&mut self, served: &Served<'_>) -> Turn {
        if self.server.wants_input() {
            let mut bytes = [0; Scrape::MAX_HEAD];
            let read = match (&self.stream).read(&mut bytes) {
                Ok(0) => return Turn::Closed,
                Ok(read) => read,
                Err(error) if Self::passes(&error) => return Turn::Open,
                Err(_) => return Turn::Closed,
            };
            self.server.push(&bytes[..read]);
            if self.server.wants_input() {
                return Turn::Open;
            }
        }
        let pages = served.as_pages();
        loop {
            let out = self.server.poll_output(&pages);
            if out.is_empty() {
                return Turn::Closed;
            }
            match (&self.stream).write(out) {
                Ok(0) => return Turn::Closed,
                Ok(wrote) => self.server.consume_output(wrote),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Turn::Open,
                Err(_) => return Turn::Closed,
            }
        }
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
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, mpsc};
    use std::thread;

    use taipe_core::clock::SystemClock;
    use taipe_metrics::table::{self, STARTS};
    use taipe_metrics::{MemoryMetrics, MetricsWrite, ResponseDecoder, ResponseError};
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
            Self::start_on(limits, copies, Arc::new(SystemClock))
        }

        /// Starts the server as [`Self::start`] does, telling the time by
        /// `clock`.
        fn start_on(limits: Limits, copies: usize, clock: Arc<dyn Clock + Send + Sync>) -> Self {
            let dir = TempDir::new().unwrap();
            let listener = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
            let (stop, stopped) = UnixStream::pair().unwrap();
            let (ended, served) = mpsc::channel();
            thread::spawn(move || {
                let starter = MemoryMetrics::new();
                starter.add(STARTS.at(table::Process::Indexer), 3);
                let served = Served {
                    pages: vec![("starter", &starter as &dyn MetricsRead); copies],
                    topics: None,
                    build: BuildInfo {
                        sha256: [0xab; 32],
                        version: "v1",
                        label: "r1",
                    },
                };
                let _ = ended.send(serve(
                    &listener,
                    &served,
                    stopped.as_fd(),
                    &*clock,
                    limits,
                    &mut Beating::new(&(), Duration::MAX),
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

    /// A clock that stands where a test sets it.
    struct Stepped(AtomicU64);

    impl Stepped {
        fn at(at: Instant) -> Arc<Self> {
            Arc::new(Self(AtomicU64::new(at.as_nanos())))
        }

        fn set(&self, at: Instant) {
            self.0.store(at.as_nanos(), Ordering::SeqCst);
        }
    }

    impl Clock for Stepped {
        fn now(&self) -> Instant {
            Instant::from_nanos(self.0.load(Ordering::SeqCst))
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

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

    /// Holds the server to one connection at a time, so that a connection
    /// it still holds keeps the next out.
    const ONE: Limits = Limits {
        connections: 1,
        timeout: Duration::from_secs(60),
    };

    #[test]
    fn a_scrape_is_answered_with_the_build_and_every_pages_metrics() {
        let running = Running::start(LONG, 1);
        let answer = asked(&running, GET);
        let (head, _) = answer.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains("\r\nTransfer-Encoding: chunked"), "{head}");
        assert!(!head.contains("Content-Length:"), "{head}");
        let decoded = ResponseDecoder::decode_all(answer.as_bytes(), MOST).unwrap();
        assert_eq!(decoded.status, 200);
        let body = String::from_utf8(decoded.body).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(
            lines[0],
            "# HELP taipe_build_info Which build of the server runs: the SHA-256 of its executable, its version and the label its configuration gives it."
        );
        assert_eq!(
            lines[2],
            format!(
                "taipe_build_info{{sha256=\"{}\",version=\"v1\",label=\"r1\"}} 1",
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
    fn an_answer_past_the_send_buffer_is_written_whole_as_the_peer_takes_it() {
        let running = Running::start(LONG, COPIES);
        let mut unread = running.connect();
        unread.write_all(GET).unwrap();
        let other = asked(&running, GET);
        let answer = read_to_end(&mut unread);
        assert!(answer.len() > 1 << 20, "{}", answer.len());
        assert_eq!(answer, other);
        let (head, _) = answer.split_once("\r\n\r\n").unwrap();
        assert!(head.contains("\r\nTransfer-Encoding: chunked"), "{head}");
        assert!(!head.contains("Content-Length:"), "{head}");
        let decoded11 = ResponseDecoder::decode_all(answer.as_bytes(), MOST).unwrap();
        assert_eq!(decoded11.status, 200);

        let http10 = asked(&running, b"GET /metrics HTTP/1.0\r\n\r\n");
        let (head10, _) = http10.split_once("\r\n\r\n").unwrap();
        assert!(head10.starts_with("HTTP/1.1 200 OK\r\n"), "{head10}");
        assert!(!head10.contains("Transfer-Encoding:"), "{head10}");
        assert!(!head10.contains("Content-Length:"), "{head10}");
        let decoded10 = ResponseDecoder::decode_all(http10.as_bytes(), MOST).unwrap();
        assert_eq!(decoded10.status, 200);
        assert_eq!(decoded10.body, decoded11.body);
        running.stop();
    }

    #[test]
    fn a_timed_out_http11_scrape_closes_truncated_without_end_chunk() {
        let start = Instant::from_nanos(1 << 40);
        let clock = Stepped::at(start);
        let running = Running::start_on(LONG, COPIES, clock.clone());
        let mut slow = running.connect();
        slow.write_all(GET).unwrap();
        let mut first = [0u8; 64];
        slow.read_exact(&mut first).unwrap();
        clock.set(start + LONG.timeout);
        assert!(asked(&running, GET).starts_with("HTTP/1.1 200 OK\r\n"));
        let mut rest = Vec::from(first);
        slow.read_to_end(&mut rest).unwrap();
        assert_eq!(
            ResponseDecoder::decode_all(&rest, MOST),
            Err(ResponseError::TruncatedBody)
        );
        running.stop();
    }

    #[test]
    fn a_connection_is_closed_once_the_clock_reaches_its_time_and_not_before() {
        let start = Instant::from_nanos(1 << 40);
        let clock = Stepped::at(start);
        let running = Running::start_on(LONG, 1, clock.clone());
        let mut stalled = running.connect();
        stalled.write_all(b"GET /metr").unwrap();
        assert!(asked(&running, GET).starts_with("HTTP/1.1 200 OK\r\n"));
        clock.set(start + LONG.timeout - Duration::from_nanos(1));
        assert!(asked(&running, GET).starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(waits(&mut stalled));
        clock.set(start + LONG.timeout);
        assert!(asked(&running, GET).starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(!waits(&mut stalled));
        assert_eq!(read_to_end(&mut stalled), "");
        running.stop();
    }

    #[test]
    fn at_the_cap_a_held_connection_turning_ready_lets_no_other_in() {
        let running = Running::start(
            Limits {
                connections: 4,
                timeout: Duration::from_secs(60),
            },
            COPIES,
        );
        let mut held: Vec<UnixStream> = (0..4).map(|_| running.connect()).collect();
        held[3].write_all(GET).unwrap();
        held[3].read_exact(&mut [0]).unwrap();
        let mut waiting = running.connect();
        waiting.write_all(GET).unwrap();
        for stream in &mut held[..3] {
            stream.write_all(GET).unwrap();
            stream.read_exact(&mut [0]).unwrap();
        }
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
    fn a_peer_that_closes_before_its_whole_head_frees_its_place() {
        let running = Running::start(ONE, 1);
        let mut closed = running.connect();
        closed.write_all(b"GET /metr").unwrap();
        drop(closed);
        let answer = asked(&running, GET);
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        running.stop();
    }

    #[test]
    fn a_peer_that_closes_before_reading_its_answer_frees_its_place() {
        let running = Running::start(ONE, COPIES);
        let mut closed = running.connect();
        closed.write_all(GET).unwrap();
        drop(closed);
        let answer = asked(&running, GET);
        assert!(
            answer.starts_with("HTTP/1.1 200 OK\r\n"),
            "{}",
            &answer[..64]
        );
        running.stop();
    }

    #[test]
    fn the_metrics_server_serves_from_its_first_turn_and_beats_while_it_waits() {
        use crate::testing::{Relay, Still, Told, take};
        let dir = TempDir::new().unwrap();
        let listener = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
        let (mut stop, stopped) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let served = thread::spawn(move || {
            let starter = MemoryMetrics::new();
            let served = Served {
                pages: vec![("starter", &starter as &dyn MetricsRead)],
                topics: None,
                build: BuildInfo {
                    sha256: [0xab; 32],
                    version: "v1",
                    label: "r1",
                },
            };
            serve_metrics(
                &listener,
                &served,
                stopped,
                &Still,
                &heartbeat,
                Duration::ZERO,
            )
        });
        assert_eq!(take(&telling, 3), [Told::Beat, Told::Serving, Told::Beat]);
        stop.write_all(b"s").unwrap();
        served.join().unwrap().unwrap();
        assert!(!telling.try_iter().any(|told| told == Told::Serving));
    }

    #[test]
    fn the_metrics_server_beats_at_every_turn_of_its_loop() {
        use crate::testing::{Relay, Still, Told};
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("metrics.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (mut stop, stopped) = UnixStream::pair().unwrap();
        let (heartbeat, telling) = Relay::new();
        let served = thread::spawn(move || {
            let starter = MemoryMetrics::new();
            let served = Served {
                pages: vec![("starter", &starter as &dyn MetricsRead)],
                topics: None,
                build: BuildInfo {
                    sha256: [0xab; 32],
                    version: "v1",
                    label: "r1",
                },
            };
            serve_metrics(
                &listener,
                &served,
                stopped,
                &Still,
                &heartbeat,
                Duration::MAX,
            )
        });
        let mut scrape = UnixStream::connect(&path).unwrap();
        scrape.set_read_timeout(Some(WITHIN)).unwrap();
        scrape.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
        let mut answer = Vec::new();
        scrape.read_to_end(&mut answer).unwrap();
        stop.write_all(b"s").unwrap();
        served.join().unwrap().unwrap();
        let beats = telling
            .try_iter()
            .filter(|&told| told == Told::Beat)
            .count();
        assert!(beats >= 2, "{beats} beats");
    }
}
